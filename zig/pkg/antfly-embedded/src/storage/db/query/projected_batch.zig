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
        fields: []const []const u8,
        slots: []const usize,
        columns: [][capacity]?Scalar,
        workspace: View.PreparationWorkspace,
        used: usize = 0,

        pub fn init(a: Allocator, arena: Allocator, requests: anytype, filters: anytype) !?@This() {
            // Bound column memory independently of the output cell budget.
            // Dotted paths retain the ordinary stored field traversal.
            if (requests.len > 32) return null;
            var fields: std.StringArrayHashMapUnmanaged(void) = .empty;
            const slots = try arena.alloc(usize, requests.len);
            for (requests, slots) |h, *slot| {
                if (std.mem.indexOfScalar(u8, h.field, '.') != null) return null;
                slot.* = (try fields.getOrPut(arena, h.field)).index;
            }
            const selector = try filters.projectionWithFields(arena, fields.keys()) orelse return null;
            return .{
                .selector = selector,
                .fields = fields.keys(),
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
            for (self.fields, self.columns) |name, *column| {
                const node = try view.field(&view.root, name) orelse {
                    column[self.used] = null;
                    continue;
                };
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
