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

//! Private to native units built together by the same Zig compiler.
//! Export the array storage directly. Zig slices and u21 are not C ABI types.
//! Fixed lengths keep the consumer from evaluating the generated arrays in
//! Debug. The owner checks each length against the actual initializer.
pub const native: ?type = switch (@import("builtin").os.tag) {
    .macos, .linux => @This(),
    else => null,
};

pub const Table = enum {
    properties,
    categories,
    folds,
    reverse_folds,
    combining,
    decompositions,
    compositions,
    lowercase,
    lowercase_index,
    decomposition_index,

    fn count(comptime self: Table) usize {
        return switch (self) {
            .categories => 5,
            .properties => 1434,
            .folds, .reverse_folds => 1484,
            .combining => 922,
            .decompositions => 2061,
            .compositions => 941,
            .lowercase => 1460,
            .decomposition_index, .lowercase_index => 0x800,
        };
    }

    fn symbol(comptime self: Table) []const u8 {
        return "antfly_unicode_" ++ @tagName(self) ++ "_v1";
    }

    pub inline fn get(comptime self: Table, comptime T: type) *const [self.count()]T {
        const address = @extern(*align(@alignOf(T)) const [self.count() * @sizeOf(T)]u8, .{ .name = self.symbol(), .visibility = .hidden });
        return @ptrCast(address);
    }

    pub fn provide(comptime self: Table, comptime array: anytype) void {
        if (array.len != self.count()) @compileError("update runtime table length for " ++ @tagName(self));
        const Array = @TypeOf(array.*);
        const bytes: *align(@alignOf(Array)) const [@sizeOf(Array)]u8 = @ptrCast(array);
        @export(bytes, .{ .name = self.symbol(), .visibility = .hidden });
    }
};
