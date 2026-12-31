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

//! Run identical valid and invalid arities against the reference rules
//! or their compiled table. Hash outcomes without using local error ordinals.
const std = @import("std");
const sql = @import("sql/scalar.zig");
const options = @import("options");
pub const antfly_shared_sql_metadata = options.shared and options.id != 0;
const check = if (options.shared) sql.validateFunctionArity else sql.checkFunctionArity;

// Before sharing, the evaluator used its own dense volatility array.
const classes = blk: {
    @setEvalBranchQuota(600_000);
    var local: [std.meta.tags(sql.Function).len]sql.Volatility = undefined;
    for (std.meta.tags(sql.Function)) |id| local[@backingInt(id)] = id.volatility();
    break :blk local;
};

fn run(n: u32) callconv(.c) usize {
    var digest: usize = options.id;
    for (0..n / 5) |i| {
        for (std.meta.tags(sql.Function)) |id| {
            const count = (i +% @as(usize, @backingInt(id)) +% options.id) % 13;
            const code: usize = if (check(id, count)) |_| 1 else |err| switch (err) {
                error.InvalidSqlParameters => 2,
                error.SqlUndefinedFunction => 3,
            };
            const volatility = if (options.shared) id.volatility() else classes[@backingInt(id)];
            digest = digest *% 31 +% (code * 4 + @as(usize, @backingInt(volatility)));
        }
    }
    return digest;
}

comptime {
    if (options.shared and options.id == 0) sql.provideFunctionMetadata();
    @export(&run, .{ .name = std.fmt.comptimePrint("run{d}", .{options.id}) });
}
