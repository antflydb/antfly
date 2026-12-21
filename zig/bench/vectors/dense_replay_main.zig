// Copyright 2026 Antfly, Inc.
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

//! Database counterpart to tools/bench_hbc_segments.zig. Use a fresh output
const std = @import("std");

// The built-in test runner selects the local engine without bringing in
// the server's storage and inference archives.
test "embedded dense replay benchmark" {
    var env = try std.testing.environ.createMap(std.heap.c_allocator);
    defer env.deinit();
    const path = env.get("ANTFLY_DENSE_FIXTURE_DIR") orelse return error.MissingInput;
    const dims = try std.fmt.parseInt(usize, env.get("ANTFLY_DENSE_DIMS") orelse "768", 10);
    const batch = try std.fmt.parseInt(usize, env.get("ANTFLY_DENSE_BATCH") orelse "128", 10);
    try @import("dense_replay_fixture.zig").run(.{ .io = std.testing.io, .environ_map = &env }, path, dims, batch);
}
