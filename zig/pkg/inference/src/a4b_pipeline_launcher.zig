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

//! Launch the same stdio coordinator used for physical pipeline qualification.
const std = @import("std");

pub fn generate(allocator: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    const bootstrap =
        \\import sys
        \\source = sys.argv.pop(1)
        \\scope = {"__name__": "antfly_a4b", "_embedded_source": source}
        \\exec(compile(source, "<antfly A4B coordinator>", "exec"), scope)
        \\scope["public_generate"](sys.argv[1:])
    ;
    const argv = try allocator.alloc([]const u8, args.len + 4);
    defer allocator.free(argv);
    argv[0..4].* = .{ "python3", "-c", bootstrap, @embedFile("a4b_pipeline.py") };
    @memcpy(argv[4..], args);
    var child = std.process.spawn(io, .{ .argv = argv, .stdin = .inherit, .stdout = .inherit, .stderr = .inherit }) catch |err| {
        if (err == error.FileNotFound) std.debug.print("distributed A4B generation requires python3 on PATH\n", .{});
        return err;
    };
    defer child.kill(io);
    switch (try child.wait(io)) {
        .exited => |code| if (code != 0) return error.DistributedGenerationFailed,
        else => return error.DistributedGenerationFailed,
    }
}
