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

//! `gliner extract --model <dir> <text> <label>...`: GLiNER span extraction
//! through the architecture session.

const std = @import("std");
const direct = @import("direct.zig");
const gliner = @import("../pipelines/gliner.zig");

pub fn extract(allocator: std.mem.Allocator, io: std.Io, args: direct.Args) anyerror!void {
    var common = try direct.Common.parse(args.rest);
    const positional = common.positionals();
    if (positional.len < 2) {
        std.debug.print("gliner extract needs <text> <label>...\n", .{});
        return error.InvalidArguments;
    }
    const model = try direct.Model.open(allocator, io, args.model, common.backend);
    defer model.deinit();
    var pipeline = gliner.GlinerPipeline{
        .allocator = allocator,
        .session = model.session,
        .tok = model.tokenizer(),
        .config = gliner.configFromManifest(&model.manifest, model.session),
    };
    const texts = [_][]const u8{positional[0]};
    std.debug.print("gliner: backend={s} load_ms={d:.1}\n", .{ @tagName(model.session.backend()), @as(f64, @floatFromInt(model.load_ns)) / std.time.ns_per_ms });
    for (0..common.repeat) |pass| {
        const started = std.Io.Clock.awake.now(io);
        const entities = try pipeline.recognizeBatch(&texts, positional[1..]);
        const ms = direct.elapsedMs(io, started);
        defer {
            for (entities) |row| {
                for (row) |entity| allocator.free(entity.text);
                allocator.free(row);
            }
            allocator.free(entities);
        }
        std.debug.print("gliner: pass={d} extract_ms={d:.2} entities={d}\n", .{ pass, ms, entities[0].len });
        if (pass == 0) for (entities[0]) |entity|
            std.debug.print("  {s}\t{s}\t[{d},{d})\t{d:.4}\n", .{ entity.label, entity.text, entity.start, entity.end, entity.score });
    }
}
