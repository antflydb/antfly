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
const internal = @import("inference_internal");
const job = internal.finetune.glide_training;

pub fn main(init: std.process.Init) !void {
    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, init.gpa);
    defer args.deinit();
    _ = args.next();
    const file = args.next() orelse return usage();
    if (std.mem.eql(u8, file, "--help") or std.mem.eql(u8, file, "-h")) return help();
    if (args.next() != null) return usage();
    const bytes = try std.Io.Dir.cwd().readFileAlloc(init.io, file, init.gpa, .limited(1024 * 1024));
    defer init.gpa.free(bytes);
    const parsed = try std.json.parseFromSlice(job.Config, init.gpa, bytes, .{});
    defer parsed.deinit();
    try job.run(init.gpa, init.io, parsed.value);
}

fn usage() error{InvalidArguments} {
    help();
    return error.InvalidArguments;
}

fn help() void {
    std.debug.print(
        \\usage: antfly inference finetune train glide <job.json>
        \\Train the readout (default) or final feed-forward adapters (lora, qlora) on CUDA.
        \\GLiDE-27B examples can include image_paths alongside text.
        \\Set target=vision and method=lora to train vision encoder adapters on native CUDA.
        \\vision_layers selects the last block (default) or all blocks. vision_modules lists
        \\the adapted projections: attn.qkv, attn.proj, mlp.linear_fc1 (Q8_0 default), mlp.linear_fc2 (ordinary default),
        \\merger.linear_fc1 and merger.linear_fc2 (Q4_K default).
        \\Set qat={{"format":"q8_0","start_step":0}} or use "q4_k" for 256-aligned trained
        \\projections or the readout. Use mode=ptq for a matched control. Excludes NF4.
        \\Requires model_dir, train_file, eval_file and a fresh output_dir.
        \\
    , .{});
}
