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
const job = internal.finetune.diffusiongemma_training;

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
    std.debug.print("usage: antfly inference finetune train diffusiongemma <job.json>\nTrain text responses on CUDA using text or image-conditioned prompts. Requires model_path, train_file, eval_file and a fresh output_dir. Image examples use image_path or image_paths and a matching vision GGUF selected from the model directory or projector_path.\n", .{});
}
