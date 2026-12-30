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
const job = internal.finetune.decider_training;

pub fn main(init: std.process.Init) !void {
    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, init.gpa);
    defer args.deinit();
    _ = args.next();
    const file = args.next() orelse return usage();
    if (std.mem.eql(u8, file, "--help") or std.mem.eql(u8, file, "-h")) return help();
    if (std.mem.eql(u8, file, "--teacher")) {
        const model = args.next() orelse return usage();
        const input = args.next() orelse return usage();
        const output = args.next() orelse return usage();
        if (args.next() != null) return usage();
        return job.exportTeacher(init.gpa, init.io, model, input, output);
    }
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
        \\usage: antfly inference finetune train decider <job.json>
        \\       antfly inference finetune train decider --teacher <decider-dir> <input.jsonl> <output-dir>
        \\Perplexity Decider takes text, image_paths or both and a questions array
        \\with target and/or teacher_probs. Flat Decider rows (instruction, options, target)
        \\are accepted as one choice per row.
        \\The checkpoint selects the model and prompt format.
        \\Train the readout (default) or final feed-forward adapters (lora, qlora) on CUDA.
        \\Set target=vision and method=lora to train vision encoder adapters on native CUDA.
        \\Experimental Decider vision LoRA uses FP32 projection math. BF16 gradients can differ substantially.
        \\vision_cache_mib bounds optional Decider activation storage per GPU (default 0).
        \\vision_train_metrics=false skips both full training-set scores, keeping validation and step losses.
        \\vision_eval=inference uses the CUDA inference path for Decider validation (default training).
        \\vision_precision=bf16 opts into experimental Decider vision LoRA with training evaluation.
        \\vision_schedule=auto selects the qualified BF16 schedule. Use wide for FP32 tapes
        \\or replay for compact BF16 tapes with recurrent replay on SM 12.1.
        \\vision_layers selects the last block (default) or all blocks. vision_modules lists
        \\the adapted projections: attn.qkv, attn.proj, mlp.linear_fc1, mlp.linear_fc2 (default),
        \\merger.linear_fc1 and merger.linear_fc2.
        \\Requires model_dir, train_file, eval_file and a fresh output_dir.
        \\
    , .{});
}
