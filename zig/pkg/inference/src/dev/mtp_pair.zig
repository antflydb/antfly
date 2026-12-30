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

//! `antfly-inference-dev gpt mtp-pair --model <target> <draft-model>`: GGUF
//! coverage of both models and the Gemma 4 MTP target/assistant verdict.

const std = @import("std");
const session_factory = @import("../architectures/session_factory.zig");
const manifest_mod = @import("../models/manifest.zig");
const tensor_store_mod = @import("../models/tensor_store.zig");
const gpt_mod = @import("../models/gpt.zig");
const c_file = @import("../util/c_file.zig");
const printGgufSummary = @import("../native_inspect.zig").printGgufSummary;

const print = std.debug.print;

const MtpPairVerdict = enum {
    compatible,
    target_not_gpt,
    assistant_not_gpt,
    assistant_not_mtp,
    unsupported_target_no_shared_kv,
    compatible_unshared_nextn_target,
    hidden_size_mismatch,
    tokenizer_mismatch,
};

fn mtpPairVerdictName(verdict: MtpPairVerdict) []const u8 {
    return switch (verdict) {
        .compatible => "compatible",
        .target_not_gpt => "target_not_gpt",
        .assistant_not_gpt => "assistant_not_gpt",
        .assistant_not_mtp => "assistant_not_mtp",
        .unsupported_target_no_shared_kv => "unsupported_target_no_shared_kv",
        .compatible_unshared_nextn_target => "compatible_unshared_nextn_target",
        .hidden_size_mismatch => "hidden_size_mismatch",
        .tokenizer_mismatch => "tokenizer_mismatch",
    };
}

pub fn main(allocator: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    if (args.len != 2) {
        print("usage: antfly-inference-dev gpt mtp-pair --model <target-model-dir> <draft-model-dir>\n", .{});
        return error.InvalidArguments;
    }
    var manifest = try manifest_mod.loadFromDir(allocator, args[0]);
    defer manifest.deinit();
    var gguf_report = try session_factory.inspectGgufModel(allocator, args[0]);
    defer if (gguf_report) |*report| report.deinit();
    try printGgufSummary(&manifest, gguf_report);
    try printMtpPairValidation(allocator, io, args[0], gguf_report, args[1]);
}

fn printMtpPairValidation(
    allocator: std.mem.Allocator,
    io: std.Io,
    target_model_dir: []const u8,
    target_report: ?session_factory.GgufInspectionReport,
    draft_model_dir: []const u8,
) !void {
    var draft_manifest = try manifest_mod.loadFromDir(allocator, draft_model_dir);
    defer draft_manifest.deinit();
    var draft_report = try session_factory.inspectGgufModel(allocator, draft_model_dir);
    defer if (draft_report) |*report| report.deinit();

    print("mtp_pair target={s} draft={s}\n", .{ target_model_dir, draft_model_dir });
    try printGgufSummary(&draft_manifest, draft_report);

    const target_cfg = if (target_report) |report| report.gpt_config else null;
    const draft_cfg = if (draft_report) |report| report.gpt_config else try loadGptConfigFromManifestConfig(allocator, &draft_manifest);
    const target_tokenizer = try tokenizerFingerprint(allocator, io, target_model_dir);
    defer if (target_tokenizer) |fp| allocator.free(fp);
    const draft_tokenizer = try tokenizerFingerprint(allocator, io, draft_model_dir);
    defer if (draft_tokenizer) |fp| allocator.free(fp);
    const tokenizer_match = tokenizersCompatible(target_tokenizer, draft_tokenizer);
    const masked_embeddings = try modelHasTensor(allocator, draft_model_dir, "masked_embedding.centroids.weight") and
        try modelHasTensor(allocator, draft_model_dir, "masked_embedding.token_ordering");

    if (target_cfg) |cfg| {
        print(
            "mtp_pair_target: hidden={d} layers={d} kv_shared_layers={d} sliding_pattern={d} tokenizer={s}\n",
            .{
                cfg.hidden_size,
                cfg.num_hidden_layers,
                cfg.num_kv_shared_layers,
                cfg.sliding_window_pattern,
                target_tokenizer orelse "none",
            },
        );
    } else {
        print("mtp_pair_target: gpt_config=none tokenizer={s}\n", .{target_tokenizer orelse "none"});
    }
    if (draft_cfg) |cfg| {
        print(
            "mtp_pair_draft: hidden={d} layers={d} kv_shared_layers={d} mtp_assistant={} mtp_backbone={d} mtp_centroids={d} mtp_top_k={d} masked_embeddings={} tokenizer={s}\n",
            .{
                cfg.hidden_size,
                cfg.num_hidden_layers,
                cfg.num_kv_shared_layers,
                cfg.gemma4_mtp_assistant,
                cfg.mtp_backbone_hidden_size,
                cfg.mtp_num_centroids,
                cfg.mtp_centroid_intermediate_top_k,
                masked_embeddings,
                draft_tokenizer orelse "none",
            },
        );
    } else {
        print("mtp_pair_draft: gpt_config=none masked_embeddings={} tokenizer={s}\n", .{ masked_embeddings, draft_tokenizer orelse "none" });
    }

    const verdict = mtpPairVerdict(target_cfg, draft_cfg, tokenizer_match);
    print("mtp_pair_verdict: {s}\n", .{mtpPairVerdictName(verdict)});
}

fn loadGptConfigFromManifestConfig(
    allocator: std.mem.Allocator,
    manifest: *const manifest_mod.ModelManifest,
) !?gpt_mod.Config {
    const config_path = manifest.config_path orelse return null;
    const config_bytes = c_file.readFile(allocator, config_path) catch return null;
    defer allocator.free(config_bytes);
    const cfg = gpt_mod.parseConfig(allocator, config_bytes) catch return null;
    if (cfg.family == .other) return null;
    return cfg;
}

fn mtpPairVerdict(target_cfg: ?gpt_mod.Config, draft_cfg: ?gpt_mod.Config, tokenizer_match: bool) MtpPairVerdict {
    const target = target_cfg orelse return .target_not_gpt;
    const draft = draft_cfg orelse return .assistant_not_gpt;
    if (!draft.gemma4_mtp_assistant) return .assistant_not_mtp;
    if (draft.mtp_backbone_hidden_size != target.hidden_size) return .hidden_size_mismatch;
    if (target.num_kv_shared_layers == 0) {
        if (draft.mtp_num_centroids == 0) return .compatible_unshared_nextn_target;
        return .unsupported_target_no_shared_kv;
    }
    if (!tokenizer_match) return .tokenizer_mismatch;
    return .compatible;
}

fn tokenizersCompatible(left: ?[]const u8, right: ?[]const u8) bool {
    if (left == null or right == null) return true;
    return std.mem.eql(u8, left.?, right.?);
}

fn tokenizerFingerprint(allocator: std.mem.Allocator, io: std.Io, model_dir: []const u8) !?[]const u8 {
    const names = [_][]const u8{
        "tokenizer.json",
        "tokenizer.model",
        "spiece.model",
    };
    for (names) |name| {
        const path = try std.fs.path.join(allocator, &.{ model_dir, name });
        defer allocator.free(path);
        const stat = std.Io.Dir.cwd().statFile(io, path, .{}) catch |err| switch (err) {
            error.FileNotFound => continue,
            error.NotDir => continue,
            else => return err,
        };
        return try std.fmt.allocPrint(allocator, "{s}:{d}:{d}", .{ name, stat.size, stat.mtime });
    }
    return null;
}

fn modelHasTensor(allocator: std.mem.Allocator, model_dir: []const u8, name: []const u8) !bool {
    var manifest = try manifest_mod.loadFromDir(allocator, model_dir);
    defer manifest.deinit();
    var store = try tensor_store_mod.openFromManifest(allocator, manifest);
    defer store.deinit();
    var tensor_ref = store.describeTensor(allocator, name) catch |err| switch (err) {
        error.TensorNotFound => return false,
        else => return err,
    };
    defer tensor_ref.deinit(allocator);
    return true;
}
