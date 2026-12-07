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
const build_options = @import("build_options");
const platform = @import("antfly_platform");
const common_config = @import("antfly_local_sources").common_config;
const common_secrets = @import("antfly_local_sources").common_secrets;
const preload_model_spec = @import("../common/preload_model_spec.zig");
const process_memory_budget = @import("antfly_local_sources").common_process_memory_budget;
const runtime_lifecycle = @import("../common/runtime_lifecycle.zig");
const inference = @import("inference_server");
const engine = @import("antfly_inference_engine");
const InferenceNode = if (engine.enabled) engine.Node else inference.server.Node;
const ModelRegistry = if (engine.enabled) engine.ModelRegistry else inference.registry.ModelRegistry;
const httpx = @import("httpx");

pub const ServerBudgetOverrides = inference.server.BudgetOverrides;

const runtime_paths = @import("antfly_inference_runtime_paths");
pub const defaultModelsDir = runtime_paths.defaultModelsDir;
pub const defaultMlDir = runtime_paths.defaultMlDir;
pub const defaultModelsDirForDataDir = runtime_paths.defaultModelsDirForDataDir;
pub const defaultModelsDirForDataDirAlloc = runtime_paths.defaultModelsDirForDataDirAlloc;
pub const defaultMlDirForDataDir = runtime_paths.defaultMlDirForDataDir;
pub const defaultMlDirForDataDirAlloc = runtime_paths.defaultMlDirForDataDirAlloc;

pub const SpawnedServer = struct {
    base_uri: []u8,
    listener_task: httpx.ListenerTask,
    node: *inference.server.Node,
    server: *httpx.Server,
    host: []u8,

    pub fn shutdown(self: *SpawnedServer, timeout_ms: u64) void {
        self.listener_task.shutdown(timeout_ms);
    }

    pub fn join(self: *SpawnedServer) !void {
        return try self.listener_task.join();
    }

    pub fn deinit(self: *SpawnedServer, alloc: std.mem.Allocator, _: std.Io) void {
        self.shutdown(30_000);
        self.join() catch |err| {
            std.log.err("embedded inference listener failed during shutdown err={s}", .{@errorName(err)});
        };
        self.server.deinit();
        alloc.destroy(self.server);
        self.node.deinit();
        alloc.destroy(self.node);
        alloc.free(self.base_uri);
        alloc.free(self.host);
        self.* = undefined;
    }
};

const EmbeddedServerConfig = struct {
    api_url: []const u8,
    models_dir: ?[]const u8 = null,
    allow_unknown_models: bool = true,
    ml_dir: ?[]const u8 = null,
    content_security: ?common_config.Config.ContentSecurityConfig = null,
    s3_credentials: ?common_config.Config.S3CredentialsConfig = null,
    generation_budget_overrides: ServerBudgetOverrides = .{},
    resources: platform.resource_policy.Resources = .{},
    process_memory_limit_bytes: usize = 0,
    process_memory_limit_provenance: inference.runtime.tier.memory.ProcessMemoryLimitProvenance = .automatic,
    preload: []const inference.server.WarmModel = &.{},
    allow_insecure_public_bind: bool = false,
};

fn inferenceProcessMemoryLimitProvenance(
    source: process_memory_budget.EffectiveSource,
) inference.runtime.tier.memory.ProcessMemoryLimitProvenance {
    return switch (source) {
        .explicit => .explicit,
        .cgroup_v2 => .cgroup_v2,
        .cgroup_v1 => .cgroup_v1,
        .host => .host,
        .unavailable => .unavailable,
    };
}

const BudgetOverridesMb = struct {
    host_budget_mb: ?usize = null,
    backend_budget_mb: ?usize = null,
    combined_budget_mb: ?usize = null,
    kv_budget_mb: ?usize = null,
    scratch_budget_mb: ?usize = null,
};

pub const parseBackendType = inference.backends.BackendType.parse;
pub const parseOptionalBackendType = inference.backends.BackendType.parseOptional;

fn parseKernelJitMode(value: []const u8) !inference.graph.kernel_jit.Mode {
    return std.meta.stringToEnum(inference.graph.kernel_jit.Mode, value) orelse error.InvalidArguments;
}

fn kernelJitModeFromConfig(mode: common_config.Config.InferenceConfig.KernelJitConfig.Mode) inference.graph.kernel_jit.Mode {
    return switch (mode) {
        .off => .off,
        .shadow => .shadow,
        .on => .on,
        .required => .required,
    };
}

// Precedence, field by field: CLI flag, then (mode only) the
// ANTFLY_INFERENCE_KERNEL_JIT_MODE env var, then the `--config` file's
// nested `inference.kernel_jit`, then the hardcoded default. When no
// config was loaded, `config_kernel_jit` is the zero-value default, which
// already matches `inference.graph.kernel_jit.Config{}`'s own defaults, so
// that tier is a no-op.
fn resolveKernelJitConfig(
    env_mode: ?[]const u8,
    cli_mode: ?inference.graph.kernel_jit.Mode,
    cli_cache_dir: ?[]const u8,
    cli_max_cache_bytes_mb: ?usize,
    cli_preload_budget_ms: ?u64,
    config_kernel_jit: common_config.Config.InferenceConfig.KernelJitConfig,
) !inference.graph.kernel_jit.Config {
    var resolved = inference.graph.kernel_jit.Config{
        .mode = kernelJitModeFromConfig(config_kernel_jit.mode),
        .cache_dir = config_kernel_jit.cache_dir,
        .max_cache_bytes_mb = config_kernel_jit.max_cache_bytes_mb,
        .preload_budget_ms = config_kernel_jit.preload_budget_ms,
    };
    if (cli_mode) |value|
        resolved.mode = value
    else if (env_mode) |value|
        resolved.mode = try parseKernelJitMode(value);
    if (cli_cache_dir) |value| resolved.cache_dir = value;
    if (cli_max_cache_bytes_mb) |value| resolved.max_cache_bytes_mb = value;
    if (cli_preload_budget_ms) |value| resolved.preload_budget_ms = value;
    try resolved.validate();
    return resolved;
}

fn promptCacheFromConfig(cfg: common_config.Config.InferenceConfig.PromptCacheConfig) inference.server.PromptCacheConfig {
    return .{
        .enabled = cfg.enabled,
        .mode = switch (cfg.mode) {
            .simple => .simple,
            .block_hash => .block_hash,
            .radix => .radix,
        },
        .max_bytes_mb = cfg.max_bytes_mb,
        .min_tokens = cfg.min_tokens,
        .ttl_ms = cfg.ttl_ms,
    };
}

// `antfly inference run`'s own default prompt cache is enabled; only follow
// the config file's `prompt_cache` (which itself defaults `enabled` to false
// once present) when the key was actually configured.
fn resolveRunPromptCache(config: ?*const common_config.Config) inference.server.PromptCacheConfig {
    const cfg = config orelse return .{};
    if (!cfg.inference.prompt_cache_configured) return .{};
    return promptCacheFromConfig(cfg.inference.prompt_cache);
}

const default_run_keep_alive_ms: u64 = 300_000;

const parseRunKeepAliveMs = platform.inference_settings.parseKeepAliveMs;

// Use the shared duration contract, or the server default when omitted.
fn resolveRunKeepAliveMs(config: ?*const common_config.Config) !u64 {
    const cfg = config orelse return default_run_keep_alive_ms;
    if (cfg.inference.keep_alive) |value| return try parseRunKeepAliveMs(value);
    return default_run_keep_alive_ms;
}

fn parsePreloadModelKind(value: []const u8) ?inference.server.WarmModelKind {
    const info = @typeInfo(inference.server.WarmModelKind).@"enum";
    inline for (info.field_names, info.field_values) |reflected_name, field_value| {
        if (std.mem.eql(u8, value, reflected_name)) return @fromBackingInt(@intCast(field_value));
    }
    return null;
}

fn parsePreloadModelFlag(value: []const u8) !inference.server.WarmModel {
    const spec = try preload_model_spec.parse(value);
    return .{
        .kind = parsePreloadModelKind(spec.kind) orelse return error.InvalidArguments,
        .name = spec.name,
        .backend = if (spec.backend) |backend| parseBackendType(backend) orelse return error.InvalidArguments else null,
        .format = null,
        .quantization = null,
    };
}

pub fn run(init: std.process.Init) !void {
    const alloc = init.gpa;

    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, alloc);
    defer args.deinit();

    const argv0 = args.next() orelse "antfly inference";
    return try runFromIterator(init, argv0, &args);
}

pub fn runFromIterator(
    init: std.process.Init,
    _: []const u8,
    args: *std.process.Args.Iterator,
) !void {
    const alloc = init.gpa;
    const io = init.io;

    const command = args.next() orelse "run";
    if (std.mem.startsWith(u8, command, "--") and
        !std.mem.eql(u8, command, "--help"))
    {
        if (std.mem.eql(u8, command, "--output")) {
            const format = std.meta.stringToEnum(engine.ModelListFormat, args.next() orelse "") orelse {
                std.debug.print("inference list: --output requires auto, table, json, or compact\n", .{});
                return error.CliDiagnosticReported;
            };
            if (std.mem.eql(u8, args.next() orelse "", "list")) return try listModels(alloc, io, args, format);
        }
        std.debug.print("inference: supported global option is --output auto|table|json|compact before inference list\n", .{});
        return error.CliDiagnosticReported;
    }

    if (std.mem.eql(u8, command, "_worker")) {
        return if (engine.enabled) engine.runCommand(.worker, init, &.{}, "") else @import("antfly_inference_host").worker_module.runChild(alloc, io);
    }

    if (std.mem.eql(u8, command, "run")) {
        if (runHelpRequested(args)) {
            printUsage();
            return;
        }
        return try runServer(alloc, io, args);
    } else if (std.mem.eql(u8, command, "embed")) {
        return try (if (engine.enabled) engine.runCommand(.embed, init, try collectArgs(alloc, args), "") else inference.native_embed.main(alloc, io, try collectArgs(alloc, args)));
    } else if (std.mem.eql(u8, command, "rerank")) {
        return try (if (engine.enabled) engine.runCommand(.rerank, init, try collectArgs(alloc, args), "") else inference.native_rerank.main(alloc, io, try collectArgs(alloc, args)));
    } else if (std.mem.eql(u8, command, "decisions")) {
        return try (if (engine.enabled) engine.runCommand(.decisions, init, try collectArgs(alloc, args), "") else inference.native_decide.main(alloc, io, try collectArgs(alloc, args), false));
    } else if (std.mem.eql(u8, command, "a4b-pack")) {
        return try (if (engine.enabled) engine.runCommand(.a4b_pack, init, try collectArgs(alloc, args), "") else inference.native_a4b_pack.main(alloc, io, try collectArgs(alloc, args)));
    } else if (std.mem.eql(u8, command, "quant-kernel-codegen")) {
        return try (if (engine.enabled) engine.runCommand(.quant_kernel_codegen, init, try collectArgs(alloc, args), "") else inference.native_quant_kernel_codegen.main(alloc, io, try collectArgs(alloc, args)));
    } else if (std.mem.eql(u8, command, "bench-cuda")) {
        return try (if (engine.enabled) engine.runCommand(.bench_cuda, init, try collectArgs(alloc, args), "") else inference.cuda_microbench.main(alloc, io, try collectArgs(alloc, args)));
    } else if (std.mem.eql(u8, command, "metal-info")) {
        return if (engine.enabled) engine.runCommand(.metal_info, init, &.{}, "") else inference.printMetalInfo();
    } else if (std.mem.eql(u8, command, "version")) {
        std.debug.print("antfly inference {s}\n", .{@import("build_info").version()});
    } else if (std.mem.eql(u8, command, "classify")) {
        return try (if (engine.enabled) engine.runCommand(.classify, init, try collectArgs(alloc, args), "") else inference.native_classify.main(alloc, io, try collectArgs(alloc, args)));
    } else if (std.mem.eql(u8, command, "generate")) {
        (if (engine.enabled) engine.runCommand(.generate, init, try collectArgs(alloc, args), "") else inference.native_generate.main(alloc, io, try collectArgs(alloc, args))) catch |err| switch (err) {
            error.WarmInferenceServerUnavailable => {
                std.debug.print(
                    "warm inference server unavailable; start one with `antfly inference run --preload-model generator:<model>` and pass --server\n",
                    .{},
                );
                std.process.exit(1);
            },
            error.UnsupportedServerGenerateOption => {
                std.debug.print("--require-server does not support one of the requested generate options\n", .{});
                std.process.exit(1);
            },
            else => return err,
        };
        return;
    } else if (std.mem.eql(u8, command, "chat")) {
        return try (if (engine.enabled) engine.runCommand(.chat, init, try collectArgs(alloc, args), "") else inference.native_chat.main(alloc, io, try collectArgs(alloc, args)));
    } else if (std.mem.eql(u8, command, "compile-artifact")) {
        return try (if (engine.enabled) engine.runCommand(.compile_artifact, init, try collectArgs(alloc, args), "") else inference.native_compile.main(alloc, io, try collectArgs(alloc, args)));
    } else if (std.mem.eql(u8, command, "export")) {
        return try (if (engine.enabled) engine.runCommand(.export_model, init, try collectArgs(alloc, args), "") else inference.native_export.main(alloc, io, try collectArgs(alloc, args)));
    } else if (std.mem.eql(u8, command, "quantize")) {
        return try (if (engine.enabled) engine.runCommand(.quantize, init, try collectArgs(alloc, args), "") else inference.native_quantize.main(alloc, io, try collectArgs(alloc, args)));
    } else if (std.mem.eql(u8, command, "run-artifact")) {
        return try (if (engine.enabled) engine.runCommand(.run_artifact, init, try collectArgs(alloc, args), "") else inference.native_run_artifact.main(alloc, io, try collectArgs(alloc, args)));
    } else if (std.mem.eql(u8, command, "transcribe")) {
        return try (if (engine.enabled) engine.runCommand(.transcribe, init, try collectArgs(alloc, args), "") else inference.native_transcribe.main(alloc, io, try collectArgs(alloc, args)));
    } else if (std.mem.eql(u8, command, "read")) {
        return try (if (engine.enabled) engine.runCommand(.read, init, try collectArgs(alloc, args), "") else inference.native_read.main(alloc, io, try collectArgs(alloc, args)));
    } else if (std.mem.eql(u8, command, "extract")) {
        const command_args = try collectArgs(alloc, args);
        if (isStructuredExtraction(command_args)) {
            return try (if (engine.enabled) engine.runCommand(.extract_v2, init, command_args, "") else inference.native_decide.main(alloc, io, command_args, true));
        }
        return try (if (engine.enabled) engine.runCommand(.extract, init, command_args, "") else inference.native_extract.main(alloc, io, command_args));
    } else if (std.mem.eql(u8, command, "compare")) {
        return try (if (engine.enabled) engine.runCommand(.compare, init, try collectArgs(alloc, args), "") else inference.compare_generate.main(alloc, io, try collectArgs(alloc, args)));
    } else if (std.mem.eql(u8, command, "finetune")) {
        return try (if (engine.enabled) engine.runCommand(.finetune, init, try collectArgs(alloc, args), "") else inference.finetune_cli.main(init, try collectArgs(alloc, args)));
    } else if (std.mem.eql(u8, command, "cuda-info")) {
        return try (if (engine.enabled) engine.runCommand(.cuda_info, init, try collectArgs(alloc, args), "") else inference.cuda_info.main(alloc, io, try collectArgs(alloc, args)));
    } else if (std.mem.eql(u8, command, "smoke")) {
        return try (if (engine.enabled) engine.runCommand(.smoke, init, try collectArgs(alloc, args), "") else inference.native_smoke.main(alloc, io, try collectArgs(alloc, args)));
    } else if (std.mem.eql(u8, command, "list")) {
        return try listModels(alloc, io, args, .auto);
    } else if (std.mem.eql(u8, command, "pull")) {
        return try pullModel(alloc, io, args);
    } else if (std.mem.eql(u8, command, "rm") or std.mem.eql(u8, command, "remove")) {
        return try removeModels(alloc, io, args);
    } else if (std.mem.eql(u8, command, "prune")) {
        return try pruneModels(alloc, io, args);
    } else if (std.mem.eql(u8, command, "convert")) {
        return try (if (engine.enabled) engine.runCommand(.convert, init, try collectArgs(alloc, args), "") else inference.tabular.cli.convertMain(alloc, io, try collectArgs(alloc, args)));
    } else if (std.mem.eql(u8, command, "--help") or std.mem.eql(u8, command, "-h") or std.mem.eql(u8, command, "help")) {
        printUsage();
    } else {
        std.debug.print("unknown command: {s}\n", .{command});
        printUsage();
        return error.InvalidArguments;
    }
}

fn isStructuredExtraction(args: []const []const u8) bool {
    return args.len >= 2 and std.mem.eql(u8, args[1], "--request");
}

test "structured extraction request selects the JSON interface" {
    try std.testing.expect(isStructuredExtraction(&.{ "models", "--request", "request.json" }));
    try std.testing.expect(!isStructuredExtraction(&.{ "model", "text" }));
    try std.testing.expect(!isStructuredExtraction(&.{}));
}

fn runHelpRequested(args: *std.process.Args.Iterator) bool {
    var probe = args.*;
    var saw_flag = false;
    while (probe.next()) |arg| {
        if (std.mem.eql(u8, arg, "--help") or std.mem.eql(u8, arg, "-h")) return true;
        if (std.mem.startsWith(u8, arg, "-")) {
            saw_flag = true;
            continue;
        }
        // `help` is a request only before any flag, never a flag value such
        // as `--models-dir help`.
        if (!saw_flag and std.mem.eql(u8, arg, "help")) return true;
    }
    return false;
}

fn resolveRunMaxConcurrentRequests(cli: ?u32, cfg: ?*const common_config.Config) usize {
    return @intCast(cli orelse if (cfg) |config|
        config.resources.inference.admission.max_concurrent_requests
    else
        common_config.default_inference_max_concurrent_requests);
}

// Standalone serving uses the same resources and inference sections as the DB.
fn isNamedGeneratedExtractor(value: std.json.Value) bool {
    if (value != .object) return false;
    const method = value.object.get("method") orelse return false;
    return method == .string and std.mem.eql(u8, method.string, "generated");
}

fn parseRunConfig(alloc: std.mem.Allocator, raw: []const u8) !common_config.Config {
    return parseRunConfigWithSecrets(alloc, raw, null);
}

fn parseRunConfigWithSecrets(alloc: std.mem.Allocator, raw: []const u8, store: ?*common_secrets.FileStore) !common_config.Config {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    var parsed = try std.json.parseFromSlice(std.json.Value, scratch, raw, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidConfig;
    var root = &parsed.value.object;
    // The common runtime bindings are a separate configuration contract.
    // Named generated extractors are owned by the inference listener.
    if (root.getPtr("extractors")) |extractors| {
        if (extractors.* == .object) {
            var index: usize = 0;
            while (index < extractors.object.count()) {
                if (isNamedGeneratedExtractor(extractors.object.values()[index])) {
                    _ = extractors.object.swapRemove(extractors.object.keys()[index]);
                } else {
                    index += 1;
                }
            }
        }
    }
    var model_config = if (root.get("inference")) |value| switch (value) {
        .object => value.object,
        else => return error.InvalidConfig,
    } else std.json.ObjectMap{};
    platform.inference_settings.validateCanonicalLocations(root.*) catch return error.InvalidConfig;
    const prompt_cache_configured = model_config.contains("prompt_cache");
    // Model artifact tags have a wider CLI vocabulary than the shared
    // schema enum (e.g. Q4_K_M). Reuse the raw
    // preload parser so those tags retain their exact spelling.
    const preload_value = model_config.fetchSwapRemove("preload");
    if (root.contains("inference") or model_config.count() > 0 or preload_value != null) {
        try root.put(scratch, "inference", .{ .object = model_config });
    }
    const normalized = try std.json.Stringify.valueAlloc(scratch, parsed.value, .{});
    var config = try common_config.Config.parseFromSliceWithSecrets(alloc, normalized, store);
    errdefer config.deinit();
    if (preload_value) |entry| {
        var preload_object = std.json.ObjectMap{};
        try preload_object.put(scratch, "preload", entry.value);
        config.inference.preload = try common_config.parseInferencePreloadModels(alloc, .{ .object = preload_object });
    }
    for (config.inference.preload) |*model| try normalizeRunPreloadName(alloc, model);
    config.inference.prompt_cache_configured = prompt_cache_configured;
    return config;
}

fn stripHuggingFacePrefix(name: []const u8) []const u8 {
    return if (std.mem.startsWith(u8, name, "hf:")) name[3..] else name;
}

// Warming resolves by name, so config artifact preferences must be part of the
// same reference used by the CLI and registry. Config retains ownership.
fn normalizeRunPreloadName(alloc: std.mem.Allocator, model: *common_config.Config.InferenceConfig.WarmModelConfig) !void {
    const name = stripHuggingFacePrefix(model.name);
    if (model.format != null or model.quantization != null) {
        if (std.mem.indexOfScalar(u8, name, ':')) |separator| {
            var selection = std.mem.splitScalar(u8, name[separator + 1 ..], ':');
            const format = selection.next().?;
            const quantization = selection.next();
            if (selection.next() != null) return error.InvalidConfig;
            if (!validRunArtifactFormat(format)) return error.InvalidConfig;
            if (model.format) |expected| {
                if (!std.mem.eql(u8, format, expected)) return error.InvalidConfig;
            }
            if (model.quantization) |expected| {
                if (expected.len == 0 or !std.mem.eql(u8, quantization orelse "", expected)) return error.InvalidConfig;
            }
        } else {
            const format = model.format orelse return error.InvalidConfig;
            if (!validRunArtifactFormat(format) or name.len == 0) return error.InvalidConfig;
            const qualified = if (model.quantization) |quantization| blk: {
                if (quantization.len == 0 or std.mem.indexOfScalar(u8, quantization, ':') != null) return error.InvalidConfig;
                break :blk try std.fmt.allocPrint(alloc, "{s}:{s}:{s}", .{ name, format, quantization });
            } else try std.fmt.allocPrint(alloc, "{s}:{s}", .{ name, format });
            alloc.free(model.name);
            model.name = qualified;
            return;
        }
    }
    if (name.len != model.name.len) {
        const normalized = try alloc.dupe(u8, name);
        alloc.free(model.name);
        model.name = normalized;
    }
}

fn validRunArtifactFormat(format: []const u8) bool {
    inline for (.{ "gguf", "onnx", "safetensors", "hybrid" }) |supported| {
        if (std.mem.eql(u8, format, supported)) return true;
    }
    return false;
}

fn runConfiguredWarmModel(model: common_config.Config.InferenceConfig.WarmModelConfig) !inference.server.WarmModel {
    if (model.name.len == 0) return error.InvalidConfig;
    return .{
        .kind = parsePreloadModelKind(model.kind) orelse return error.InvalidArguments,
        .name = model.name,
        .pin = model.pin,
        .backend = try parseOptionalBackendType(model.backend),
        .cuda_precision = if (model.cuda_precision) |value| switch (value) {
            .auto => .auto,
            .fp32 => .fp32,
            .fp16 => .fp16,
            .bf16 => .bf16,
        } else null,
        .format = model.format,
        .quantization = model.quantization,
        .residency_mode = if (model.residency_mode) |mode| switch (mode) {
            .auto => .auto,
            .resident => .resident,
            .streamed => .streamed,
        } else null,
        .memory_budget_mb = model.memory_budget_mb,
    };
}

const RunModelOverrides = struct {
    models_dir: ?[]const u8 = null,
    ml_dir: ?[]const u8 = null,
    max_loaded_models: ?usize = null,
    preload: []const inference.server.WarmModel = &.{},
};

const RunModelSettings = struct {
    models_dir: ?[]const u8,
    ml_dir: ?[]const u8,
    max_loaded_models: usize,
    // Owns the slice only; model strings borrow config/CLI storage.
    preload: []inference.server.WarmModel,
};

fn resolveRunModelSettings(alloc: std.mem.Allocator, config: ?*const common_config.Config, cli: RunModelOverrides) !RunModelSettings {
    const cfg: common_config.Config.InferenceConfig = if (config) |value| value.inference else .{};
    const max_loaded_models = cli.max_loaded_models orelse if (cfg.max_loaded_models) |limit|
        std.math.cast(usize, limit) orelse return error.InvalidInferenceModelCacheConfig
    else
        10;
    const models_dir = cli.models_dir orelse cfg.models_dir;
    const ml_dir = cli.ml_dir orelse cfg.ml_dir;
    for ([_]?[]const u8{ models_dir, ml_dir }) |maybe_path| {
        if (maybe_path) |path| {
            if (path.len == 0 or std.mem.indexOfScalar(u8, path, 0) != null) return error.InvalidConfig;
        }
    }
    const preload = try alloc.alloc(inference.server.WarmModel, if (cli.preload.len > 0) cli.preload.len else cfg.preload.len);
    errdefer alloc.free(preload);
    if (cli.preload.len > 0) {
        @memcpy(preload, cli.preload);
        // CLI selects the list; it cannot express per-model memory policies.
        // Preserve those only for an identical kind/reference/backend from
        // config, never from an unrelated model or another artifact variant.
        for (preload) |*warm| {
            var matched = false;
            for (cfg.preload) |model| {
                if (!std.mem.eql(u8, model.name, stripHuggingFacePrefix(warm.name))) continue;
                const configured = try runConfiguredWarmModel(model);
                if (configured.kind != warm.kind or configured.backend != warm.backend) continue;
                if (matched) return error.AmbiguousPreloadModelConfig;
                matched = true;
                warm.pin = configured.pin; // CLI identity flags do not specify retention.
                warm.cuda_precision = warm.cuda_precision orelse configured.cuda_precision;
                warm.residency_mode = warm.residency_mode orelse configured.residency_mode;
                warm.memory_budget_mb = warm.memory_budget_mb orelse configured.memory_budget_mb;
            }
        }
    } else {
        for (cfg.preload, preload) |model, *warm| {
            warm.* = try runConfiguredWarmModel(model);
        }
    }
    return .{ .models_dir = models_dir, .ml_dir = ml_dir, .max_loaded_models = max_loaded_models, .preload = preload };
}

fn runServer(alloc: std.mem.Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    // Help is side-effect free and wins over every run option, even if it
    // follows an otherwise invalid value. Probe a copy so normal parsing can
    // still consume the original iterator.
    var help_probe = args.*;
    var first_arg = true;
    while (help_probe.next()) |arg| {
        if (std.mem.eql(u8, arg, "--help") or std.mem.eql(u8, arg, "-h") or
            (first_arg and std.mem.eql(u8, arg, "help")))
        {
            printUsage();
            return;
        }
        first_arg = false;
    }

    var host: []const u8 = "127.0.0.1";
    var port: u16 = 8090;
    var model_overrides = RunModelOverrides{};
    var config_path: ?[]const u8 = null;
    var max_concurrent_requests_override: ?u32 = null;
    var max_work_units_override: ?u32 = null;
    var http_max_connections = (inference.server.NodeConfig{}).http_max_connections;
    var http_max_request_tasks = (inference.server.NodeConfig{}).http_max_request_tasks;
    var process_memory_budget_mb_override: ?usize = null;
    var budget_overrides_mb = BudgetOverridesMb{};
    var kernel_jit_mode_override: ?inference.graph.kernel_jit.Mode = null;
    var kernel_jit_cache_dir_override: ?[]const u8 = null;
    var kernel_jit_max_cache_bytes_mb_override: ?usize = null;
    var kernel_jit_preload_budget_ms_override: ?u64 = null;
    var allow_insecure_public_bind = false;
    var allow_unknown_models = true;
    var preload_models = std.ArrayListUnmanaged(inference.server.WarmModel).empty;
    defer preload_models.deinit(alloc);

    while (args.next()) |arg| {
        if (isHelpArg(arg)) {
            printUsage();
            return;
        } else if (std.mem.eql(u8, arg, "--host")) {
            host = args.next() orelse host;
        } else if (std.mem.eql(u8, arg, "--port")) {
            if (args.next()) |p| port = std.fmt.parseInt(u16, p, 10) catch 8090;
        } else if (std.mem.eql(u8, arg, "--models-dir")) {
            model_overrides.models_dir = args.next() orelse return error.InvalidArguments;
        } else if (std.mem.eql(u8, arg, "--ml-dir")) {
            model_overrides.ml_dir = args.next() orelse return error.InvalidArguments;
        } else if (std.mem.eql(u8, arg, "--max-loaded-models")) {
            model_overrides.max_loaded_models = try std.fmt.parseInt(
                usize,
                args.next() orelse return error.InvalidArguments,
                10,
            );
        } else if (std.mem.eql(u8, arg, "--config")) {
            config_path = args.next() orelse return error.InvalidArguments;
        } else if (std.mem.eql(u8, arg, "--max-concurrent-requests")) {
            max_concurrent_requests_override = try std.fmt.parseInt(
                u32,
                args.next() orelse return error.InvalidArguments,
                10,
            );
        } else if (std.mem.eql(u8, arg, "--max-work-units")) {
            max_work_units_override = try std.fmt.parseInt(u32, args.next() orelse return error.InvalidArguments, 10);
        } else if (std.mem.eql(u8, arg, "--http-max-connections")) {
            http_max_connections = try std.fmt.parseInt(u32, args.next() orelse return error.InvalidArguments, 10);
        } else if (std.mem.eql(u8, arg, "--http-max-request-tasks")) {
            http_max_request_tasks = try std.fmt.parseInt(u32, args.next() orelse return error.InvalidArguments, 10);
        } else if (std.mem.eql(u8, arg, "--process-memory-budget-mb")) {
            process_memory_budget_mb_override = try parseBudgetMbArg(args);
        } else if (std.mem.eql(u8, arg, "--host-budget-mb")) {
            budget_overrides_mb.host_budget_mb = try parseBudgetMbArg(args);
        } else if (std.mem.eql(u8, arg, "--backend-budget-mb")) {
            budget_overrides_mb.backend_budget_mb = try parseBudgetMbArg(args);
        } else if (std.mem.eql(u8, arg, "--combined-budget-mb")) {
            budget_overrides_mb.combined_budget_mb = try parseBudgetMbArg(args);
        } else if (std.mem.eql(u8, arg, "--kv-budget-mb")) {
            budget_overrides_mb.kv_budget_mb = try parseBudgetMbArg(args);
        } else if (std.mem.eql(u8, arg, "--scratch-budget-mb")) {
            budget_overrides_mb.scratch_budget_mb = try parseBudgetMbArg(args);
        } else if (std.mem.eql(u8, arg, "--preload-model")) {
            try preload_models.append(alloc, try parsePreloadModelFlag(args.next() orelse return error.InvalidArguments));
        } else if (std.mem.eql(u8, arg, "--kernel-jit-mode")) {
            kernel_jit_mode_override = try parseKernelJitMode(args.next() orelse return error.MissingKernelJitMode);
        } else if (std.mem.eql(u8, arg, "--kernel-jit-cache-dir")) {
            kernel_jit_cache_dir_override = args.next() orelse return error.InvalidArguments;
        } else if (std.mem.eql(u8, arg, "--kernel-jit-max-cache-mb")) {
            kernel_jit_max_cache_bytes_mb_override = try std.fmt.parseInt(
                usize,
                args.next() orelse return error.InvalidArguments,
                10,
            );
        } else if (std.mem.eql(u8, arg, "--kernel-jit-preload-budget-ms")) {
            kernel_jit_preload_budget_ms_override = try std.fmt.parseInt(
                u64,
                args.next() orelse return error.InvalidArguments,
                10,
            );
        } else if (std.mem.eql(u8, arg, "--allow-insecure-public-bind")) {
            allow_insecure_public_bind = true;
        } else if (std.mem.eql(u8, arg, "--allow-unknown-models")) {
            allow_unknown_models = true;
        } else {
            return error.InvalidArguments;
        }
    }

    var extractor_arena = std.heap.ArenaAllocator.init(alloc);
    defer extractor_arena.deinit();
    const extractor_alloc = extractor_arena.allocator();
    var generated_extractors: std.ArrayList(inference.server.NamedGeneratedExtractor) = .empty;
    var secret_store: ?common_secrets.FileStore = null;
    defer if (secret_store) |*store| store.deinit();
    var loaded_config: ?common_config.Config = if (config_path) |path| blk: {
        const raw = try std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(16 * 1024 * 1024));
        defer alloc.free(raw);
        const tree = try std.json.parseFromSliceLeaky(std.json.Value, extractor_alloc, raw, .{ .allocate = .alloc_always });
        if (tree == .object) if (tree.object.get("secrets")) |value| {
            var settings = try common_secrets.parseConfig(alloc, value);
            defer settings.deinit();
            secret_store = try common_secrets.FileStore.initConfiguredWithIo(alloc, io, settings.value);
        };
        const store = if (secret_store) |*value| value else null;
        if (tree == .object) if (tree.object.get("extractors")) |entries| {
            if (entries != .object) return error.InvalidConfig;
            for (entries.object.keys(), entries.object.values()) |name, value| {
                if (!isNamedGeneratedExtractor(value)) continue;
                // Resolve the explicit endpoint before the shared parser normalizes
                // url/api_url and hosted registration checks the scheme.
                var resolved = value;
                if (resolved.object.getPtr("generator")) |generator| {
                    if (inference.server.NamedGeneratedExtractor.explicitEndpointField(generator.*)) |name_of_field| {
                        const field = generator.object.getPtr(name_of_field).?;
                        if (field.* == .string and common_secrets.parseSecretReference(field.string) != null)
                            field.string = try common_secrets.resolveReferenceOwned(extractor_alloc, store, field.string);
                    }
                }
                var entry = try inference.server.NamedGeneratedExtractor.parse(extractor_alloc, name, resolved);
                if (entry.config.generator.api_key) |key|
                    entry.config.generator.api_key = try common_secrets.resolveReferenceOwned(extractor_alloc, store, key);
                try generated_extractors.append(extractor_alloc, entry);
            }
        };
        break :blk parseRunConfigWithSecrets(alloc, raw, store) catch |err| {
            platform.inference_settings.diagnoseInvalidConfig(alloc, raw);
            return err;
        };
    } else null;
    defer if (loaded_config) |*config| config.deinit();
    model_overrides.preload = preload_models.items;
    const model_settings = try resolveRunModelSettings(alloc, if (loaded_config) |*config| config else null, model_overrides);
    defer alloc.free(model_settings.preload);
    const models_dir = model_settings.models_dir orelse defaultModelsDir(alloc);
    const ml_dir = model_settings.ml_dir orelse defaultMlDir(alloc);
    var resource_policy = if (loaded_config) |config| config.resources else platform.resource_policy.Resources{};
    if (max_work_units_override) |value| resource_policy.inference.admission.max_work_units = value;
    if (budget_overrides_mb.host_budget_mb) |value| resource_policy.inference.memory.max_host_bytes = try std.math.mul(usize, value, 1024 * 1024);
    if (budget_overrides_mb.backend_budget_mb) |value| resource_policy.inference.memory.max_device_bytes = try std.math.mul(usize, value, 1024 * 1024);
    if (budget_overrides_mb.combined_budget_mb) |value| resource_policy.inference.memory.max_combined_bytes = try std.math.mul(usize, value, 1024 * 1024);
    if (budget_overrides_mb.kv_budget_mb) |value| resource_policy.inference.memory.max_kv_bytes = try std.math.mul(usize, value, 1024 * 1024);
    if (budget_overrides_mb.scratch_budget_mb) |value| resource_policy.inference.memory.max_scratch_bytes = try std.math.mul(usize, value, 1024 * 1024);
    const max_concurrent_requests = resolveRunMaxConcurrentRequests(
        max_concurrent_requests_override,
        if (loaded_config) |*config| config else null,
    );
    const process_memory_resolution = try process_memory_budget.resolveSystemWithConfig(
        process_memory_budget_mb_override,
        platform.env.getenv(process_memory_budget.canonical_env),
        platform.env.getenv(process_memory_budget.inference_compat_env),
        if (loaded_config) |config| config.resources.memory.max_bytes else 0,
    );

    const kernel_jit = try resolveKernelJitConfig(
        platform.env.getenv("ANTFLY_INFERENCE_KERNEL_JIT_MODE"),
        kernel_jit_mode_override,
        kernel_jit_cache_dir_override,
        kernel_jit_max_cache_bytes_mb_override,
        kernel_jit_preload_budget_ms_override,
        if (loaded_config) |*config| config.inference.kernel_jit else .{},
    );
    const keep_alive_ms = try resolveRunKeepAliveMs(if (loaded_config) |*config| config else null);
    const prompt_cache = resolveRunPromptCache(if (loaded_config) |*config| config else null);

    std.debug.print("antfly inference\n", .{});
    std.debug.print("ai models: {s}\n", .{models_dir});
    std.debug.print("ml models: {s}\n", .{ml_dir});
    std.debug.print("kernel jit: mode={s} cache_mb={d} preload_budget_ms={d}\n", .{
        @tagName(kernel_jit.mode),
        kernel_jit.max_cache_bytes_mb,
        kernel_jit.preload_budget_ms,
    });
    std.debug.print("keep alive: {d}ms\n", .{keep_alive_ms});
    std.debug.print("prompt cache: enabled={} mode={s}\n", .{ prompt_cache.enabled, @tagName(prompt_cache.mode) });
    std.log.info(
        "process memory policy input_source={s} effective_source={s} configured_limit_bytes={d} effective_limit_bytes={d}",
        .{
            @tagName(process_memory_resolution.source),
            @tagName(process_memory_resolution.effective_source),
            process_memory_resolution.configured_limit_bytes,
            process_memory_resolution.limit_bytes,
        },
    );

    const audio_readers = if (loaded_config) |*config| try config.transcribers.hostedReaders(alloc) else &.{};
    defer alloc.free(audio_readers);
    const image_readers = if (loaded_config) |*config|
        try inference.server.NamedImageReader.collect(alloc, config.readers.configs)
    else
        &.{};
    defer alloc.free(image_readers);
    var node = try InferenceNode.init(alloc, .{
        .audio_readers = audio_readers,
        .image_readers = image_readers,
        .generated_extractors = generated_extractors.items,
        .models_dir = models_dir,
        .ml_dir = ml_dir,
        .max_loaded_models = model_settings.max_loaded_models,
        .max_concurrent_requests = max_concurrent_requests,
        .http_max_connections = http_max_connections,
        .http_max_request_tasks = http_max_request_tasks,
        .generation_budget_overrides = resource_policy.inference.memory.limits(inference.server.BudgetOverrides),
        .cooperative_execution = inference.server.CooperativeExecutionConfig.fromSettings(if (loaded_config) |cfg| cfg.inference.cooperative_execution else .{}),
        .generation_batching = inference.server.GenerationBatchingConfig.fromSettings(if (loaded_config) |cfg| cfg.inference.generation_batching else .{}),
        .max_work_units = resource_policy.inference.admission.workCapacity(),
        .request_limits = resource_policy.inference.request_limits,
        .content_security = if (loaded_config) |cfg| cfg.inference.content_security else null,
        .s3_credentials = if (loaded_config) |cfg| cfg.inference.s3_credentials else null,
        .http_max_body_bytes = try inference.server.httpBodyLimitBytesFromMib(if (loaded_config) |cfg| cfg.inference.http_max_body_mb else 10),
        .process_memory_limit_bytes = process_memory_resolution.limit_bytes,
        .process_memory_limit_provenance = inferenceProcessMemoryLimitProvenance(
            process_memory_resolution.effective_source,
        ),
        .preload = model_settings.preload,
        .kernel_jit = kernel_jit,
        .keep_alive_ms = keep_alive_ms,
        .prompt_cache = prompt_cache,
        .allow_insecure_public_bind = allow_insecure_public_bind,
        .allow_unknown_models = allow_unknown_models,
        .process_termination_available = platform.env.getenvBool(
            platform.inference_process_supervisor.worker_env,
        ),
    });
    defer node.deinit();

    // Bind the caller-owned runtime before warmup so model loading, tokenizer
    // work, and backend sessions all compose with the same executor.
    try node.attachIo(io);
    try node.warmConfiguredGenerators(alloc);
    node.configureForcedRunAdmissionDenialsFromEnvironmentForTesting();
    try node.startReadinessInventory(io);

    node.validateHttpBind(host) catch |err| {
        std.log.err(
            "refusing non-loopback inference bind {s}:{d}: standalone inference has no built-in auth or TLS; pass --allow-insecure-public-bind only behind trusted network controls",
            .{ host, port },
        );
        return err;
    };
    if (comptime engine.enabled) {
        var signals = runtime_lifecycle.ProcessSignalScope.install();
        defer signals.deinit();
        var supervisor = runtime_lifecycle.RuntimeSupervisor.init(30_000);
        defer supervisor.markStopped();
        const Lifetime = struct {
            signals: *runtime_lifecycle.ProcessSignalScope,
            supervisor: *runtime_lifecycle.RuntimeSupervisor,
            fn get(raw: *anyopaque) *@This() {
                return @ptrCast(@alignCast(raw));
            }
            fn poll(raw: *anyopaque) callconv(.c) u8 {
                const self = get(raw);
                return @intFromBool(self.supervisor.shouldStop(self.signals.cancellationRequested()));
            }
            fn ready(raw: *anyopaque) callconv(.c) @import("antfly_runtime_abi").error_abi.Status {
                get(raw).supervisor.publishReady() catch |err| return @import("antfly_runtime_abi").error_abi.statusFromError(err);
                return .ok;
            }
            fn fail(raw: *anyopaque, status: @import("antfly_runtime_abi").error_abi.Status) callconv(.c) void {
                _ = @intFromError(get(raw).supervisor.fail("inference", "public-http", @import("antfly_runtime_abi").error_abi.errorFromStatus(status)));
            }
            fn cancel(raw: *anyopaque) callconv(.c) void {
                get(raw).supervisor.requestShutdown();
            }
            fn remaining(raw: *anyopaque) callconv(.c) u64 {
                return get(raw).supervisor.deadline().remainingMilliseconds();
            }
        };
        var lifetime = Lifetime{ .signals = &signals, .supervisor = &supervisor };
        return node.serve(host, port, .{ .context = &lifetime, .poll = Lifetime.poll, .ready = Lifetime.ready, .fail = Lifetime.fail, .cancel = Lifetime.cancel, .remaining_ms = Lifetime.remaining });
    } else {
        var server = httpx.Server.initWithConfig(alloc, io, node.httpServerConfig(host, port));
        defer server.deinit();
        try node.registerHttpRoutes(&server);

        var termination_signals = runtime_lifecycle.ProcessSignalScope.install();
        defer termination_signals.deinit();
        var supervisor = runtime_lifecycle.RuntimeSupervisor.init(30_000);
        defer supervisor.markStopped();

        var listener_task = httpx.ListenerTask.init(&server);
        try listener_task.start();
        defer {
            listener_task.shutdown(supervisor.deadline().remainingMilliseconds());
            listener_task.join() catch |err| {
                std.log.err("inference listener failed during shutdown err={s}", .{@errorName(err)});
            };
        }

        if (server.boundAddress()) |address|
            std.debug.print("listening on http://{f}\n", .{address})
        else
            return error.MissingInferenceListener;
        try supervisor.publishReady();
        while (!supervisor.shouldStop(termination_signals.cancellationRequested())) {
            if (listener_task.runtimeFailure()) |err|
                return supervisor.fail("inference", "public-http", err);
            io.sleep(std.Io.Duration.fromMilliseconds(10), .awake) catch |err| switch (err) {
                error.Canceled => supervisor.requestShutdown(),
            };
        }
    }
}

pub fn spawnServerProcess(
    alloc: std.mem.Allocator,
    io: std.Io,
    _: []const u8,
    base_uri: []const u8,
    config: EmbeddedServerConfig,
) !SpawnedServer {
    const parsed = try parseHostPort(base_uri);

    var node_cfg = inference.server.NodeConfig{
        .models_dir = config.models_dir orelse defaultModelsDir(alloc),
        .ml_dir = config.ml_dir orelse defaultMlDir(alloc),
        .generation_budget_overrides = config.generation_budget_overrides,
        .process_memory_limit_bytes = config.process_memory_limit_bytes,
        .process_memory_limit_provenance = config.process_memory_limit_provenance,
        .preload = config.preload,
        .allow_insecure_public_bind = config.allow_insecure_public_bind,
        .allow_unknown_models = config.allow_unknown_models,
    };
    try config.resources.validate();
    node_cfg.max_work_units = config.resources.inference.admission.workCapacity();
    node_cfg.request_limits = config.resources.inference.request_limits;
    const configured_limits = config.resources.inference.memory.limits(inference.runtime.tier.memory.Limits);
    inline for (comptime std.meta.fieldNames(inference.runtime.tier.memory.Limits)) |field| {
        if (@field(node_cfg.generation_budget_overrides, field) == 0)
            @field(node_cfg.generation_budget_overrides, field) = @field(configured_limits, field);
    }
    if (config.content_security) |sec| node_cfg.content_security = sec;
    if (config.s3_credentials) |creds| node_cfg.s3_credentials = creds;

    const node = try alloc.create(inference.server.Node);
    errdefer alloc.destroy(node);
    node.* = try inference.server.Node.init(alloc, node_cfg);
    errdefer node.deinit();

    const host_dup = try alloc.dupe(u8, parsed.host);
    errdefer alloc.free(host_dup);

    try node.validateHttpBind(host_dup);
    try node.attachIo(io);
    try node.warmConfiguredGenerators(alloc);
    try node.startReadinessInventory(io);

    const server = try alloc.create(httpx.Server);
    errdefer alloc.destroy(server);
    server.* = httpx.Server.initWithConfig(alloc, io, node.httpServerConfig(host_dup, parsed.port));
    errdefer server.deinit();
    try node.registerHttpRoutes(server);
    const base_uri_owned = try alloc.dupe(u8, base_uri);
    errdefer alloc.free(base_uri_owned);
    var listener_task = httpx.ListenerTask.init(server);
    try listener_task.start();
    errdefer {
        listener_task.requestStop();
        listener_task.join() catch {};
    }

    return .{
        .base_uri = base_uri_owned,
        .listener_task = listener_task,
        .node = node,
        .server = server,
        .host = host_dup,
    };
}

fn listModels(alloc: std.mem.Allocator, io: std.Io, args: *std.process.Args.Iterator, format: engine.ModelListFormat) !void {
    const configured_models_dir = parseListModelsDir(args) catch {
        std.debug.print("usage: antfly inference list [--models-dir <dir>]\n", .{});
        return error.CliDiagnosticReported;
    };
    const models_dir: []const u8 = configured_models_dir orelse defaultModelsDir(alloc);

    var reg = if (engine.enabled) try ModelRegistry.init(alloc, models_dir) else ModelRegistry.init(alloc, models_dir);
    defer reg.deinit();

    if (comptime engine.enabled) return reg.list(io, format);
    return try engine.writeModelList(alloc, io, &reg, format);
}

fn parseListModelsDir(args: *std.process.Args.Iterator) !?[]const u8 {
    var models_dir: ?[]const u8 = null;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--models-dir")) {
            if (models_dir != null) return error.InvalidArguments;
            models_dir = args.next() orelse return error.InvalidArguments;
            continue;
        }
        if (std.mem.startsWith(u8, arg, "--") or models_dir != null)
            return error.InvalidArguments;
        models_dir = arg;
    }
    return models_dir;
}

fn formatBytes(buf: []u8, bytes: u64) []const u8 {
    const units = [_][]const u8{ "B", "KiB", "MiB", "GiB", "TiB" };
    var value: f64 = @floatFromInt(bytes);
    var unit: usize = 0;
    while (value >= 1024 and unit + 1 < units.len) : (unit += 1) value /= 1024;
    return std.fmt.bufPrint(buf, "{d:.1} {s}", .{ value, units[unit] }) catch "?";
}

const MaintenanceArgs = struct {
    models_dir: ?[]const u8 = null,
    dry_run: bool = false,
    refs: std.ArrayListUnmanaged([]const u8) = .empty,
};

fn parseMaintenanceArgs(alloc: std.mem.Allocator, args: *std.process.Args.Iterator, allow_refs: bool) !MaintenanceArgs {
    var parsed: MaintenanceArgs = .{};
    errdefer parsed.refs.deinit(alloc);
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--models-dir")) {
            parsed.models_dir = args.next() orelse return error.InvalidArguments;
        } else if (std.mem.eql(u8, arg, "--dry-run")) {
            parsed.dry_run = true;
        } else if (isHelpArg(arg) or std.mem.startsWith(u8, arg, "-") or !allow_refs) {
            return error.InvalidArguments;
        } else try parsed.refs.append(alloc, arg);
    }
    return parsed;
}

/// `antfly inference rm`: remove installations created by `pull`. Each
/// reference names exactly one installation; the auto and explicit-variant
/// installations of a repository are removed separately.
fn removeModels(alloc: std.mem.Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const usage = "usage: antfly inference rm [--models-dir <dir>] <owner/name[:variant][@revision]>...\n";
    var parsed = parseMaintenanceArgs(alloc, args, true) catch {
        std.debug.print("{s}", .{usage});
        return error.CliDiagnosticReported;
    };
    defer parsed.refs.deinit(alloc);
    if (parsed.refs.items.len == 0 or parsed.dry_run) {
        std.debug.print("{s}", .{usage});
        return error.CliDiagnosticReported;
    }
    const models_dir = parsed.models_dir orelse defaultModelsDir(alloc);
    var failed = false;
    for (parsed.refs.items) |ref_str| {
        const ref = inference.registry.ModelRef.parse(ref_str) catch {
            std.debug.print("rm: {s}: expected owner/name[:variant][@revision]\n", .{ref_str});
            failed = true;
            continue;
        };
        // The container installation, or the pre-container location if the
        // model has not been pulled since upgrading.
        const install_dir = (try inference.registry.installedModelDirAlloc(alloc, io, models_dir, ref)) orelse {
            std.debug.print("rm: {s}: not installed in {s}\n", .{ ref_str, models_dir });
            failed = true;
            continue;
        };
        defer alloc.free(install_dir);
        var removed = inference.registry.model_store.remove(alloc, io, models_dir, install_dir, ref) catch |err| switch (err) {
            error.ModelNotInstalled => {
                std.debug.print("rm: {s}: not installed in {s}\n", .{ ref_str, models_dir });
                failed = true;
                continue;
            },
            else => return err,
        };
        defer removed.deinit(alloc);
        var buf: [32]u8 = undefined;
        std.debug.print("removed {s} ({s})\n", .{ ref_str, formatBytes(&buf, removed.bytes) });
    }
    if (failed) return error.CliDiagnosticReported;
}

/// `antfly inference prune`: garbage-collect the models directory.
fn pruneModels(alloc: std.mem.Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    var parsed = parseMaintenanceArgs(alloc, args, false) catch {
        std.debug.print("usage: antfly inference prune [--models-dir <dir>] [--dry-run]\n", .{});
        return error.CliDiagnosticReported;
    };
    defer parsed.refs.deinit(alloc);
    const models_dir = parsed.models_dir orelse defaultModelsDir(alloc);
    const report = try inference.registry.model_store.prune(alloc, io, models_dir, parsed.dry_run);
    var a: [32]u8 = undefined;
    var b: [32]u8 = undefined;
    var c: [32]u8 = undefined;
    var d: [32]u8 = undefined;
    const verb = if (parsed.dry_run) "would remove" else "removed";
    std.debug.print("{s} {d} unreferenced shared blob(s) ({s})\n", .{ verb, report.blobs.blobs_removed, formatBytes(&a, report.blobs.bytes_removed) });
    std.debug.print("{s} {d} abandoned partial pull(s) ({s})\n", .{ verb, report.staging_removed, formatBytes(&b, report.staging_bytes) });
    std.debug.print("{s} {d} removal leftover(s) ({s})\n", .{ verb, report.tombstones_removed, formatBytes(&c, report.tombstone_bytes) });
    if (report.staging_in_use > 0) std.debug.print("skipped {d} partial pull(s) still in progress\n", .{report.staging_in_use});
    std.debug.print("{s} up to {s} in {s}\n", .{ if (parsed.dry_run) "reclaimable:" else "reclaimed", formatBytes(&d, report.reclaimableBytes()), models_dir });
}

fn pullModel(alloc: std.mem.Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    var argv = std.ArrayListUnmanaged([]const u8).empty;
    defer argv.deinit(alloc);
    while (args.next()) |arg| try argv.append(alloc, arg);
    if (argv.items.len == 0) {
        printPullUsage();
        return;
    }

    var refs = std.ArrayListUnmanaged([]const u8).empty;
    defer refs.deinit(alloc);
    var passthrough = std.ArrayListUnmanaged([]const u8).empty;
    defer passthrough.deinit(alloc);
    var variants_csv: ?[]const u8 = null;
    var token: ?[]const u8 = null;
    var models_dir: []const u8 = defaultModelsDir(alloc);
    var tasks_csv: ?[]const u8 = null;
    var capabilities_csv: ?[]const u8 = null;
    var projector_selection: inference.registry.download.ProjectorSelection = .auto;
    var max_artifact_bytes = inference.registry.download.default_max_artifact_bytes;
    var max_model_bytes = inference.registry.download.default_max_model_bytes;
    var predictor_pull = false;
    var first_ai_only_flag: ?[]const u8 = null;
    var first_predictor_only_flag: ?[]const u8 = null;

    var i: usize = 0;
    while (i < argv.items.len) : (i += 1) {
        const arg = argv.items[i];
        if (isHelpArg(arg)) {
            printPullUsage();
            return;
        }
        if (!std.mem.startsWith(u8, arg, "-")) {
            try refs.append(alloc, arg);
            continue;
        }
        if (std.mem.eql(u8, arg, "--optimize")) {
            if (first_predictor_only_flag == null) first_predictor_only_flag = arg;
            try passthrough.append(alloc, arg);
            continue;
        }
        if (!pullFlagTakesValue(arg)) {
            std.debug.print("unknown inference pull flag: {s}\n", .{arg});
            printPullUsage();
            return error.InvalidArguments;
        }
        i += 1;
        if (i >= argv.items.len) {
            std.debug.print("{s} requires a value\n", .{arg});
            printPullUsage();
            return error.InvalidArguments;
        }
        const value = argv.items[i];
        switch (pullFlagDomain(arg)) {
            .shared => {},
            .ai => if (first_ai_only_flag == null) {
                first_ai_only_flag = arg;
            },
            .predictor => if (first_predictor_only_flag == null) {
                first_predictor_only_flag = arg;
            },
        }
        if (std.mem.eql(u8, arg, "--variants")) {
            variants_csv = value;
        } else if (std.mem.eql(u8, arg, "--token")) {
            token = value;
            try passthrough.appendSlice(alloc, &.{ arg, value });
        } else if (std.mem.eql(u8, arg, "--models-dir")) {
            models_dir = value;
        } else if (std.mem.eql(u8, arg, "--tasks")) {
            tasks_csv = value;
        } else if (std.mem.eql(u8, arg, "--capabilities")) {
            capabilities_csv = value;
        } else if (std.mem.eql(u8, arg, "--projector")) {
            projector_selection = inference.registry.download.parseProjectorSelection(value) orelse return error.InvalidArguments;
        } else if (std.mem.eql(u8, arg, "--max-artifact-bytes")) {
            max_artifact_bytes = try parsePositiveDownloadBytes(value);
        } else if (std.mem.eql(u8, arg, "--max-model-bytes")) {
            max_model_bytes = try parsePositiveDownloadBytes(value);
        } else {
            if (std.mem.eql(u8, arg, "--type") and (std.mem.eql(u8, value, "predictor") or std.mem.eql(u8, value, "predictors"))) predictor_pull = true;
            try passthrough.appendSlice(alloc, &.{ arg, value });
        }
    }

    if (refs.items.len == 0) {
        std.debug.print("inference pull requires at least one model reference\n", .{});
        printPullUsage();
        return error.InvalidArguments;
    }

    const predictor_mode = inference.tabular.cli.isHttpUrl(refs.items[0]) or predictor_pull;
    validatePullFlagDomains(predictor_mode, first_ai_only_flag, first_predictor_only_flag) catch |err| {
        printPullUsage();
        return err;
    };

    if (predictor_mode) {
        if (refs.items.len != 1) return error.InvalidArguments;
        var normalized = std.ArrayListUnmanaged([]const u8).empty;
        defer normalized.deinit(alloc);
        try normalized.append(alloc, refs.items[0]);
        try normalized.appendSlice(alloc, passthrough.items);
        return try (if (engine.enabled) engine.pullPredictor(alloc, io, normalized.items, defaultMlDir(alloc)) else inference.tabular.cli.pullMain(alloc, io, normalized.items, defaultMlDir(alloc)));
    }

    // Also check HF_TOKEN env var
    if (token == null) {
        token = platform.env.getenv("HF_TOKEN");
    }

    var reg = if (engine.enabled) try ModelRegistry.init(alloc, models_dir) else ModelRegistry.init(alloc, models_dir);
    defer reg.deinit();
    const hub_config = inference.registry.download.HubConfig{
        .token = token,
        .max_artifact_bytes = max_artifact_bytes,
        .max_model_bytes = max_model_bytes,
    };
    for (refs.items) |ref| {
        if (variants_csv) |raw_variants| {
            var variants = std.mem.splitScalar(u8, raw_variants, ',');
            var pulled_any = false;
            while (variants.next()) |raw_variant| {
                const variant = std.mem.trim(u8, raw_variant, " \t\r\n");
                if (variant.len == 0) continue;
                pulled_any = true;
                const qualified_ref = try std.fmt.allocPrint(alloc, "{s}:{s}", .{ ref, variant });
                defer alloc.free(qualified_ref);
                try pullOneModel(&reg, io, qualified_ref, hub_config, tasks_csv, capabilities_csv, projector_selection);
            }
            if (!pulled_any) return error.InvalidArguments;
        } else {
            try pullOneModel(&reg, io, ref, hub_config, tasks_csv, capabilities_csv, projector_selection);
        }
    }
}

fn pullOneModel(
    registry: *ModelRegistry,
    io: std.Io,
    ref: []const u8,
    hub_config: inference.registry.download.HubConfig,
    tasks_csv: ?[]const u8,
    capabilities_csv: ?[]const u8,
    projector_selection: inference.registry.download.ProjectorSelection,
) !void {
    std.debug.print("pulling {s}...\n", .{ref});
    try registry.pull(io, ref, hub_config, tasks_csv, capabilities_csv, projector_selection);
    std.debug.print("done.\n", .{});
}

fn pullFlagTakesValue(arg: []const u8) bool {
    const flags = [_][]const u8{
        "--variants",  "--token",               "--models-dir",      "--ml-dir", "--tasks", "--capabilities",
        "--projector", "--max-artifact-bytes",  "--max-model-bytes", "--type",   "--name",  "--file",
        "--framework", "--dead-leaf-threshold",
    };
    for (flags) |flag| if (std.mem.eql(u8, arg, flag)) return true;
    return false;
}

const PullFlagDomain = enum { shared, ai, predictor };

fn pullFlagDomain(arg: []const u8) PullFlagDomain {
    if (std.mem.eql(u8, arg, "--token")) return .shared;
    const ai_flags = [_][]const u8{
        "--variants", "--models-dir", "--tasks", "--capabilities", "--projector", "--max-artifact-bytes", "--max-model-bytes",
    };
    for (ai_flags) |flag| if (std.mem.eql(u8, arg, flag)) return .ai;
    return .predictor;
}

fn validatePullFlagDomains(
    predictor_mode: bool,
    first_ai_only_flag: ?[]const u8,
    first_predictor_only_flag: ?[]const u8,
) !void {
    if (predictor_mode) {
        if (first_ai_only_flag) |flag| {
            std.debug.print("unexpected arg '{s}': only valid for AI model pulls; use --ml-dir for predictor storage\n", .{flag});
            return error.InvalidArguments;
        }
        return;
    }
    if (first_predictor_only_flag) |flag| {
        std.debug.print("unexpected arg '{s}': only valid for predictor pulls; use --type predictor or an HTTP URL\n", .{flag});
        return error.InvalidArguments;
    }
}

fn isHelpArg(arg: []const u8) bool {
    return std.mem.eql(u8, arg, "--help") or std.mem.eql(u8, arg, "-h") or std.mem.eql(u8, arg, "help");
}

fn parsePositiveDownloadBytes(value: []const u8) !u64 {
    const parsed = try std.fmt.parseInt(u64, value, 10);
    if (parsed == 0) return error.InvalidArguments;
    return parsed;
}

fn printPullUsage() void {
    std.debug.print("usage: antfly inference pull [--variants <csv>] <model-ref>... [--token <hf-token>] [--models-dir <dir>] [--tasks <csv>] [--capabilities <csv>] [--projector <auto|none|Q8_0|filename>] [--max-artifact-bytes <n>] [--max-model-bytes <n>]\n", .{});
    std.debug.print("       antfly inference pull hf:<owner>/<repo> --type predictor [--name <predictor-name>] [--ml-dir <dir>] [--file <repo-path>] [--framework auto|onnx|xgboost|lightgbm]\n", .{});
    std.debug.print("       antfly inference pull <https-url-to-tabular-artifact> --name <predictor-name> [--ml-dir <dir>] [--token <bearer-token>]\n", .{});
    std.debug.print("variants: <model-ref>:gguf, <model-ref>:gguf:Q4_K, <model-ref>:onnx, <model-ref>:hybrid, <model-ref>:safetensors\n", .{});
    std.debug.print("CLIP/CLAP v0.2 example: antfly inference pull antflydb/clipclap:gguf:Q4_K\n", .{});
}

fn collectArgs(alloc: std.mem.Allocator, args: *std.process.Args.Iterator) ![]const []const u8 {
    var list = std.ArrayListUnmanaged([]const u8).empty;
    while (args.next()) |arg| try list.append(alloc, arg);
    return list.toOwnedSlice(alloc);
}

fn parseBudgetMbArg(args: *std.process.Args.Iterator) !usize {
    return std.fmt.parseInt(usize, args.next() orelse return error.InvalidArguments, 10);
}

fn parseHostPort(base_uri: []const u8) !struct { host: []const u8, port: u16 } {
    const scheme_pos = std.mem.indexOf(u8, base_uri, "://") orelse return error.InvalidArguments;
    const host_port = base_uri[scheme_pos + 3 ..];
    const path_pos = std.mem.indexOfScalar(u8, host_port, '/');
    const authority = if (path_pos) |pos| host_port[0..pos] else host_port;
    const colon_pos = std.mem.lastIndexOfScalar(u8, authority, ':') orelse return error.InvalidArguments;
    const host = authority[0..colon_pos];
    const port = try std.fmt.parseInt(u16, authority[colon_pos + 1 ..], 10);
    if (host.len == 0) return error.InvalidArguments;
    return .{ .host = host, .port = port };
}

fn printUsage() void {
    std.debug.print(
        \\usage: antfly inference <command> [options]
        \\       antfly --output auto|table|json|compact inference list [--models-dir <dir>]
        \\
        \\Commands:
        \\  run         Start the inference server (default)
        \\  embed       Run text/image/audio embedding
        \\  rerank      Run native text reranking
        \\  decisions   Run structured choice decisions from a JSON request
        \\  a4b-pack    Create a pre-sharded Gemma 4 A4B CUDA expert pack
        \\  quant-kernel-codegen Verify or rewrite generated quant kernel sources
        \\  metal-info  Inspect Metal build and device availability
        \\  bench-cuda  Benchmark CUDA kernel shapes
        \\  version     Print version information
        \\  classify    Run native text classification
        \\  generate    Run text generation
        \\  chat        Interactive chat with a local model (pulls known models on first use)
        \\  compile-artifact Compile traced generation artifacts
        \\  export      Export model data
        \\  quantize    Create a quantized model variant
        \\  run-artifact Run or validate compiled artifacts
        \\  transcribe  Run audio transcription
        \\  read        Run image/document reading
        \\  extract     Run entity extraction or version 2 extraction with --request
        \\  compare     Compare generation outputs
        \\  finetune    Run LoRA finetuning
        \\  cuda-info   Inspect the compiled CUDA artifact or validate a CUDA device
        \\  smoke       Run a model smoke test
        \\  list        List available models
        \\  pull        Download a HuggingFace model, or pull a hosted tabular_model.json predictor URL
        \\  rm          Remove a downloaded model installation (owner/name[:variant][@revision])
        \\  prune       Reclaim disk: unreferenced shared blobs, abandoned partial pulls, removal leftovers
        \\  convert     Convert a native ML model (XGBoost/LightGBM/ONNX) to the antfly tabular IR
        \\
        \\Run options:
        \\  --host <addr>    Listen address (default: 127.0.0.1)
        \\  --allow-insecure-public-bind Allow a non-loopback listener without built-in auth or TLS
        \\  --port <port>    Listen port (default: 8090)
        \\  --models-dir <dir> AI models directory (default: ~/.antfly/inference/models)
        \\  --ml-dir <dir>     Traditional ML directory (default: ~/.antfly/inference/ml)
        \\  --max-loaded-models <n> Maximum resident models; 0 disables the count limit (default: 10)
        \\  --config <path>     Load resources and inference model settings (CLI flags override config)
        \\  --max-concurrent-requests <n> Override resources.inference.admission.max_concurrent_requests; 0 disables it
        \\  --max-work-units <n> Override weighted inference work/media capacity independently
        \\  --http-max-connections <n> Concurrent HTTP connections (default: 64)
        \\  --http-max-request-tasks <n> Concurrent HTTP handlers (default: 64)
        \\  --process-memory-budget-mb <n> Whole-process host-memory envelope; 0 selects cgroup/host detection
        \\  --host-budget-mb <n>      Native generation host budget override
        \\  --backend-budget-mb <n>   Native generation backend budget override
        \\  --combined-budget-mb <n>  Native generation combined budget override
        \\  --kv-budget-mb <n>        Native generation KV cache budget override
        \\  --scratch-budget-mb <n>   Native generation scratch budget override
        \\  --kernel-jit-mode <off|shadow|on|required> JIT startup-preloaded Metal/CUDA models
        \\  --kernel-jit-cache-dir <dir> Persistent JIT artifact cache directory
        \\  --kernel-jit-max-cache-mb <n> Persistent JIT cache limit; 0 disables persistence
        \\  --kernel-jit-preload-budget-ms <n> Per-session best-effort startup JIT budget
        \\  --preload-model <kind:name|kind:backend:name>  Preload and warm a configured model before serving
        \\  --allow-unknown-models  Accepted for compatibility; unknown architectures are attempted by default
        \\
        \\Pull options:
        \\  --token <token>  HuggingFace API token (or set HF_TOKEN env var)
        \\  --name <name>    Local predictor name when pulling a tabular model URL
        \\  --tasks <list>   Comma-separated task hints for the pulled model
        \\  --capabilities <list> Comma-separated capability hints for the pulled model
        \\  --projector <value> Projector sidecar selection for GGUF pulls: auto, none, quant suffix, or filename
        \\  --max-artifact-bytes <n> Maximum bytes accepted for one model artifact (default: 68719476736)
        \\  --max-model-bytes <n> Maximum aggregate bytes accepted for one pull (default: 137438953472)
        \\  --models-dir <dir> AI models directory (default: ~/.antfly/inference/models)
        \\  --ml-dir <dir>     Traditional ML directory for URL pulls (default: ~/.antfly/inference/ml)
        \\
    , .{});
}

test "inference runtime module compiles" {
    _ = run;
    _ = runFromIterator;
    _ = spawnServerProcess;
}

test "inference run config resolves canonical model settings" {
    const alloc = std.testing.allocator;
    for ([_][]const u8{
        \\{"inference":{"models_dir":"/models","ml_dir":"/ml","preload":[{"kind":"embedder","name":"owner/model:gguf:Q4_K","backend":"native","format":"gguf","quantization":"Q4_K"}],"max_loaded_models":0}}
        ,
        \\{"inference":{"models_dir":"/models","ml_dir":"/ml","max_loaded_models":0,"preload":[{"kind":"embedder","name":"owner/model:gguf:Q4_K","backend":"native","format":"gguf","quantization":"Q4_K"}]}}
        ,
    }) |raw| {
        var config = try parseRunConfig(alloc, raw);
        defer config.deinit();
        const settings = try resolveRunModelSettings(alloc, &config, .{});
        defer alloc.free(settings.preload);
        try std.testing.expectEqualStrings("/models", settings.models_dir.?);
        try std.testing.expectEqualStrings("/ml", settings.ml_dir.?);
        try std.testing.expectEqual(@as(usize, 0), settings.max_loaded_models);
        try std.testing.expectEqual(@as(usize, 1), settings.preload.len);
        try std.testing.expectEqual(.embedder, settings.preload[0].kind);
        try std.testing.expectEqualStrings("owner/model:gguf:Q4_K", settings.preload[0].name);
        try std.testing.expectEqual(.native, settings.preload[0].backend.?);
        try std.testing.expectEqualStrings("gguf", settings.preload[0].format.?);
        try std.testing.expectEqualStrings("Q4_K", settings.preload[0].quantization.?);
    }
}

test "inference run config preserves CUDA precision across CLI model selection" {
    const alloc = std.testing.allocator;
    var config = try parseRunConfig(alloc,
        \\{"inference":{"preload":[{"kind":"extractor","name":"fastino/GLiNER2.5-Decide-1B","backend":"cuda","cuda_precision":"fp32"}]}}
    );
    defer config.deinit();
    const settings = try resolveRunModelSettings(alloc, &config, .{
        .preload = &.{try parsePreloadModelFlag("extractor:cuda:fastino/GLiNER2.5-Decide-1B")},
    });
    defer alloc.free(settings.preload);
    try std.testing.expectEqual(@as(usize, 1), settings.preload.len);
    try std.testing.expectEqual(.fp32, settings.preload[0].cuda_precision.?);
}

test "inference run config CLI overrides canonical settings" {
    const alloc = std.testing.allocator;
    var config = try parseRunConfig(alloc,
        \\{"inference":{"models_dir":"/nested","max_loaded_models":3,"preload":[],"ml_dir":"/flat-ml"},"resources":{"inference":{"admission":{"max_concurrent_requests":7}}}}
    );
    defer config.deinit();
    const nested = try resolveRunModelSettings(alloc, &config, .{});
    defer alloc.free(nested.preload);
    try std.testing.expectEqualStrings("/nested", nested.models_dir.?);
    try std.testing.expectEqualStrings("/flat-ml", nested.ml_dir.?);
    try std.testing.expectEqual(@as(usize, 3), nested.max_loaded_models);
    try std.testing.expectEqual(@as(usize, 0), nested.preload.len);
    try std.testing.expectEqual(@as(u32, 7), resolveRunMaxConcurrentRequests(null, &config));
    const cli = try resolveRunModelSettings(alloc, &config, .{
        .models_dir = "/cli",
        .ml_dir = "/cli-ml",
        .max_loaded_models = 0,
        .preload = &.{try parsePreloadModelFlag("embedder:native:cli/model:i8")},
    });
    defer alloc.free(cli.preload);
    try std.testing.expectEqualStrings("/cli", cli.models_dir.?);
    try std.testing.expectEqualStrings("/cli-ml", cli.ml_dir.?);
    try std.testing.expectEqual(@as(usize, 0), cli.max_loaded_models);
    try std.testing.expectEqual(@as(usize, 1), cli.preload.len);
    try std.testing.expectEqualStrings("cli/model:i8", cli.preload[0].name);
}

test "inference run config selects explicit artifacts and rejects conflicting references" {
    const alloc = std.testing.allocator;
    var config = try parseRunConfig(alloc,
        \\{"inference":{"preload":[{"kind":"generator","name":"hf:owner/model","format":"gguf","quantization":"Q4_K"}]}}
    );
    defer config.deinit();
    const settings = try resolveRunModelSettings(alloc, &config, .{});
    defer alloc.free(settings.preload);
    try std.testing.expectEqualStrings("owner/model:gguf:Q4_K", settings.preload[0].name);
    for ([_][]const u8{
        \\{"inference":{"preload":[{"kind":"generator","name":"owner/model:gguf:Q8_0","format":"gguf","quantization":"Q4_K"}]}}
        ,
        \\{"inference":{"preload":[{"kind":"generator","name":"owner/model","quantization":"Q4_K"}]}}
        ,
        \\{"inference":{"preload":[{"kind":"generator","name":"owner/model:i8","format":"gguf"}]}}
        ,
    }) |raw| {
        try std.testing.expectError(error.InvalidConfig, parseRunConfig(alloc, raw));
    }
}

test "inference run config retains policies only for matching CLI preload identities" {
    const alloc = std.testing.allocator;
    var config = try parseRunConfig(alloc,
        \\{"inference":{"preload":[{"kind":"generator","name":"hf:owner/model","backend":"cuda","format":"gguf","quantization":"Q4_K","residency_mode":"streamed","memory_budget_mb":4096},{"kind":"embedder","name":"config/only"}]}}
    );
    defer config.deinit();
    const settings = try resolveRunModelSettings(alloc, &config, .{ .preload = &.{
        try parsePreloadModelFlag("generator:cuda:owner/model:gguf:Q4_K"),
        try parsePreloadModelFlag("generator:cuda:owner/model:gguf:Q8_0"),
        try parsePreloadModelFlag("generator:native:owner/model:gguf:Q4_K"),
        try parsePreloadModelFlag("embedder:cuda:owner/model:gguf:Q4_K"),
    } });
    defer alloc.free(settings.preload);
    try std.testing.expectEqual(@as(usize, 4), settings.preload.len);
    try std.testing.expect(settings.preload[0].residency_mode != null);
    try std.testing.expect(settings.preload[0].memory_budget_mb != null);
    try std.testing.expectEqual(.streamed, settings.preload[0].residency_mode.?);
    try std.testing.expectEqual(@as(u32, 4096), settings.preload[0].memory_budget_mb.?);
    const request = settings.preload[0].a4bRequest().?;
    try std.testing.expectEqual(.streamed, request.residency_mode);
    try std.testing.expectEqual(@as(u32, 4096), request.memory_budget_mb);
    for (settings.preload[1..]) |model| {
        try std.testing.expectEqual(null, model.residency_mode);
        try std.testing.expectEqual(null, model.memory_budget_mb);
    }
}

test "inference run config rejects ambiguous CLI policy matches" {
    const alloc = std.testing.allocator;
    var config = try parseRunConfig(alloc,
        \\{"inference":{"preload":[{"kind":"generator","name":"owner/model","backend":"cuda","memory_budget_mb":4096},{"kind":"generator","name":"owner/model","backend":"cuda","memory_budget_mb":8192}]}}
    );
    defer config.deinit();
    try std.testing.expectError(error.AmbiguousPreloadModelConfig, resolveRunModelSettings(alloc, &config, .{
        .preload = &.{try parsePreloadModelFlag("generator:cuda:owner/model")},
    }));
}

test "inference run config defaults and invalid model policies" {
    const alloc = std.testing.allocator;
    const defaults = try resolveRunModelSettings(alloc, null, .{});
    defer alloc.free(defaults.preload);
    try std.testing.expectEqual(null, defaults.models_dir);
    try std.testing.expectEqual(null, defaults.ml_dir);
    try std.testing.expectEqual(@as(usize, 10), defaults.max_loaded_models);
    try std.testing.expectEqual(@as(usize, 0), defaults.preload.len);
    var empty_config = try parseRunConfig(alloc, "{\"inference\":{}}");
    defer empty_config.deinit();
    const empty_settings = try resolveRunModelSettings(alloc, &empty_config, .{});
    defer alloc.free(empty_settings.preload);
    try std.testing.expectEqual(@as(usize, 10), empty_settings.max_loaded_models);
    try std.testing.expectError(error.InvalidConfig, parseRunConfig(alloc,
        \\{"inference":{"preload":[{"kind":"embedder"}]}}
    ));
    for ([_][]const u8{
        \\{"inference":{"max_loaded_models":-1}}
        ,
        \\{"inference":{"models_dir":""}}
        ,
        \\{"inference":{"preload":[{"kind":"bogus","name":"owner/model"}]}}
        ,
        \\{"inference":{"preload":[{"kind":"embedder","name":"owner/model","backend":"bogus"}]}}
        ,
    }) |raw| {
        var config = parseRunConfig(alloc, raw) catch continue;
        defer config.deinit();
        if (resolveRunModelSettings(alloc, &config, .{})) |settings| {
            alloc.free(settings.preload);
            return error.ExpectedInvalidModelConfig;
        } else |_| {}
    }
}

test "inference run config shares canonical execution settings" {
    var config = try parseRunConfig(std.testing.allocator,
        \\{"inference":{"keep_alive":"90s","generation_batching":{"mode":"on","max_step_query_tokens":123}}}
    );
    defer config.deinit();
    try std.testing.expectEqual(@as(u64, 90000), try resolveRunKeepAliveMs(&config));
    const batching = inference.server.GenerationBatchingConfig.fromSettings(config.inference.generation_batching);
    try std.testing.expectEqual(.on, batching.mode);
    try std.testing.expectEqual(@as(usize, 123), batching.max_step_query_tokens);
    try std.testing.expectError(error.InvalidConfig, parseRunConfig(std.testing.allocator,
        \\{"inference":{"keep_alive_ms":5000}}
    ));
    var zero = try parseRunConfig(std.testing.allocator, "{\"inference\":{\"keep_alive\":\"0\"}}");
    defer zero.deinit();
    try std.testing.expectEqual(@as(u64, 0), try resolveRunKeepAliveMs(&zero));
}

test "inference run config reads canonical prompt_cache and stays enabled by default" {
    const alloc = std.testing.allocator;
    try std.testing.expect(resolveRunPromptCache(null).enabled);
    var absent_config = try parseRunConfig(alloc, "{}");
    defer absent_config.deinit();
    try std.testing.expect(!absent_config.inference.prompt_cache_configured);
    try std.testing.expect(resolveRunPromptCache(&absent_config).enabled);

    for ([_][]const u8{
        \\{"inference":{"prompt_cache":{"enabled":false,"mode":"radix","max_bytes_mb":128,"min_tokens":16,"ttl_ms":9000}}}
        ,
        \\{"inference":{"prompt_cache":{"enabled":false,"mode":"radix","max_bytes_mb":128,"min_tokens":16,"ttl_ms":9000}}}
        ,
    }) |raw| {
        var config = try parseRunConfig(alloc, raw);
        defer config.deinit();
        try std.testing.expect(config.inference.prompt_cache_configured);
        const resolved = resolveRunPromptCache(&config);
        try std.testing.expect(!resolved.enabled);
        try std.testing.expectEqual(@as(usize, 128), resolved.max_bytes_mb);
        try std.testing.expectEqual(@as(usize, 16), resolved.min_tokens);
        try std.testing.expectEqual(@as(u64, 9_000), resolved.ttl_ms);
    }

    var nested_wins = try parseRunConfig(alloc,
        \\{"inference":{"prompt_cache":{"enabled":true}}}
    );
    defer nested_wins.deinit();
    try std.testing.expect(resolveRunPromptCache(&nested_wins).enabled);
}

test "inference run config reads canonical kernel_jit" {
    const alloc = std.testing.allocator;
    for ([_][]const u8{
        \\{"inference":{"kernel_jit":{"mode":"on","cache_dir":"/tmp/flat-jit","max_cache_bytes_mb":64,"preload_budget_ms":5000}}}
        ,
        \\{"inference":{"kernel_jit":{"mode":"on","cache_dir":"/tmp/flat-jit","max_cache_bytes_mb":64,"preload_budget_ms":5000}}}
        ,
    }) |raw| {
        var config = try parseRunConfig(alloc, raw);
        defer config.deinit();
        try std.testing.expectEqual(common_config.Config.InferenceConfig.KernelJitConfig.Mode.on, config.inference.kernel_jit.mode);
        try std.testing.expectEqualStrings("/tmp/flat-jit", config.inference.kernel_jit.cache_dir.?);
        try std.testing.expectEqual(@as(usize, 64), config.inference.kernel_jit.max_cache_bytes_mb);
        try std.testing.expectEqual(@as(u64, 5_000), config.inference.kernel_jit.preload_budget_ms);
        const resolved = try resolveKernelJitConfig(null, null, null, null, null, config.inference.kernel_jit);
        try std.testing.expectEqual(inference.graph.kernel_jit.Mode.on, resolved.mode);
    }

    var nested_wins = try parseRunConfig(alloc,
        \\{"inference":{"kernel_jit":{"mode":"required"}}}
    );
    defer nested_wins.deinit();
    try std.testing.expectEqual(common_config.Config.InferenceConfig.KernelJitConfig.Mode.required, nested_wins.inference.kernel_jit.mode);
}

test "inference run config CLI kernel_jit flags override config regardless of argument order" {
    const alloc = std.testing.allocator;
    var config = try parseRunConfig(alloc,
        \\{"inference":{"keep_alive":"5s","kernel_jit":{"mode":"on"}}}
    );
    defer config.deinit();

    // CLI kernel-jit flags win over the config file's kernel_jit tier.
    const cli_over_config = try resolveKernelJitConfig(null, .off, null, null, null, config.inference.kernel_jit);
    try std.testing.expectEqual(inference.graph.kernel_jit.Mode.off, cli_over_config.mode);

    // There is no CLI flag for keep_alive on `antfly inference
    // run` today; the config value is used as-is regardless of where
    // `--config` appears among other flags.
    try std.testing.expectEqual(@as(u64, 5_000), try resolveRunKeepAliveMs(&config));

    // `--kernel-jit-mode` before `--config` and after `--config` both parse
    // (argument order independence); a real invocation would then have the
    // CLI value win over the loaded config's kernel_jit tier, as above.
    for ([_][]const u8{
        "before",
        "after",
    }) |order| {
        var argv = if (std.mem.eql(u8, order, "before"))
            [_][*:0]const u8{ "--kernel-jit-mode", "required", "--config", "/nonexistent-config.json" }
        else
            [_][*:0]const u8{ "--config", "/nonexistent-config.json", "--kernel-jit-mode", "required" };
        var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
        // Reaching the (expected) file-read failure, rather than
        // error.InvalidArguments, proves both flags were accepted.
        try std.testing.expectError(error.FileNotFound, runServer(std.heap.page_allocator, std.testing.io, &iter));
    }
}

test "inference runtime preload parser preserves registry variants and explicit backends" {
    const variant = try parsePreloadModelFlag("embedder:BAAI/bge-small-en-v1.5:i8");
    try std.testing.expectEqual(.embedder, variant.kind);
    try std.testing.expectEqualStrings("BAAI/bge-small-en-v1.5:i8", variant.name);
    try std.testing.expectEqual(null, variant.backend);

    const multi_component_variant = try parsePreloadModelFlag("generator:owner/model:gguf:Q4_K_M");
    try std.testing.expectEqualStrings("owner/model:gguf:Q4_K_M", multi_component_variant.name);
    try std.testing.expectEqual(null, multi_component_variant.backend);

    const explicit_backend = try parsePreloadModelFlag("generator:metal:owner/model:Q4_K_M");
    try std.testing.expectEqual(.generator, explicit_backend.kind);
    try std.testing.expectEqualStrings("owner/model:Q4_K_M", explicit_backend.name);
    try std.testing.expectEqual(.metal, explicit_backend.backend.?);

    for ([_][]const u8{ "native", "onnx", "metal", "cuda", "xla", "pjrt", "wasm", "webgpu" }) |backend| {
        var buffer: [96]u8 = undefined;
        const value = try std.fmt.bufPrint(&buffer, "embedder:{s}:owner/model:i8", .{backend});
        const spec = try preload_model_spec.parse(value);
        try std.testing.expectEqualStrings(backend, spec.backend.?);
        try std.testing.expectEqualStrings("owner/model:i8", spec.name);
    }

    try std.testing.expectError(error.InvalidArguments, preload_model_spec.parse("embedder:"));
    try std.testing.expectError(error.InvalidArguments, preload_model_spec.parse("embedder:metal:"));
    try std.testing.expectError(error.InvalidArguments, parsePreloadModelFlag("embedder:onnx:owner/model"));
}

test "inference runtime preserves effective process envelope provenance" {
    const Case = struct {
        source: process_memory_budget.EffectiveSource,
        expected: inference.runtime.tier.memory.ProcessMemoryLimitProvenance,
    };
    inline for ([_]Case{
        .{ .source = .explicit, .expected = .explicit },
        .{ .source = .cgroup_v2, .expected = .cgroup_v2 },
        .{ .source = .cgroup_v1, .expected = .cgroup_v1 },
        .{ .source = .host, .expected = .host },
        .{ .source = .unavailable, .expected = .unavailable },
    }) |case| {
        try std.testing.expectEqual(
            case.expected,
            inferenceProcessMemoryLimitProvenance(case.source),
        );
    }
}

test "inference run treats help after a flag as its value" {
    var argv = [_][*:0]const u8{ "--models-dir", "help" };
    var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    try std.testing.expect(!runHelpRequested(&args));
}

test "inference run detects trailing help without consuming arguments" {
    var argv = [_][*:0]const u8{ "--host", "127.0.0.1", "--help" };
    var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    try std.testing.expect(runHelpRequested(&args));
    try std.testing.expectEqualStrings("--host", args.next().?);

    var no_help_argv = [_][*:0]const u8{ "--host", "127.0.0.1" };
    var no_help_args = std.process.Args.Iterator.init(.{ .vector = no_help_argv[0..] });
    try std.testing.expect(!runHelpRequested(&no_help_args));
}

test "inference list accepts models directory before or after flags" {
    var flag_argv = [_][*:0]const u8{ "--models-dir", "/tmp/models" };
    var flag_args = std.process.Args.Iterator.init(.{ .vector = flag_argv[0..] });
    try std.testing.expectEqualStrings("/tmp/models", (try parseListModelsDir(&flag_args)).?);

    var positional_argv = [_][*:0]const u8{"/tmp/positional-models"};
    var positional_args = std.process.Args.Iterator.init(.{ .vector = positional_argv[0..] });
    try std.testing.expectEqualStrings("/tmp/positional-models", (try parseListModelsDir(&positional_args)).?);

    var invalid_argv = [_][*:0]const u8{ "--unknown", "/tmp/models" };
    var invalid_args = std.process.Args.Iterator.init(.{ .vector = invalid_argv[0..] });
    try std.testing.expectError(error.InvalidArguments, parseListModelsDir(&invalid_args));
}

test "inference pull recognizes help before model resolution" {
    try std.testing.expect(isHelpArg("--help"));
    try std.testing.expect(isHelpArg("-h"));
    try std.testing.expect(isHelpArg("help"));
    try std.testing.expect(!isHelpArg("antflydb/clipclap"));
}

test "inference run recognizes help before server startup" {
    try std.testing.expect(isHelpArg("--help"));
    try std.testing.expect(isHelpArg("-h"));
    try std.testing.expect(isHelpArg("help"));
}

test "inference pull classifies order independent value flags" {
    try std.testing.expect(pullFlagTakesValue("--variants"));
    try std.testing.expect(pullFlagTakesValue("--models-dir"));
    try std.testing.expect(pullFlagTakesValue("--max-model-bytes"));
    try std.testing.expect(pullFlagTakesValue("--framework"));
    try std.testing.expect(!pullFlagTakesValue("--optimize"));
    try std.testing.expect(!pullFlagTakesValue("--unknown"));
    try std.testing.expectEqual(PullFlagDomain.ai, pullFlagDomain("--models-dir"));
    try std.testing.expectEqual(PullFlagDomain.predictor, pullFlagDomain("--ml-dir"));
    try std.testing.expectEqual(PullFlagDomain.shared, pullFlagDomain("--token"));
}

test "inference pull rejects flags from the other model domain" {
    try std.testing.expectError(error.InvalidArguments, validatePullFlagDomains(true, "--models-dir", null));
    try std.testing.expectError(error.InvalidArguments, validatePullFlagDomains(false, null, "--ml-dir"));
    try validatePullFlagDomains(true, null, "--ml-dir");
    try validatePullFlagDomains(false, "--models-dir", null);
}

test "parseBackendType accepts warm generator backends" {
    try std.testing.expectEqual(inference.backends.BackendType.metal, parseBackendType("metal").?);
    try std.testing.expectEqual(inference.backends.BackendType.wasm, parseBackendType("webgpu").?);
    try std.testing.expectEqual(inference.backends.BackendType.pjrt, parseBackendType("xla").?);
    try std.testing.expect(try parseOptionalBackendType("auto") == null);
}

test "kernel JIT mode precedence is CLI then environment then config then default" {
    const from_env = try resolveKernelJitConfig("on", null, null, null, null, .{});
    try std.testing.expectEqual(inference.graph.kernel_jit.Mode.on, from_env.mode);

    const from_cli = try resolveKernelJitConfig("shadow", .required, "/tmp/jit", 256, 120_000, .{});
    try std.testing.expectEqual(inference.graph.kernel_jit.Mode.required, from_cli.mode);
    try std.testing.expectEqualStrings("/tmp/jit", from_cli.cache_dir.?);
    try std.testing.expectEqual(@as(usize, 256), from_cli.max_cache_bytes_mb);
    try std.testing.expectEqual(@as(u64, 120_000), from_cli.preload_budget_ms);

    const from_cli_over_invalid_env = try resolveKernelJitConfig("invalid", .required, null, null, null, .{});
    try std.testing.expectEqual(inference.graph.kernel_jit.Mode.required, from_cli_over_invalid_env.mode);

    const defaults = try resolveKernelJitConfig(null, null, null, null, null, .{});
    try std.testing.expectEqual(inference.graph.kernel_jit.Mode.off, defaults.mode);
    try std.testing.expectError(error.InvalidArguments, resolveKernelJitConfig("invalid", null, null, null, null, .{}));
    try std.testing.expectError(error.InvalidKernelJitCacheDir, resolveKernelJitConfig(null, null, "", null, null, .{}));

    // Config file wins over the hardcoded default but loses to env and CLI.
    const config_kernel_jit = common_config.Config.InferenceConfig.KernelJitConfig{
        .mode = .shadow,
        .cache_dir = @constCast("/tmp/config-jit"),
        .max_cache_bytes_mb = 512,
        .preload_budget_ms = 60_000,
    };
    const from_config = try resolveKernelJitConfig(null, null, null, null, null, config_kernel_jit);
    try std.testing.expectEqual(inference.graph.kernel_jit.Mode.shadow, from_config.mode);
    try std.testing.expectEqualStrings("/tmp/config-jit", from_config.cache_dir.?);
    try std.testing.expectEqual(@as(usize, 512), from_config.max_cache_bytes_mb);
    try std.testing.expectEqual(@as(u64, 60_000), from_config.preload_budget_ms);

    const env_over_config = try resolveKernelJitConfig("on", null, null, null, null, config_kernel_jit);
    try std.testing.expectEqual(inference.graph.kernel_jit.Mode.on, env_over_config.mode);
    // Env only overrides mode; the other config-sourced fields survive.
    try std.testing.expectEqualStrings("/tmp/config-jit", env_over_config.cache_dir.?);

    const cli_over_config = try resolveKernelJitConfig(null, .required, "/tmp/cli-jit", 128, 30_000, config_kernel_jit);
    try std.testing.expectEqual(inference.graph.kernel_jit.Mode.required, cli_over_config.mode);
    try std.testing.expectEqualStrings("/tmp/cli-jit", cli_over_config.cache_dir.?);
    try std.testing.expectEqual(@as(usize, 128), cli_over_config.max_cache_bytes_mb);
    try std.testing.expectEqual(@as(u64, 30_000), cli_over_config.preload_budget_ms);
}

test "inference run rejects unknown flags instead of silently disabling policy" {
    var argv = [_][*:0]const u8{ "--kernel-jti-mode", "required" };
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    try std.testing.expectError(
        error.InvalidArguments,
        runServer(std.heap.page_allocator, std.testing.io, &iter),
    );
}

test "inference run admission uses config with CLI precedence" {
    var cfg = try common_config.Config.parseFromSlice(std.testing.allocator,
        \\{"resources":{"inference":{"admission":{"max_concurrent_requests":11}}}}
    );
    defer cfg.deinit();
    try std.testing.expectEqual(@as(usize, 11), resolveRunMaxConcurrentRequests(null, &cfg));
    try std.testing.expectEqual(@as(usize, 3), resolveRunMaxConcurrentRequests(3, &cfg));
    try std.testing.expectEqual(
        @as(usize, common_config.default_inference_max_concurrent_requests),
        resolveRunMaxConcurrentRequests(null, null),
    );
}
