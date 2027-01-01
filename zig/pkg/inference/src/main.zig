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
const structlog = @import("structlog");
const inference = @import("inference");
const build_info = @import("build_info");
const build_options = @import("build_options");
const platform = @import("antfly_platform");

comptime {
    build_info.embedMacosBundleIdentity("com.antflydb.antfly.inference");
}

pub const std_options: std.Options = .{
    .logFn = structlog.logFn,
};

const print = std.debug.print;

/// Returns ~/.antfly/inference/models if $HOME is set, otherwise falls back to ./models.
fn defaultModelsDir(allocator: std.mem.Allocator) []const u8 {
    if (platform.env.getenv("ANTFLY_INFERENCE_MODELS_DIR")) |value| return value;
    const home = platform.env.getenv("HOME") orelse return "./models";
    return std.fs.path.join(allocator, &.{ home, ".antfly", "inference", "models" }) catch "./models";
}

/// Returns ~/.antfly/inference/ml if $HOME is set, otherwise falls back to ./ml.
fn defaultMlDir(allocator: std.mem.Allocator) []const u8 {
    if (platform.env.getenv("ANTFLY_INFERENCE_ML_DIR")) |value| return value;
    const home = platform.env.getenv("HOME") orelse return "./ml";
    return std.fs.path.join(allocator, &.{ home, ".antfly", "inference", "ml" }) catch "./ml";
}

const InferenceSettings = struct {
    const WarmModelConfig = struct {
        kind: []const u8,
        name: []const u8,
        pin: bool = true,
        backend: ?[]const u8 = null,
        cuda_precision: @FieldType(inference.server.WarmModel, "cuda_precision") = null,
        format: ?[]const u8 = null,
        quantization: ?[]const u8 = null,
        residency_mode: ?inference.ops.A4bResidencyMode = null,
        memory_budget_mb: ?u32 = null,
    };

    const PromptCacheConfig = struct {
        enabled: bool = false,
        mode: inference.runtime.kv.prompt_cache.Mode = .block_hash,
        max_bytes_mb: usize = 512,
        min_tokens: usize = 64,
        ttl_ms: u64 = 300_000,
    };

    // Shared DB-client settings are accepted for config portability. A serving
    // process never proxies to this URL or uses this client credential.
    api_url: ?[]const u8 = null,
    api_key: ?[]const u8 = null,
    models_dir: ?[]const u8 = null,
    ml_dir: ?[]const u8 = null,
    content_security: ?inference.scraping.ContentSecurityConfig = null,
    s3_credentials: ?inference.scraping.S3CredentialsConfig = null,
    preload: []const WarmModelConfig = &.{},
    keep_alive: ?[]const u8 = null,
    max_loaded_models: ?usize = null,
    http_max_body_mb: ?usize = null,
    generation_batching: ?platform.inference_settings.GenerationBatching = null,
    cooperative_execution: ?platform.inference_settings.CooperativeExecution = null,
    kernel_jit: ?inference.graph.kernel_jit.Config = null,
    prompt_cache: ?PromptCacheConfig = null,
};

const ReaderConfigs = std.json.ArrayHashMap(@FieldType(inference.server.NamedImageReader, "config"));

const RunConfig = struct {
    resources: platform.resource_policy.Resources = .{},
    inference: InferenceSettings = .{},
    readers: ReaderConfigs = .{},
};

const MemoryBudgetFields = std.EnumSet(std.meta.FieldEnum(inference.runtime.tier.memory.BudgetOverridesMib));

fn mergedMemoryBudgets(config: platform.resource_policy.InferenceMemory, cli: inference.runtime.tier.memory.BudgetOverridesMib, selected: MemoryBudgetFields) !inference.runtime.tier.memory.Limits {
    var result = config.limits(inference.runtime.tier.memory.Limits);
    const cli_limits = try cli.toByteLimits();
    inline for (.{ .{ "host", "host_limit_bytes" }, .{ "backend", "backend_limit_bytes" }, .{ "combined", "combined_limit_bytes" }, .{ "kv", "kv_limit_bytes" }, .{ "scratch", "scratch_limit_bytes" } }) |names| {
        if (selected.contains(@field(std.meta.FieldEnum(inference.runtime.tier.memory.BudgetOverridesMib), names[0])))
            @field(result, names[1]) = @field(cli_limits, names[1]);
    }
    return result;
}

fn loadRunConfig(allocator: std.mem.Allocator, path: []const u8) !std.json.Parsed(RunConfig) {
    const raw = try inference.util.c_file.readFileMax(allocator, path, std.math.maxInt(usize));
    defer allocator.free(raw);
    return parseRunConfig(allocator, raw) catch |err| {
        platform.inference_settings.diagnoseInvalidConfig(allocator, raw);
        return err;
    };
}

fn validateKnownObjectFields(comptime T: type, object: std.json.ObjectMap) !void {
    var iterator = object.iterator();
    while (iterator.next()) |entry| {
        var known = false;
        inline for (comptime std.meta.fieldNames(T)) |reflected_name| {
            if (std.mem.eql(u8, entry.key_ptr.*, reflected_name)) known = true;
        }
        if (!known) return error.InvalidInferenceConfig;
    }
}

fn parseRunConfig(allocator: std.mem.Allocator, raw: []const u8) !std.json.Parsed(RunConfig) {
    var raw_tree = try std.json.parseFromSlice(std.json.Value, allocator, raw, .{});
    defer raw_tree.deinit();
    const root = switch (raw_tree.value) {
        .object => |object| object,
        else => return error.InvalidInferenceConfig,
    };
    try platform.inference_settings.validateCanonicalLocations(root);
    if (root.get("resources")) |value| {
        _ = platform.resource_policy.Resources.parse(allocator, value) catch return error.InvalidInferenceConfig;
    }
    if (root.get("inference")) |value| {
        if (value != .object) return error.InvalidInferenceConfig;
        try validateKnownObjectFields(InferenceSettings, value.object);
        if (value.object.get("preload")) |preload| {
            if (preload != .array) return error.InvalidInferenceConfig;
            for (preload.array.items) |model| {
                if (model != .object) return error.InvalidInferenceConfig;
                try validateKnownObjectFields(InferenceSettings.WarmModelConfig, model.object);
            }
        }
    }
    const parsed = try std.json.parseFromSlice(RunConfig, allocator, raw, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = true,
    });
    errdefer parsed.deinit();
    if (parsed.value.inference.prompt_cache) |value| {
        try (inference.server.PromptCacheConfig{
            .enabled = value.enabled,
            .mode = value.mode,
            .max_bytes_mb = value.max_bytes_mb,
            .min_tokens = value.min_tokens,
            .ttl_ms = value.ttl_ms,
        }).validate();
    }
    if (parsed.value.inference.kernel_jit) |value| try value.validate();
    if (parsed.value.inference.keep_alive) |value| _ = try platform.inference_settings.parseKeepAliveMs(value);
    try parsed.value.resources.validate();
    return parsed;
}

fn parseBackendType(value: []const u8) ?inference.backends.BackendType {
    if (std.mem.eql(u8, value, "native")) return .native;
    if (std.mem.eql(u8, value, "metal")) return .metal;
    if (std.mem.eql(u8, value, "cuda")) return .cuda;
    if (std.mem.eql(u8, value, "xla") or std.mem.eql(u8, value, "pjrt")) return .pjrt;
    if (std.mem.eql(u8, value, "wasm") or std.mem.eql(u8, value, "webgpu")) return .wasm;
    return null;
}

fn parseOptionalBackendType(value: ?[]const u8) !?inference.backends.BackendType {
    const raw = value orelse return null;
    if (std.mem.eql(u8, raw, "auto")) return null;
    return parseBackendType(raw) orelse error.InvalidArguments;
}

fn parsePreloadModelKind(value: []const u8) ?inference.server.WarmModelKind {
    const info = @typeInfo(inference.server.WarmModelKind).@"enum";
    inline for (info.field_names, info.field_values) |reflected_name, field_value| {
        if (std.mem.eql(u8, value, reflected_name)) return @fromBackingInt(@intCast(field_value));
    }
    return null;
}

fn parsePreloadModelFlag(value: []const u8) !inference.server.WarmModel {
    const separator = std.mem.indexOfScalar(u8, value, ':') orelse return error.InvalidArguments;
    const kind_name = value[0..separator];
    var model_name = value[separator + 1 ..];
    var backend: ?inference.backends.BackendType = null;
    if (std.mem.indexOfScalar(u8, model_name, ':')) |backend_separator| {
        const backend_name = model_name[0..backend_separator];
        if (inference.backends.isRemovedOnnxBackendName(backend_name)) return error.InvalidArguments;
        if (parseBackendType(backend_name)) |parsed_backend| {
            backend = parsed_backend;
            model_name = model_name[backend_separator + 1 ..];
        }
    }
    if (model_name.len == 0) return error.InvalidArguments;
    return .{
        .kind = parsePreloadModelKind(kind_name) orelse return error.InvalidArguments,
        .name = model_name,
        .backend = backend,
        .format = null,
        .quantization = null,
        .residency_mode = null,
        .memory_budget_mb = null,
    };
}

test "preload model parser preserves registry variants and recognizes explicit backends" {
    const variant = try parsePreloadModelFlag("embedder:owner/model:i8");
    try std.testing.expectEqual(inference.server.WarmModelKind.embedder, variant.kind);
    try std.testing.expectEqualStrings("owner/model:i8", variant.name);
    try std.testing.expect(variant.backend == null);

    const multi_component_variant = try parsePreloadModelFlag("generator:owner/model:gguf:Q4_K_M");
    try std.testing.expectEqualStrings("owner/model:gguf:Q4_K_M", multi_component_variant.name);
    try std.testing.expect(multi_component_variant.backend == null);

    const backend = try parsePreloadModelFlag("generator:metal:owner/model:i8");
    try std.testing.expectEqualStrings("owner/model:i8", backend.name);
    try std.testing.expectEqual(inference.backends.BackendType.metal, backend.backend.?);

    try std.testing.expectError(error.InvalidArguments, parsePreloadModelFlag("generator:onnx:owner/model"));
}

fn parseAdmissionLimit(value: []const u8) !usize {
    return try std.fmt.parseInt(usize, value, 10);
}

fn parseKernelJitMode(value: []const u8) !inference.graph.kernel_jit.Mode {
    return std.meta.stringToEnum(inference.graph.kernel_jit.Mode, value) orelse error.InvalidArguments;
}

fn resolveKernelJitConfig(
    config: ?inference.graph.kernel_jit.Config,
    env_mode: ?[]const u8,
    cli_mode: ?inference.graph.kernel_jit.Mode,
) !inference.graph.kernel_jit.Config {
    var resolved: inference.graph.kernel_jit.Config = config orelse .{};
    if (cli_mode) |value|
        resolved.mode = value
    else if (env_mode) |value|
        resolved.mode = try parseKernelJitMode(value);
    try resolved.validate();
    return resolved;
}

fn parsePositiveU64(value: []const u8) !u64 {
    const parsed = try std.fmt.parseInt(u64, value, 10);
    if (parsed == 0) return error.InvalidArguments;
    return parsed;
}

fn preloadModelsFromConfig(allocator: std.mem.Allocator, values: []const InferenceSettings.WarmModelConfig) ![]inference.server.WarmModel {
    if (values.len == 0) return &.{};
    const out = try allocator.alloc(inference.server.WarmModel, values.len);
    errdefer allocator.free(out);
    for (values, 0..) |value, i| {
        out[i] = .{
            .kind = parsePreloadModelKind(value.kind) orelse return error.InvalidArguments,
            .name = value.name,
            .pin = value.pin,
            .backend = try parseOptionalBackendType(value.backend),
            .cuda_precision = value.cuda_precision,
            .format = value.format,
            .quantization = value.quantization,
            .residency_mode = value.residency_mode,
            .memory_budget_mb = value.memory_budget_mb,
        };
    }
    return out;
}

pub fn main(init: std.process.Init) !void {
    var worker_lifetime = platform.inference_process_supervisor.WorkerLifetime{};
    defer worker_lifetime.deinit(init.io);
    if (try platform.inference_process_supervisor.runIfNeeded(init, 1, &worker_lifetime)) return;
    const allocator = platform.allocator.processAllocator(std.heap.smp_allocator);

    // Keep every argument: commands such as `transcribe` take file lists.
    var args_iter = std.process.Args.Iterator.init(init.minimal.args);
    var args_list: std.ArrayListUnmanaged([]const u8) = .empty;
    defer args_list.deinit(allocator);
    while (args_iter.next()) |arg| try args_list.append(allocator, arg);
    const args = args_list.items;

    if (args.len < 2) {
        printUsage("antfly-inference-dev");
        return;
    }

    return try runFromArgs(init, allocator, "antfly-inference-dev", args[1..]);
}

pub fn runFromArgs(
    init: std.process.Init,
    allocator: std.mem.Allocator,
    usage_name: []const u8,
    args: []const []const u8,
) !void {
    if (args.len == 0) {
        printUsage(usage_name);
        return;
    }

    if (try inference.dev.run(allocator, init.io, usage_name, args)) return;
    if (std.mem.eql(u8, args[0], "gguf-merge")) return inference.native_gguf_merge.main(allocator, init.io, args[1..]);
    // Kernel generation and CUDA kernel benchmarks are architecture
    // independent and dev-only: they ship in no production CLI.
    if (std.mem.eql(u8, args[0], "wgsl-quant-fixtures")) return writeWgslQuantFixtures(allocator, init.io, args[1..]);
    if (std.mem.eql(u8, args[0], "bench-cuda")) return inference.cuda_microbench.main(allocator, init.io, args[1..]);
    if (std.mem.eql(u8, args[0], "cuda-check")) return inference.cuda_info.checkMain(allocator, init.io, args[1..]);
    if (std.mem.eql(u8, args[0], "metal-info")) return inference.printMetalInfo();
    if (std.mem.eql(u8, args[0], "inspect")) return inference.native_inspect.main(allocator, args[1..]);
    if (comptime inference.dev.all_architectures) return runCommand(init, allocator, usage_name, args);
    if (std.mem.eql(u8, args[0], "version")) return printVersion(usage_name);
    // A -Ddev-architectures build carries only the architecture subcommands:
    // the task commands go through the server's model manager, which
    // reaches every architecture.
    if (!std.mem.eql(u8, args[0], "--help") and !std.mem.eql(u8, args[0], "-h") and !std.mem.eql(u8, args[0], "help"))
        print("unknown command for a -Ddev-architectures build: {s}\n", .{args[0]});
    printUsage(usage_name);
}

/// Conformance data for web/test-webgpu-quant-conformance.mjs (not checked in).
fn writeWgslQuantFixtures(allocator: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    if (args.len != 1) {
        print("usage: antfly-inference-dev wgsl-quant-fixtures <fixtures.bin>\n", .{});
        return error.InvalidArguments;
    }
    const data = try inference.graph.quant_kernel_wgsl_renderer.renderFixtures(allocator);
    defer allocator.free(data);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = args[0], .data = data });
}

fn runCommand(
    init: std.process.Init,
    allocator: std.mem.Allocator,
    usage_name: []const u8,
    args: []const []const u8,
) !void {
    const command = args[0];
    const command_args = args[1..];
    if (std.mem.eql(u8, command, "--help") or std.mem.eql(u8, command, "-h") or std.mem.eql(u8, command, "help")) {
        printUsage(usage_name);
    } else if (std.mem.eql(u8, command, "run")) {
        if (inference.run_options.isHelpRequest(command_args)) {
            printRunUsage(usage_name);
            return;
        }
        if (build_options.skip_openapi) {
            print("inference run is unavailable when built with -Dskip-openapi=true\n", .{});
            return;
        }
        try runServer(allocator, init.io, command_args);
    } else if (std.mem.eql(u8, command, "embed")) {
        try inference.native_embed.main(allocator, init.io, command_args);
    } else if (std.mem.eql(u8, command, "decisions")) {
        try inference.native_decide.main(allocator, init.io, command_args, false);
    } else if (std.mem.eql(u8, command, "classify")) {
        try inference.native_classify.main(allocator, init.io, command_args);
    } else if (std.mem.eql(u8, command, "rerank")) {
        try inference.native_rerank.main(allocator, init.io, command_args);
    } else if (std.mem.eql(u8, command, "generate")) {
        try inference.native_generate.main(allocator, init.io, command_args);
    } else if (std.mem.eql(u8, command, "chat")) {
        try inference.native_chat.main(allocator, init.io, command_args);
    } else if (std.mem.eql(u8, command, "compile-artifact")) {
        try inference.native_compile.main(allocator, init.io, command_args);
    } else if (std.mem.eql(u8, command, "export")) {
        try inference.native_export.main(allocator, init.io, command_args);
    } else if (std.mem.eql(u8, command, "quantize")) {
        try inference.native_quantize.main(allocator, init.io, command_args);
    } else if (std.mem.eql(u8, command, "run-artifact")) {
        try inference.native_run_artifact.main(allocator, init.io, command_args);
    } else if (std.mem.eql(u8, command, "transcribe")) {
        try inference.native_transcribe.main(allocator, init.io, command_args);
    } else if (std.mem.eql(u8, command, "diarize")) {
        try inference.native_nemotron3_diarization.diarizeMain(allocator, init.io, command_args);
    } else if (std.mem.eql(u8, command, "shots")) {
        try inference.native_transnetv2.shotsMain(allocator, init.io, command_args);
    } else if (std.mem.eql(u8, command, "read")) {
        try inference.native_read.main(allocator, init.io, command_args);
    } else if (std.mem.eql(u8, command, "extract")) {
        if (command_args.len >= 2 and std.mem.eql(u8, command_args[1], "--request")) {
            try inference.native_decide.main(allocator, init.io, command_args, true);
        } else {
            try inference.native_extract.main(allocator, init.io, command_args);
        }
    } else if (std.mem.eql(u8, command, "compare")) {
        try inference.compare_generate.main(allocator, init.io, command_args);
    } else if (std.mem.eql(u8, command, "finetune")) {
        try inference.finetune_cli.main(init, command_args);
    } else if (std.mem.eql(u8, command, "cuda-info")) {
        try inference.cuda_info.main(allocator, init.io, command_args);
    } else if (std.mem.eql(u8, command, "list")) {
        try listModels(allocator, init.io, command_args);
    } else if (std.mem.eql(u8, command, "pull")) {
        try pullModel(allocator, init.io, usage_name, command_args);
    } else if (std.mem.eql(u8, command, "convert")) {
        try inference.tabular.cli.convertMain(allocator, init.io, command_args);
    } else if (std.mem.eql(u8, command, "version")) {
        printVersion(usage_name);
    } else {
        print("unknown command: {s}\n", .{command});
        printUsage(usage_name);
    }
}

const run_usage_options =
    \\options:
    \\  --host <address>                    Listen address (default: 127.0.0.1)
    \\  --port <port>                       Listen port (default: 8090)
    \\  --pjrt-device <cpu|cuda>             Provider (CUDA needs explicit capacities)
    \\  --pjrt-capacity-bytes <n>            PJRT allocator capacity
    \\  --pjrt-device-bytes <n>              Physical CUDA capacity
    \\  --pjrt-unified-memory <true|false>   Shared-memory accounting
    \\  --pjrt-precision <f32|bf16>          Tensor publication policy
    \\  --pjrt-gemm <profile>                 provider_default, vendor, vendor_deterministic
    \\  --pjrt-extraction-batch-size <1..8>  Compiled request batch limit
    \\  --pjrt-media-bucket-rows <0..256>    Media-prefix shape reuse
    \\  --pjrt-decoder-cache <auto|true|false> Resident decoder state (default auto)
    \\  --models-dir <path>                 AI model directory
    \\  --ml-dir <path>                     Predictor model directory
    \\  --config <path>                     JSON run configuration
    \\  --max-loaded-models <count>          Residency limit; 0 means unlimited
    \\  --max-concurrent-requests <count>    Request concurrency limit
    \\  --max-work-units <count>             Independent weighted work/media capacity
    \\  --http-max-connections <count>       Concurrent HTTP connections (default: 64)
    \\  --http-max-request-tasks <count>     Concurrent HTTP handlers (default: 64)
    \\  --http-max-body-mb <n>                Encoded HTTP body limit (MiB; default: 10)
    \\  --process-memory-budget-mb <n>       Whole-process/container memory envelope
    \\  --host-budget-mb <n>                 Host-memory admission override (MiB)
    \\  --backend-budget-mb <n>              Device-memory admission override (MiB)
    \\  --combined-budget-mb <n>             Combined-memory admission override (MiB)
    \\  --kv-budget-mb <n>                   KV-cache admission override (MiB)
    \\  --scratch-budget-mb <n>              Scratch-memory admission override (MiB)
    \\  --kernel-jit-mode <mode>             off, shadow, on, or required
    \\  --preload-model <spec>               Warm a model at startup; repeatable
    \\  --allow-insecure-public-bind         Permit a non-loopback listener without built-in auth/TLS
    \\  --allow-unknown-models               Accepted for compatibility; unknown architectures are attempted by default
    \\  -h, --help                           Show this help and exit
    \\
;

fn printRunUsage(usage_name: []const u8) void {
    print("usage: {s} run [options]\n\n{s}", .{ usage_name, run_usage_options });
}

test "run help documents every accepted memory budget override" {
    for ([_][]const u8{
        "--process-memory-budget-mb",
        "--host-budget-mb",
        "--backend-budget-mb",
        "--combined-budget-mb",
        "--kv-budget-mb",
        "--scratch-budget-mb",
    }) |option| {
        try std.testing.expect(std.mem.indexOf(u8, run_usage_options, option) != null);
    }
}

const ProcessMemoryBudgetSource = enum {
    cli,
    canonical_environment,
    compatibility_environment,
    config,
    automatic,
};

const ProcessMemoryBudgetResolution = struct {
    value_mib: ?usize,
    source: ProcessMemoryBudgetSource,
};

fn resolveProcessMemoryBudgetMib(
    cli_override: ?usize,
    canonical_env_value: ?[]const u8,
    compatibility_env_value: ?[]const u8,
    config_value: ?usize,
) !ProcessMemoryBudgetResolution {
    if (cli_override) |value| return .{ .value_mib = value, .source = .cli };
    if (canonical_env_value) |raw| return .{
        .value_mib = std.fmt.parseUnsigned(usize, raw, 10) catch return error.InvalidArguments,
        .source = .canonical_environment,
    };
    if (compatibility_env_value) |raw| return .{
        .value_mib = std.fmt.parseUnsigned(usize, raw, 10) catch return error.InvalidArguments,
        .source = .compatibility_environment,
    };
    if (config_value) |value| return .{ .value_mib = value, .source = .config };
    return .{ .value_mib = null, .source = .automatic };
}

/// `parseMaxLoadedModelsOverride` validates and resolves this option before the
/// server loop. The loop must still consume the option and its value so they do
/// not fall through to `InvalidArguments`.
fn consumeParsedMaxLoadedModelsOption(args: []const []const u8, index: *usize) bool {
    if (!std.mem.eql(u8, args[index.*], "--max-loaded-models")) return false;
    if (index.* + 1 >= args.len) return false;
    index.* += 1;
    return true;
}

/// Also used by the focused resident-server benchmark executable, so its
/// argument parsing, resource ownership and HTTP routes remain production code.
pub fn runServer(allocator: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    structlog.init(.{ .formatter = .json, .level = .info });

    var pjrt_options = inference.pjrt_options.Options{};
    var pjrt_configured = false;
    var host: []const u8 = "127.0.0.1";
    var port: u16 = 8090;
    var models_dir: []const u8 = defaultModelsDir(allocator);
    var ml_dir: []const u8 = defaultMlDir(allocator);
    var config_path: ?[]const u8 = null;
    const max_loaded_models_override = try inference.run_options.parseMaxLoadedModelsOverride(args);
    var max_concurrent_requests_override: ?usize = null;
    var max_work_units_override: ?usize = null;
    var http_max_body_bytes_override: ?usize = null;
    var http_max_connections: ?u32 = null;
    var http_max_request_tasks: ?u32 = null;
    var process_memory_budget_mb_override: ?usize = null;
    var budget_overrides_mib = inference.runtime.tier.memory.BudgetOverridesMib{};
    var budget_cli_fields: MemoryBudgetFields = .{};
    var kernel_jit_mode_override: ?inference.graph.kernel_jit.Mode = null;
    var allow_insecure_public_bind = false;
    var allow_unknown_models = true;
    var models_overridden = false;
    var ml_overridden = false;
    var preload_models = std.ArrayListUnmanaged(inference.server.WarmModel).empty;
    defer preload_models.deinit(allocator);

    var i: usize = 0;
    while (i < args.len) : (i += 1) {
        if (std.mem.startsWith(u8, args[i], "--pjrt-")) {
            if (i + 1 >= args.len or !try pjrt_options.parse(args[i], args[i + 1])) return error.InvalidArguments;
            pjrt_configured = true;
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--host") and i + 1 < args.len) {
            host = args[i + 1];
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--port") and i + 1 < args.len) {
            port = std.fmt.parseInt(u16, args[i + 1], 10) catch 8090;
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--models-dir") and i + 1 < args.len) {
            models_dir = args[i + 1];
            models_overridden = true;
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--ml-dir") and i + 1 < args.len) {
            ml_dir = args[i + 1];
            ml_overridden = true;
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--config") and i + 1 < args.len) {
            config_path = args[i + 1];
            i += 1;
        } else if (consumeParsedMaxLoadedModelsOption(args, &i)) {
            // Parsed once above so duplicate flags retain the documented
            // last-value-wins behavior without a second conversion path.
        } else if (std.mem.eql(u8, args[i], "--max-concurrent-requests") and i + 1 < args.len) {
            max_concurrent_requests_override = try parseAdmissionLimit(args[i + 1]);
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--max-work-units") and i + 1 < args.len) {
            max_work_units_override = try parseAdmissionLimit(args[i + 1]);
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--http-max-connections") and i + 1 < args.len) {
            http_max_connections = try std.fmt.parseInt(u32, args[i + 1], 10);
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--http-max-request-tasks") and i + 1 < args.len) {
            http_max_request_tasks = try std.fmt.parseInt(u32, args[i + 1], 10);
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--http-max-body-mb") and i + 1 < args.len) {
            http_max_body_bytes_override = try inference.server.httpBodyLimitBytesFromMib(try parseAdmissionLimit(args[i + 1]));
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--process-memory-budget-mb") and i + 1 < args.len) {
            process_memory_budget_mb_override = try parseAdmissionLimit(args[i + 1]);
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--host-budget-mb") and i + 1 < args.len) {
            budget_overrides_mib.host = try std.fmt.parseInt(usize, args[i + 1], 10);
            budget_cli_fields.insert(.host);
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--backend-budget-mb") and i + 1 < args.len) {
            budget_overrides_mib.backend = try std.fmt.parseInt(usize, args[i + 1], 10);
            budget_cli_fields.insert(.backend);
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--combined-budget-mb") and i + 1 < args.len) {
            budget_overrides_mib.combined = try std.fmt.parseInt(usize, args[i + 1], 10);
            budget_cli_fields.insert(.combined);
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--kv-budget-mb") and i + 1 < args.len) {
            budget_overrides_mib.kv = try std.fmt.parseInt(usize, args[i + 1], 10);
            budget_cli_fields.insert(.kv);
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--scratch-budget-mb") and i + 1 < args.len) {
            budget_overrides_mib.scratch = try std.fmt.parseInt(usize, args[i + 1], 10);
            budget_cli_fields.insert(.scratch);
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--kernel-jit-mode")) {
            if (i + 1 >= args.len) return error.MissingKernelJitMode;
            kernel_jit_mode_override = try parseKernelJitMode(args[i + 1]);
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--preload-model") and i + 1 < args.len) {
            try preload_models.append(allocator, try parsePreloadModelFlag(args[i + 1]));
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--allow-insecure-public-bind")) {
            allow_insecure_public_bind = true;
        } else if (std.mem.eql(u8, args[i], "--allow-unknown-models")) {
            allow_unknown_models = true;
        } else if (std.mem.eql(u8, args[i], "--help") or std.mem.eql(u8, args[i], "-h")) {
            print("{s}", .{run_usage_options});
            return;
        } else {
            return error.InvalidArguments;
        }
    }

    var loaded_cfg: ?std.json.Parsed(RunConfig) = if (config_path) |path| try loadRunConfig(allocator, path) else null;
    defer if (loaded_cfg) |*parsed| parsed.deinit();
    if (loaded_cfg) |parsed| {
        const cfg = parsed.value;
        if (!models_overridden) {
            if (cfg.inference.models_dir) |value| models_dir = value;
        }
        if (!ml_overridden) {
            if (cfg.inference.ml_dir) |value| ml_dir = value;
        }
    }

    print("antfly inference v{s}\n", .{build_info.version()});
    print("backends: native={} onnx={} metal={} cuda={}\n", .{
        build_options.enable_native,
        !build_options.enable_wasm,
        build_options.enable_metal,
        build_options.enable_cuda,
    });
    print("ai models: {s}\n", .{models_dir});
    print("ml models: {s}\n", .{ml_dir});

    // Leave SIGINT/SIGTERM on the default OS behavior for now. The previous
    // signal-context stop path could close the listener while accept() was in
    // flight, which panicked under Zig's threaded IO backend.

    var config_preload_models: []inference.server.WarmModel = &.{};
    defer if (config_preload_models.len > 0) allocator.free(config_preload_models);

    const resource_policy = if (loaded_cfg) |parsed| parsed.value.resources else platform.resource_policy.Resources{};
    const budget_override_limits = try mergedMemoryBudgets(resource_policy.inference.memory, budget_overrides_mib, budget_cli_fields);
    const process_memory_resolution = try resolveProcessMemoryBudgetMib(
        process_memory_budget_mb_override,
        platform.env.getenv("ANTFLY_PROCESS_MEMORY_BUDGET_MB"),
        platform.env.getenv("ANTFLY_INFERENCE_PROCESS_MEMORY_BUDGET_MB"),
        null,
    );
    const process_memory_limit_bytes = if (process_memory_resolution.value_mib) |value|
        (try (inference.runtime.tier.memory.BudgetOverridesMib{ .host = value }).toByteLimits()).host_limit_bytes
    else
        resource_policy.memory.max_bytes;
    std.log.info(
        "process memory policy operator_source={s} configured_limit_bytes={d}",
        .{ if (process_memory_resolution.value_mib == null and resource_policy.memory.max_bytes != 0) "config" else @tagName(process_memory_resolution.source), process_memory_limit_bytes },
    );
    const pjrt_policy = if (pjrt_configured) try pjrt_options.sessionOptions() else null;
    const configured_readers = if (loaded_cfg) |parsed| try inference.server.NamedImageReader.collect(allocator, parsed.value.readers.map) else &.{};
    defer allocator.free(configured_readers);
    var node_cfg = inference.server.NodeConfig{
        .image_readers = configured_readers,
        .pjrt_memory_policy = if (pjrt_policy) |policy| policy.memory_policy else null,
        .pjrt_precision = pjrt_options.precision,
        .pjrt_gemm = pjrt_options.gemm,
        .pjrt_extraction_batch_size = pjrt_options.extraction_batch_size,
        .pjrt_media_bucket_rows = pjrt_options.media_bucket_rows,
        .pjrt_decoder_cache = pjrt_options.decoder_cache,
        .models_dir = models_dir,
        .ml_dir = ml_dir,
        .generation_budget_overrides = .{
            .host_limit_bytes = budget_override_limits.host_limit_bytes,
            .backend_limit_bytes = budget_override_limits.backend_limit_bytes,
            .combined_limit_bytes = budget_override_limits.combined_limit_bytes,
            .kv_limit_bytes = budget_override_limits.kv_limit_bytes,
            .scratch_limit_bytes = budget_override_limits.scratch_limit_bytes,
        },
        .preload = preload_models.items,
        .process_memory_limit_bytes = process_memory_limit_bytes,
        .process_memory_limit_provenance = if (process_memory_resolution.value_mib != null or resource_policy.memory.max_bytes != 0)
            .explicit
        else
            .automatic,
        .allow_insecure_public_bind = allow_insecure_public_bind,
        .allow_unknown_models = allow_unknown_models,
        // Only the replaceable worker advertises process termination. The
        // stable parent owns restart after a hard cancellation boundary fires.
        .process_termination_available = platform.env.getenvBool(
            platform.inference_process_supervisor.worker_env,
        ),
    };
    if (loaded_cfg) |parsed| {
        const cfg = parsed.value;
        node_cfg.request_limits = cfg.resources.inference.request_limits;
        node_cfg.max_concurrent_requests = cfg.resources.inference.admission.max_concurrent_requests;
        node_cfg.max_work_units = cfg.resources.inference.admission.workCapacity();
        node_cfg.content_security = cfg.inference.content_security;
        node_cfg.s3_credentials = cfg.inference.s3_credentials;
        if (preload_models.items.len == 0) {
            config_preload_models = try preloadModelsFromConfig(allocator, cfg.inference.preload);
            node_cfg.preload = config_preload_models;
        }
        if (cfg.inference.keep_alive) |value| node_cfg.keep_alive_ms = try platform.inference_settings.parseKeepAliveMs(value);
        if (cfg.inference.max_loaded_models) |value| node_cfg.max_loaded_models = value;
        if (cfg.inference.http_max_body_mb) |value| node_cfg.http_max_body_bytes = try inference.server.httpBodyLimitBytesFromMib(value);
        if (cfg.inference.cooperative_execution) |value| node_cfg.cooperative_execution = inference.server.CooperativeExecutionConfig.fromSettings(value);
        if (cfg.inference.generation_batching) |value| node_cfg.generation_batching = inference.server.GenerationBatchingConfig.fromSettings(value);
        if (cfg.inference.prompt_cache) |value| node_cfg.prompt_cache = .{
            .enabled = value.enabled,
            .mode = value.mode,
            .max_bytes_mb = value.max_bytes_mb,
            .min_tokens = value.min_tokens,
            .ttl_ms = value.ttl_ms,
        };
    }
    node_cfg.kernel_jit = try resolveKernelJitConfig(
        if (loaded_cfg) |parsed| parsed.value.inference.kernel_jit else null,
        platform.env.getenv("ANTFLY_INFERENCE_KERNEL_JIT_MODE"),
        kernel_jit_mode_override,
    );
    print("kernel jit: mode={s} cache_mb={d} preload_budget_ms={d}\n", .{
        @tagName(node_cfg.kernel_jit.mode),
        node_cfg.kernel_jit.max_cache_bytes_mb,
        node_cfg.kernel_jit.preload_budget_ms,
    });
    if (node_cfg.kernel_jit.qualified_profile_path) |path| {
        print("kernel jit qualified profile: {s}\n", .{path});
    }
    if (max_loaded_models_override) |value| node_cfg.max_loaded_models = value;
    if (max_concurrent_requests_override) |value| node_cfg.max_concurrent_requests = value;
    if (max_work_units_override) |value| node_cfg.max_work_units = value;
    if (http_max_body_bytes_override) |value| node_cfg.http_max_body_bytes = value;
    if (http_max_connections) |value| node_cfg.http_max_connections = value;
    if (http_max_request_tasks) |value| node_cfg.http_max_request_tasks = value;

    var node = try inference.server.Node.init(allocator, node_cfg);
    defer node.deinit();
    try node.attachIo(io);

    try node.warmConfiguredModelsBeforeServing(allocator);
    node.configureForcedRunAdmissionDenialsFromEnvironmentForTesting();
    print("listening on {s}:{d}\n", .{ host, port });
    try node.serve(allocator, io, host, port);

    print("server stopped.\n", .{});
}

test "run server option loop consumes max loaded models override" {
    var index: usize = 0;
    try std.testing.expect(consumeParsedMaxLoadedModelsOption(
        &.{ "--max-loaded-models", "1" },
        &index,
    ));
    try std.testing.expectEqual(@as(usize, 1), index);

    index = 0;
    try std.testing.expect(!consumeParsedMaxLoadedModelsOption(&.{"--host"}, &index));
    try std.testing.expectEqual(@as(usize, 0), index);
}

pub fn listModels(allocator: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    var models_dir: []const u8 = defaultModelsDir(allocator);
    if (args.len > 0 and !std.mem.startsWith(u8, args[0], "--")) {
        models_dir = args[0];
    }

    var reg = inference.registry.ModelRegistry.init(allocator, models_dir);
    defer reg.deinit();

    const models = try reg.discover(io);
    defer allocator.free(models);

    for (models) |m| {
        if (m.load_error) |err| {
            print("{s:<12} {s}  unusable: {s}\n", .{ @tagName(m.kind), m.name, @errorName(err) });
        } else print("{s:<12} {s}\n", .{ @tagName(m.kind), m.name });
    }
}

fn pullModel(allocator: std.mem.Allocator, io: std.Io, usage_name: []const u8, args: []const []const u8) !void {
    if (args.len == 0) {
        print("usage: {s} pull <owner/name|hf:owner/name>[:gguf|:gguf:Q4_K_M|:mmproj] [--token <hf-token>] [--models-dir <dir>] [--tasks <task1,task2>] [--capabilities <cap1,cap2>] [--projector <auto|none|Q8_0|filename>] [--max-artifact-bytes <n>] [--max-model-bytes <n>]\n", .{usage_name});
        print("       {s} pull hf:<owner>/<repo>[@revision] --type memory_module [--models-dir <dir>]\n", .{usage_name});
        print("       {s} pull hf:<owner>/<repo>[@revision] --type predictor [--name <predictor-name>] [--ml-dir <dir>] [--file <repo-path>] [--framework auto|onnx|xgboost|lightgbm]\n", .{usage_name});
        print("       {s} pull <https-url-to-tabular-artifact> --name <predictor-name> [--ml-dir <dir>] [--token <bearer-token>]\n", .{usage_name});
        print("variants: <model-ref>:gguf, <model-ref>:gguf:Q4_K, <model-ref>:onnx, <model-ref>:hybrid, <model-ref>:safetensors; append @<branch|tag|commit> to any format\n", .{});
        print("CLIP/CLAP v0.2 example: {s} pull antflydb/clipclap:gguf:Q4_K\n", .{usage_name});
        return;
    }
    const ref = args[0];
    if (inference.tabular.cli.isHttpUrl(ref) or isPredictorPull(args)) {
        try inference.tabular.cli.pullMain(allocator, io, args, defaultMlDir(allocator));
        return;
    }

    // Parse optional --token flag
    var token: ?[]const u8 = null;
    var memory_module = false;
    var tasks_csv: ?[]const u8 = null;
    var capabilities_csv: ?[]const u8 = null;
    var models_dir: []const u8 = defaultModelsDir(allocator);
    var projector_selection: inference.registry.download.ProjectorSelection = .auto;
    var max_artifact_bytes = inference.registry.download.default_max_artifact_bytes;
    var max_model_bytes = inference.registry.download.default_max_model_bytes;
    var i: usize = 1;
    while (i < args.len) : (i += 1) {
        if (std.mem.eql(u8, args[i], "--token") and i + 1 < args.len) {
            token = args[i + 1];
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--models-dir") and i + 1 < args.len) {
            models_dir = args[i + 1];
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--ml-dir") and i + 1 < args.len) {
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--type")) {
            if (memory_module or i + 1 >= args.len or !std.mem.eql(u8, args[i + 1], "memory_module")) return error.InvalidArguments;
            memory_module = true;
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--tasks") and i + 1 < args.len) {
            tasks_csv = args[i + 1];
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--capabilities") and i + 1 < args.len) {
            capabilities_csv = args[i + 1];
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--projector") and i + 1 < args.len) {
            projector_selection = inference.registry.download.parseProjectorSelection(args[i + 1]) orelse return error.InvalidArguments;
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--max-artifact-bytes") and i + 1 < args.len) {
            max_artifact_bytes = try parsePositiveU64(args[i + 1]);
            i += 1;
        } else if (std.mem.eql(u8, args[i], "--max-model-bytes") and i + 1 < args.len) {
            max_model_bytes = try parsePositiveU64(args[i + 1]);
            i += 1;
        }
    }

    // Also check HF_TOKEN env var.
    if (token == null) {
        token = platform.env.getenv("HF_TOKEN");
    }

    print("pulling {s}...\n", .{ref});

    var reg = inference.registry.ModelRegistry.init(allocator, models_dir);
    defer reg.deinit();
    try reg.pull(io, ref, .{
        .memory_module = memory_module,
        .token = token,
        .max_artifact_bytes = max_artifact_bytes,
        .max_model_bytes = max_model_bytes,
    }, tasks_csv, capabilities_csv, projector_selection);

    print("done.\n", .{});
}

fn isPredictorPull(args: []const []const u8) bool {
    if (args.len == 0 or !inference.tabular.cli.isHuggingFaceRef(args[0])) return false;
    var i: usize = 1;
    while (i < args.len) : (i += 1) {
        if (std.mem.eql(u8, args[i], "--type") and i + 1 < args.len) {
            return std.mem.eql(u8, args[i + 1], "predictor") or std.mem.eql(u8, args[i + 1], "predictors");
        }
    }
    return false;
}

pub fn printVersion(usage_name: []const u8) void {
    print("{s} v{s}\n", .{ usage_name, build_info.version() });
    print("backends: native={} onnx={} metal={} cuda={}\n", .{
        build_options.enable_native,
        !build_options.enable_wasm,
        build_options.enable_metal,
        build_options.enable_cuda,
    });
}

fn printUsage(usage_name: []const u8) void {
    if (comptime inference.dev.all_architectures) {
        printTaskUsage(usage_name);
        print("\n", .{});
        // These go through the server's model manager, which reaches every
        // architecture, so -Ddev-architectures builds leave them out.
        print(
            \\Development commands (all-architecture builds):
            \\  compare <native-model-dir> <reference-model-dir> <prompt> [...]  Compare inference backends or implementations
            \\  compile-artifact <model-dir> <prompt> [...]                     Compile one or more traced generation artifacts
            \\  run-artifact <artifact-or-manifest> [<prompt>|--validate] [...]  Run or validate a compiled offline artifact
            \\
            \\
        , .{});
    }
    inference.dev.printUsage(usage_name);
    printArchitectureIndependentUsage();
}

fn printArchitectureIndependentUsage() void {
    print(
        \\Development commands (every build):
        \\  gguf-merge <first-shard.gguf> <output.gguf>  Merge a split GGUF checkpoint into one file
        \\  wgsl-quant-fixtures <fixtures.bin>            Write WebGPU quant shader conformance data
        \\  bench-cuda [options]                          Benchmark CUDA kernel shapes and record kernel evidence
        \\  cuda-check <check>...                         CUDA kernel smoke checks and Gemma 4 GGUF/HF weight parity
        \\  metal-info                                    Inspect Metal build and device availability
        \\  inspect <model-dir>                           Report GGUF tensor coverage without loading weights
        \\
    , .{});
}

fn printTaskUsage(usage_name: []const u8) void {
    print(
        \\Usage: {s} <command> [options]
        \\
        \\Commands:
        \\  run       Start the inference server
        \\  embed     Run native text/image/audio embedding from the command line
        \\  decisions Run structured choice decisions using a JSON request
        \\  classify  Run native text classification from the command line
        \\  rerank    Run native text reranking from the command line
        \\  generate  Run native text generation from the command line
        \\  chat      Interactive chat with a local model (pulls known models on first use)
        \\  export    Convert a model artifact to ONNX, GGUF, or safetensors
        \\  quantize  Create a quantized model variant
        \\  transcribe Run native audio transcription from the command line
        \\  diarize    Run native speaker diarization from the command line
        \\  shots      Run native video shot-boundary detection from the command line
        \\  read      Run image/document reading from the command line
        \\  extract   Run entity extraction or version 2 extraction with --request
        \\  finetune  Run fine-tuning recipes, datasets, adapters, train/eval, and workflows
        \\  cuda-info Inspect CUDA Driver API availability and optionally run CUDA smoke checks
        \\  list      List available models
        \\  pull      Download a HuggingFace model, or pull a hosted tabular_model.json predictor URL
        \\  convert   Convert a native ML model (XGBoost/LightGBM/ONNX) to the antfly tabular IR
        \\  version   Print version information
        \\
        \\Run options:
        \\  --host <addr>     Listen address (default: 127.0.0.1)
        \\  --allow-insecure-public-bind Allow a non-loopback listener without built-in auth or TLS
        \\  --port <port>     Listen port (default: 8090)
        \\  --models-dir <dir>    AI models directory (default: ~/.antfly/inference/models)
        \\  --ml-dir <dir>        Traditional ML directory (default: ~/.antfly/inference/ml)
        \\  --config <path>       JSON runtime configuration, including full kernel JIT policy
        \\  --max-loaded-models <n> Bound resident model count with LRU eviction
        \\  --max-concurrent-requests <n> Bound executing requests before returning 503
        \\  --max-work-units <n> Independent weighted work/media capacity
        \\  --http-max-connections <n> Concurrent HTTP connections (default: 64)
        \\  --http-max-request-tasks <n> Concurrent HTTP handlers (default: 64)
        \\  --host-budget-mb <n> Process-wide inference host-memory admission override (MiB)
        \\  --backend-budget-mb <n> Process-wide inference device-memory admission override (MiB)
        \\  --combined-budget-mb <n> Process-wide inference combined-memory admission override (MiB)
        \\  --kv-budget-mb <n> Process-wide inference KV-cache admission override (MiB)
        \\  --scratch-budget-mb <n> Process-wide inference scratch-memory admission override (MiB)
        \\  --kernel-jit-mode <off|shadow|on|required> JIT startup-preloaded Metal/CUDA models
        \\  --preload-model <kind:name|kind:backend:name> Preload and warm a configured model before serving
        \\  --allow-unknown-models Accepted for compatibility; unknown architectures are attempted by default
        \\
        \\Pull options:
        \\  --token <token>   HuggingFace API token (or set HF_TOKEN env var)
        \\  --name <name>     Local predictor name when pulling a tabular model URL
        \\  --tasks <list>    Comma-separated task hints for the pulled model
        \\  --capabilities <list> Comma-separated capability hints for the pulled model
        \\  --projector <value> Projector sidecar selection for GGUF pulls: auto, none, quant suffix, or filename
        \\  --max-artifact-bytes <n> Maximum bytes accepted for one model artifact (default: 68719476736)
        \\  --max-model-bytes <n> Maximum aggregate bytes accepted for one pull (default: 137438953472)
        \\  --models-dir <dir>    AI models directory (default: ~/.antfly/inference/models)
        \\  --ml-dir <dir>        Traditional ML directory for URL pulls (default: ~/.antfly/inference/ml)
        \\  variants          <model-ref>:gguf, <model-ref>:gguf:Q4_K, <model-ref>:onnx, <model-ref>:hybrid, <model-ref>:safetensors; append @<branch|tag|commit> to any format
        \\                    :native is a compatibility alias for :auto; it does not force a backend
        \\                    default :gguf now prefers smaller GGUF quants; use :gguf:Q... for larger files
        \\  CLIP/CLAP v0.2    {s} pull antflydb/clipclap:gguf:Q4_K
        \\
    , .{ usage_name, usage_name });
}

test "run config parses shared scraping fields and ignores canonical client settings" {
    const raw =
        \\{
        \\  "resources": {
        \\    "inference": {
        \\      "admission": {
        \\        "max_concurrent_requests": 12
        \\      }
        \\    }
        \\  },
        \\  "inference": {
        \\    "api_url": "http://127.0.0.1:8082",
        \\    "api_key": "unused-client-credential",
        \\    "models_dir": "/tmp/models",
        \\    "ml_dir": "/tmp/ml",
        \\    "content_security": {
        \\      "block_private_ips": true
        \\    },
        \\    "s3_credentials": {
        \\      "endpoint": "s3.amazonaws.com"
        \\    },
        \\    "preload": [
        \\      {
        \\        "kind": "generator",
        \\        "name": "antflydb/gemma-e2b",
        \\        "backend": "metal",
        \\        "format": "gguf",
        \\        "quantization": "q4_k"
        \\      }
        \\    ],
        \\    "max_loaded_models": 8,
        \\    "generation_batching": {
        \\      "mode": "on",
        \\      "max_step_items": 8,
        \\      "max_step_query_tokens": 256,
        \\      "max_decode_wait_us": 750,
        \\      "max_idle_prefill_chunk_size": 1024
        \\    },
        \\    "kernel_jit": {
        \\      "mode": "shadow",
        \\      "cache_dir": "/tmp/jit",
        \\      "qualified_profile_path": "/tmp/jit-profile.json",
        \\      "max_cache_bytes_mb": 256,
        \\      "preload_budget_ms": 120000
        \\    },
        \\    "prompt_cache": {
        \\      "enabled": true,
        \\      "mode": "block_hash",
        \\      "max_bytes_mb": 64,
        \\      "min_tokens": 32,
        \\      "ttl_ms": 1000
        \\    }
        \\  }
        \\}
    ;
    const parsed = try parseRunConfig(std.testing.allocator, raw);
    defer parsed.deinit();

    try std.testing.expectEqualStrings("/tmp/models", parsed.value.inference.models_dir.?);
    try std.testing.expectEqual(@as(u32, 12), parsed.value.resources.inference.admission.max_concurrent_requests);
    try std.testing.expectEqualStrings("/tmp/ml", parsed.value.inference.ml_dir.?);
    try std.testing.expectEqual(@as(?bool, true), parsed.value.inference.content_security.?.block_private_ips);
    try std.testing.expectEqualStrings("s3.amazonaws.com", parsed.value.inference.s3_credentials.?.endpoint.?);
    try std.testing.expectEqual(@as(usize, 1), parsed.value.inference.preload.len);
    try std.testing.expectEqualStrings("generator", parsed.value.inference.preload[0].kind);
    try std.testing.expectEqualStrings("antflydb/gemma-e2b", parsed.value.inference.preload[0].name);
    try std.testing.expectEqualStrings("metal", parsed.value.inference.preload[0].backend.?);
    try std.testing.expectEqualStrings("gguf", parsed.value.inference.preload[0].format.?);
    try std.testing.expectEqualStrings("q4_k", parsed.value.inference.preload[0].quantization.?);
    try std.testing.expectEqual(@as(?usize, 8), parsed.value.inference.max_loaded_models);
    try std.testing.expectEqual(.on, parsed.value.inference.generation_batching.?.mode);
    try std.testing.expectEqual(@as(usize, 8), parsed.value.inference.generation_batching.?.max_step_items);
    try std.testing.expectEqual(@as(usize, 256), parsed.value.inference.generation_batching.?.max_step_query_tokens);
    try std.testing.expectEqual(@as(u32, 750), parsed.value.inference.generation_batching.?.max_decode_wait_us);
    try std.testing.expectEqual(@as(usize, 1024), parsed.value.inference.generation_batching.?.max_idle_prefill_chunk_size);
    try std.testing.expectEqual(inference.graph.kernel_jit.Mode.shadow, parsed.value.inference.kernel_jit.?.mode);
    try std.testing.expectEqualStrings("/tmp/jit", parsed.value.inference.kernel_jit.?.cache_dir.?);
    try std.testing.expectEqualStrings("/tmp/jit-profile.json", parsed.value.inference.kernel_jit.?.qualified_profile_path.?);
    try std.testing.expectEqual(@as(usize, 256), parsed.value.inference.kernel_jit.?.max_cache_bytes_mb);
    try std.testing.expectEqual(@as(u64, 120_000), parsed.value.inference.kernel_jit.?.preload_budget_ms);
    try std.testing.expectEqual(true, parsed.value.inference.prompt_cache.?.enabled);
    try std.testing.expectEqual(inference.runtime.kv.prompt_cache.Mode.block_hash, parsed.value.inference.prompt_cache.?.mode);
    try std.testing.expectEqual(@as(usize, 64), parsed.value.inference.prompt_cache.?.max_bytes_mb);
    try std.testing.expectEqual(@as(usize, 32), parsed.value.inference.prompt_cache.?.min_tokens);
    try std.testing.expectEqual(@as(u64, 1000), parsed.value.inference.prompt_cache.?.ttl_ms);
}

test "run config rejects removed resource spellings" {
    inline for (.{ "{\"admission\":{}}", "{\"memory\":{}}", "{\"request_limits\":{}}", "{\"max_concurrent_requests\":1}" }) |raw| {
        try std.testing.expectError(error.InvalidInferenceConfig, parseRunConfig(std.testing.allocator, raw));
    }
}

test "run config uses automatic loading policy for CUDA preload" {
    const parsed = try parseRunConfig(std.testing.allocator,
        \\{"inference":{"preload":[{"kind":"generator","name":"gemma-a4b","backend":"cuda","residency_mode":"resident","memory_budget_mb":16384}]}}
    );
    defer parsed.deinit();
    const models = try preloadModelsFromConfig(std.testing.allocator, parsed.value.inference.preload);
    defer std.testing.allocator.free(models);
    try std.testing.expectEqual(@as(usize, 1), models.len);
    try std.testing.expectEqual(inference.backends.BackendType.cuda, models[0].backend.?);
    const request = models[0].a4bRequest().?;
    try std.testing.expectEqual(inference.ops.A4bResidencyMode.resident, request.residency_mode);
    try std.testing.expectEqual(@as(u32, 16384), request.memory_budget_mb);
    try std.testing.expectEqual(inference.ops.A4bLoadStrategy.auto, request.load_strategy);
    try std.testing.expectEqual(@as(u8, 0), request.load_workers);
    try std.testing.expectEqual(@as(u32, 0), request.load_staging_mb);
    try std.testing.expectEqual(inference.ops.A4bPreparedPackMode.auto, request.prepared_pack);
    try std.testing.expect(!request.drop_host_cache_after_load);
    try std.testing.expectEqual(inference.server.WarmModelStartupStrategy.eager, models[0].startup_strategy);
}

test "run config rejects model-specific preload tuning fields" {
    const fields = .{
        .{ "load_strategy", "\"pipeline\"" },
        .{ "load_workers", "6" },
        .{ "load_staging_mb", "384" },
        .{ "prepared_pack", "\"required\"" },
        .{ "drop_host_cache_after_load", "true" },
        .{ "startup_strategy", "\"prefetch\"" },
    };
    inline for (fields) |field| {
        try std.testing.expectError(error.InvalidInferenceConfig, parseRunConfig(
            std.testing.allocator,
            "{\"preload\":[{\"kind\":\"generator\",\"name\":\"gemma-a4b\",\"" ++ field[0] ++ "\":" ++ field[1] ++ "}]}",
        ));
    }
}

test "run config rejects unknown preload policy fields" {
    try std.testing.expectError(
        error.InvalidInferenceConfig,
        parseRunConfig(std.testing.allocator,
            \\{"inference":{"preload":[{"kind":"generator","name":"gemma-a4b","backend":"cuda","prepared_pak":"required"}]}}
        ),
    );
    try std.testing.expectError(
        error.InvalidInferenceConfig,
        parseRunConfig(std.testing.allocator,
            \\{"inference":{"preload":[{"kind":"generator","name":"gemma-a4b","load_worker":6}]}}
        ),
    );
}

test "run config rejects unrepresentable prompt cache values" {
    const allocator = std.testing.allocator;
    const bytes_overflow = try std.fmt.allocPrint(
        allocator,
        "{{\"inference\":{{\"prompt_cache\":{{\"max_bytes_mb\":{d}}}}}}}",
        .{inference.runtime.kv.prompt_cache.max_config_bytes_mb + 1},
    );
    defer allocator.free(bytes_overflow);
    try std.testing.expectError(error.InvalidPromptCacheConfig, parseRunConfig(allocator, bytes_overflow));

    const ttl_overflow = try std.fmt.allocPrint(
        allocator,
        "{{\"inference\":{{\"prompt_cache\":{{\"ttl_ms\":{d}}}}}}}",
        .{inference.runtime.kv.prompt_cache.max_config_ttl_ms + 1},
    );
    defer allocator.free(ttl_overflow);
    try std.testing.expectError(error.InvalidPromptCacheConfig, parseRunConfig(allocator, ttl_overflow));
}

test "run config parses opt-in radix prompt cache mode" {
    const parsed = try parseRunConfig(std.testing.allocator, "{\"inference\":{\"prompt_cache\":{\"enabled\":true,\"mode\":\"radix\"}}}");
    defer parsed.deinit();
    try std.testing.expect(parsed.value.inference.prompt_cache.?.enabled);
    try std.testing.expectEqual(inference.runtime.kv.prompt_cache.Mode.radix, parsed.value.inference.prompt_cache.?.mode);
}

test "kernel JIT config defaults off and rejects invalid budgets" {
    const parsed = try parseRunConfig(std.testing.allocator, "{\"inference\":{\"kernel_jit\":{}}}");
    defer parsed.deinit();
    try std.testing.expectEqual(inference.graph.kernel_jit.Mode.off, parsed.value.inference.kernel_jit.?.mode);
    try std.testing.expectEqual(@as(usize, 1024), parsed.value.inference.kernel_jit.?.max_cache_bytes_mb);
    try std.testing.expectEqual(@as(u64, 300_000), parsed.value.inference.kernel_jit.?.preload_budget_ms);

    try std.testing.expectError(
        error.InvalidKernelJitPreloadBudget,
        parseRunConfig(std.testing.allocator, "{\"inference\":{\"kernel_jit\":{\"preload_budget_ms\":999}}}"),
    );
    try std.testing.expectError(
        error.InvalidKernelJitCacheDir,
        parseRunConfig(std.testing.allocator, "{\"inference\":{\"kernel_jit\":{\"cache_dir\":\"\"}}}"),
    );
}

test "kernel JIT mode precedence is CLI then environment then config" {
    const configured = inference.graph.kernel_jit.Config{ .mode = .shadow, .max_cache_bytes_mb = 256 };
    const from_config = try resolveKernelJitConfig(configured, null, null);
    try std.testing.expectEqual(inference.graph.kernel_jit.Mode.shadow, from_config.mode);

    const from_env = try resolveKernelJitConfig(configured, "on", null);
    try std.testing.expectEqual(inference.graph.kernel_jit.Mode.on, from_env.mode);
    try std.testing.expectEqual(@as(usize, 256), from_env.max_cache_bytes_mb);

    const from_cli = try resolveKernelJitConfig(configured, "on", .required);
    try std.testing.expectEqual(inference.graph.kernel_jit.Mode.required, from_cli.mode);
    const from_cli_over_invalid_env = try resolveKernelJitConfig(configured, "invalid", .required);
    try std.testing.expectEqual(inference.graph.kernel_jit.Mode.required, from_cli_over_invalid_env.mode);

    const defaults = try resolveKernelJitConfig(null, null, null);
    try std.testing.expectEqual(inference.graph.kernel_jit.Mode.off, defaults.mode);
    try std.testing.expectError(error.InvalidArguments, resolveKernelJitConfig(null, "invalid", null));
}

test "process memory budget precedence ignores shadowed invalid sources" {
    try std.testing.expectEqual(
        ProcessMemoryBudgetSource.cli,
        (try resolveProcessMemoryBudgetMib(0, "invalid", "also-invalid", 512)).source,
    );
    try std.testing.expectEqual(
        @as(?usize, 0),
        (try resolveProcessMemoryBudgetMib(0, "invalid", "also-invalid", 512)).value_mib,
    );
    try std.testing.expectEqual(
        @as(?usize, 256),
        (try resolveProcessMemoryBudgetMib(null, "256", "invalid", 512)).value_mib,
    );
    try std.testing.expectEqual(
        @as(?usize, 384),
        (try resolveProcessMemoryBudgetMib(null, null, "384", 512)).value_mib,
    );
    try std.testing.expectEqual(
        @as(?usize, 512),
        (try resolveProcessMemoryBudgetMib(null, null, null, 512)).value_mib,
    );
    try std.testing.expectEqual(
        ProcessMemoryBudgetSource.config,
        (try resolveProcessMemoryBudgetMib(null, null, null, 512)).source,
    );
    try std.testing.expectError(
        error.InvalidArguments,
        resolveProcessMemoryBudgetMib(null, "invalid", null, 512),
    );
}

test "inference run rejects unknown flags instead of silently disabling policy" {
    try std.testing.expectError(
        error.InvalidArguments,
        runServer(std.heap.page_allocator, std.testing.io, &.{ "--kernel-jti-mode", "required" }),
    );
}

test "run max concurrent request parser accepts zero as unlimited" {
    try std.testing.expectEqual(@as(usize, 6), try parseAdmissionLimit("6"));
    try std.testing.expectEqual(@as(usize, 0), try parseAdmissionLimit("0"));
    try std.testing.expectError(error.InvalidCharacter, parseAdmissionLimit("six"));
    try std.testing.expectEqual(@as(u64, 137438953472), try parsePositiveU64("137438953472"));
    try std.testing.expectError(error.InvalidArguments, parsePositiveU64("0"));
}

test "run config preserves per-model GLiNER CUDA precision" {
    const a = std.testing.allocator;
    const parsed = try parseRunConfig(a,
        \\{"inference":{"preload":[{"kind":"extractor","name":"fastino/GLiNER2.5-Decide-1B","backend":"cuda","cuda_precision":"fp32"},{"kind":"extractor","name":"default"}]}}
    );
    defer parsed.deinit();
    const models = try preloadModelsFromConfig(a, parsed.value.inference.preload);
    defer a.free(models);
    try std.testing.expectEqual(.fp32, models[0].cuda_precision.?);
    try std.testing.expect(models[1].cuda_precision == null);
    try std.testing.expect(models[0].a4bRequest() == null);
}

test "standalone resources use shared byte policy and preserve explicit CLI automatic zero" {
    var parsed = try parseRunConfig(std.testing.allocator,
        \\{"resources":{"memory":{"max_bytes":536870912},"inference":{"memory":{"max_host_bytes":123456789,"max_device_bytes":21474836480},"admission":{"max_concurrent_requests":1,"max_work_units":8},"request_limits":{"max_items_per_request":1}}}}
    );
    defer parsed.deinit();
    const policy = parsed.value.resources;
    const merged = try mergedMemoryBudgets(policy.inference.memory, .{ .host = 0, .kv = 1024 }, MemoryBudgetFields.init(.{ .host = true, .kv = true }));
    try std.testing.expectEqual(@as(usize, 0), merged.host_limit_bytes);
    try std.testing.expectEqual(@as(usize, 21474836480), merged.backend_limit_bytes);
    try std.testing.expectEqual(@as(usize, 1024 * 1024 * 1024), merged.kv_limit_bytes);
    try std.testing.expectEqual(@as(u32, 1), policy.inference.admission.max_concurrent_requests);
    try std.testing.expectEqual(@as(?u32, 8), policy.inference.admission.max_work_units);
    try std.testing.expectError(error.InvalidInferenceConfig, parseRunConfig(std.testing.allocator, "{\"resources\":{\"inference\":{\"request_limits\":{\"max_items_per_request\":0}}}}"));
}

test "standalone canonical execution settings share lifetime and batching" {
    const parsed = try parseRunConfig(std.testing.allocator,
        \\{"inference":{"keep_alive":"90s","generation_batching":{"mode":"on","max_step_query_tokens":123}}}
    );
    defer parsed.deinit();
    try std.testing.expectEqual(@as(u64, 90000), try platform.inference_settings.parseKeepAliveMs(parsed.value.inference.keep_alive.?));
    const settings = inference.server.GenerationBatchingConfig.fromSettings(parsed.value.inference.generation_batching.?);
    try std.testing.expectEqual(.on, settings.mode);
    try std.testing.expectEqual(@as(usize, 123), settings.max_step_query_tokens);
    const zero = try parseRunConfig(std.testing.allocator, "{\"inference\":{\"keep_alive\":\"0\"}}");
    defer zero.deinit();
    try std.testing.expectEqual(@as(u64, 0), try platform.inference_settings.parseKeepAliveMs(zero.value.inference.keep_alive.?));
    try std.testing.expectError(error.InvalidInferenceConfig, parseRunConfig(std.testing.allocator, "{\"inference\":{\"keep_alive_ms\":5000}}"));
}

test "run config preserves evictable preload retention" {
    var parsed = try parseRunConfig(std.testing.allocator, "{\"inference\": {\"preload\": [{\"kind\": \"reader\", \"name\": \"ocr\", \"pin\": false}]}}");
    defer parsed.deinit();
    const models = try preloadModelsFromConfig(std.testing.allocator, parsed.value.inference.preload);
    defer std.testing.allocator.free(models);
    try std.testing.expect(!models[0].pin);
}

test "standalone inference publishes configured OpenAI-compatible reader aliases" {
    const allocator = std.testing.allocator;
    const parsed = try parseRunConfig(allocator,
        \\{"readers":{"lighton-quantized":{"provider":"openai","base_url":"http://127.0.0.1:18090/v1","model":"lighton-q4","prompt":"","max_tokens":8192}}}
    );
    defer parsed.deinit();
    const readers = try inference.server.NamedImageReader.collect(allocator, parsed.value.readers.map);
    defer allocator.free(readers);
    try std.testing.expectEqual(@as(usize, 1), readers.len);
    try std.testing.expectEqualStrings("lighton-quantized", readers[0].name);
    try std.testing.expectEqualStrings("lighton-q4", readers[0].config.model.?);
    try std.testing.expectEqualStrings("http://127.0.0.1:18090/v1", readers[0].config.base_url.?);
}
