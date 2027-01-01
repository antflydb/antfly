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

//! Resident Gemmarilla reader shared by the local CLI and generation server.
//! The owner serializes requests and keeps the device backends at stable addresses.
const std = @import("std");
const a = std.heap.c_allocator;
const copy = @import("../pipelines/gemmarilla_span.zig");
const Pool = @import("../pipelines/gemmarilla_candidates.zig").Pool;
const module = @import("../pipelines/gemmarilla.zig");
const native = @import("../ops/native_compute.zig");
const file = @import("../util/c_file.zig");
const ops = @import("../ops/ops.zig");
const tokenizer = @import("inference_tokenizer");
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const Limits = @import("antfly_platform").resource_policy.InferenceRequestLimits;
const run_memory = @import("../runtime/root.zig").tier.memory;
const plan = @import("../models/load_plan.zig");
const common = @import("memorilla_service.zig");
const Cuda = if (@import("build_options").enable_cuda) @import("../ops/cuda/cuda_compute.zig").CudaCompute else void;
pub const Policy = copy.Policy;

const checkpoint = @import("../models/gemmarilla_checkpoint.zig");
const projection = @import("../models/gemmarilla_projection.zig");
const plans = @import("../plan/root.zig");
pub const Weights = struct {
    plan_cache: plans.Cache,
    store: native.WeightStore,
    reader: module.Reader,
    compute: native.NativeCompute,
    gpu: Cuda = undefined,
    cuda: bool,
    cb: ops.ComputeBackend,

    pub fn create(io: std.Io, path: []const u8, cuda: bool) !*Weights {
        return createWithAdapter(io, path, cuda, null, null);
    }

    pub fn createWithAdapter(io: std.Io, path: []const u8, cuda: bool, adapter_path: ?[]const u8, reader_path: ?[]const u8) !*Weights {
        if (adapter_path != null and reader_path != null) return error.InvalidMemorillaConfig;
        const self = try a.create(Weights);
        errdefer a.destroy(self);
        self.cuda = cuda;
        self.plan_cache = .init(a, .fromEnv());
        self.store = .{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
        errdefer self.store.deinitOwned();
        self.reader = blk: {
            const bytes = try file.readFileMax(a, path, 400 * 1024 * 1024);
            defer a.free(bytes);
            if (reader_path) |p| {
                const data = try file.readFileMax(a, p, checkpoint.max_size);
                defer a.free(data);
                break :blk try module.loadWithCheckpoint(a, bytes, data, module.NativeSink{ .store = &self.store });
            }
            const adapter = if (adapter_path) |p| try file.readFileMax(a, p, projection.size) else null;
            defer if (adapter) |data| a.free(data);
            break :blk try module.load(a, bytes, module.NativeSink{ .store = &self.store, .projection = if (adapter) |data| try projection.Adapter.parse(data, @import("../models/memorilla.zig").digest(bytes)) else null });
        };
        self.compute = native.NativeCompute.initWithIo(a, &self.store, null, io);
        errdefer self.compute.deinit();
        if (cuda) {
            if (comptime Cuda == void) return error.CudaNotEnabled;
            self.gpu = try Cuda.init(a);
            errdefer self.gpu.deinit();
            self.gpu.strict_f32_weights = true;
            try self.gpu.resident_weights.ensureUnusedCapacity(a, self.store.resident_weights.count());
            var it = self.store.resident_weights.iterator();
            while (it.next()) |entry| {
                const key = try a.dupe(u8, entry.key_ptr.*);
                errdefer a.free(key);
                try self.gpu.insertWeightFromLoaded(key, entry.value_ptr);
            }
            self.cb = self.gpu.computeBackend();
        } else self.cb = self.compute.computeBackend();
        return self;
    }

    pub fn destroy(self: *Weights) void {
        self.plan_cache.deinit();
        if (self.cuda) if (comptime Cuda != void) self.gpu.deinit();
        self.compute.deinit();
        self.store.deinitOwned();
        a.destroy(self);
    }

    pub fn decodeRows(self: *Weights, decoder: []const u8, ids: []const i64, memory: []const f32, limit: usize) ![]i64 {
        var dec = try Backend.init(decoder, self.cuda);
        defer dec.deinit();
        return decode(&dec, ids, memory, limit, .{ .native_call_policy = .in_process }, null);
    }
};

/// Keep the same decoder and tokenizer across evaluation examples. Each
/// call uses the serving decoder with a new KV pool and no reference tokens.
pub const PooledDecoder = struct {
    backend: Backend,
    tok: tokenizer.Tokenizer,

    pub fn init(path: []const u8, cuda: bool) !PooledDecoder {
        const hf = try @import("../models/tokenizer_loader.zig").loadHuggingFaceTokenizerFromDir(a, path);
        const tok = hf.tokenizer();
        errdefer tok.deinitTokenizer();
        return .{ .tok = tok, .backend = try Backend.init(path, cuda) };
    }

    pub fn deinit(self: *PooledDecoder) void {
        self.backend.deinit();
        self.tok.deinitTokenizer();
    }

    /// Measure two logits without constraining the generated answer. With a
    /// nonempty shared prefix, use a separate prefill with independent KV.
    pub const Comparison = struct {
        prefix: []const i64,
        expected: i64,
        alternative: i64,
        margin: f32 = 0,
    };

    pub fn generate(self: *PooledDecoder, tmp: std.mem.Allocator, ids: []const i64, memory: []const f32, limit: usize, comparison: ?*Comparison) ![]const u8 {
        if (limit == 0 or limit > 512) return error.InvalidMaxTokens;
        const control = Control{ .native_call_policy = .in_process };
        var first = comparison;
        if (comparison) |probe| {
            if (probe.prefix.len != 0) {
                const prefixed = try std.mem.concat(tmp, i64, &.{ ids, probe.prefix });
                defer tmp.free(prefixed);
                const ignored = try decode(&self.backend, prefixed, memory, 1, control, probe);
                a.free(ignored);
                first = null;
            }
        }
        const generated = try decode(&self.backend, ids, memory, limit, control, first);
        defer a.free(generated);
        return decodeAnswer(tmp, self.tok, generated);
    }
};

pub fn decodeAnswer(tmp: std.mem.Allocator, tok: tokenizer.Tokenizer, generated: []const i64) ![]const u8 {
    var answer_ids: [512]i32 = undefined;
    var n: usize = 0;
    for (generated) |id| {
        if (id == 1 or id == 50 or id == 106) break;
        if (n == answer_ids.len or id < 0 or id >= 262144) return error.InvalidAnswerToken;
        answer_ids[n] = @intCast(id);
        n += 1;
    }
    const result = try tok.decodeText(tmp, answer_ids[0..n]);
    return std.mem.trim(u8, result, " \t\r\n");
}

const factory = @import("../architectures/session_factory.zig");
const Backend = struct {
    plan_cache: plans.Cache,
    session: @import("../backends/backends.zig").Session,
    cb: ops.ComputeBackend,

    fn init(path: []const u8, cuda: bool) !Backend {
        var session = if (cuda) try factory.createCudaSession(a, path) else try factory.createNativeSession(a, path);
        errdefer session.close();
        const cb = try factory.getComputeBackend(session, a);
        errdefer cb.deinit();
        if (cuda and cb.kind() != .cuda) return error.ExpectedCudaBackend;
        return .{ .session = session, .cb = cb, .plan_cache = .init(a, .fromEnv()) };
    }

    fn deinit(self: *Backend) void {
        self.plan_cache.deinit();
        self.cb.deinit();
        self.session.close();
    }
};

fn decode(dec: *Backend, ids: []const i64, memory: []const f32, limit: usize, control: Control, first: ?*PooledDecoder.Comparison) ![]i64 {
    const gen = @import("../pipelines/generation.zig");
    const kv = @import("../runtime/root.zig").kv;
    const cfg = factory.getGptConfig(dec.session) orelse return error.NotGptModel;
    if (ids.len + limit > cfg.max_position_embeddings) return error.PromptTooLong;
    const cb = dec.cb;
    var manager = kv.manager.KvManager.init(a);
    defer manager.deinit();
    const kind: kv.pool.BackendKind = if (cb.kind() == .cuda) .cuda else .native;
    const spec = @import("../execution/decoder_storage.zig").requestMetadataPool(@import("../execution/decoder_storage.zig").poolPlan(kind, factory.recommendedKvDTypeForSession(dec.session, kind), &cfg, .{}));
    const pool = try manager.addPool(spec);
    var storage = try kv.storage_runtime.KvStorageRuntime.init(a, spec);
    defer storage.deinit();
    if (kind == .cuda) try cb.provisionKvDeviceWriteHook(&storage);
    var state = gen.NativeDecodeState.initPaged(a, &manager, pool, null);
    state.kv_storage = &storage;
    state.configureForGptConfig(cfg);
    defer state.deinit();
    try state.notePrefill(ids.len);
    const ctx = state.gptDecodeContext(ids.len, ids.len);
    const DecoderPlan = @import("../pipelines/memorilla_generation.zig").DecoderPlan;
    var decoder = try DecoderPlan.init(a, cb, control);
    defer decoder.deinit();
    decoder.plan.begin(plans.key("gemma-memory-prefill", &.{ids.len}));
    var logits = try decoder.finish(try module.prefill(&decoder.backend, a, cfg, ids, memory, &ctx));
    defer a.free(logits);
    if (first) |probe| {
        if (probe.expected < 0 or probe.expected >= logits.len or probe.alternative < 0 or probe.alternative >= logits.len) return error.InvalidAnswerToken;
        probe.margin = logits[@intCast(probe.expected)] - logits[@intCast(probe.alternative)];
        if (!std.math.isFinite(probe.margin)) return error.InvalidLogits;
    }
    var tokens = std.ArrayList(i64).empty;
    errdefer tokens.deinit(a);
    while (true) {
        try control.check();
        for (logits) |value| if (!std.math.isFinite(value)) return error.InvalidLogits;
        const id: i64 = @intCast(std.mem.findMax(f32, logits));
        try tokens.append(a, id);
        if (id == 1 or id == 50 or id == 106 or tokens.items.len == limit) break;
        try state.appendGeneratedToken();
        const total = ids.len + tokens.items.len;
        const context = state.gptDecodeContext(total, 1);
        const next = try decoder.step(cfg, &.{id}, total, &context);
        a.free(logits);
        logits = next;
    }
    return tokens.toOwnedSlice(a);
}

const Prompt = struct { system: []const u8, suffix: []const u8, max_new_tokens: usize, max_length: usize };
pub const Request = struct { question: []const u8, documents: []const []const u8 };
pub const Result = struct {
    answer: []const u8,
    reader: ?[]const u8 = null,
    prompt_ids: ?[]const i64 = null,
    generated_ids: ?[]const i64 = null,
    evidence: ?copy.Evidence,
};
const Processor = tokenizer.sentencepiece.Processor;

fn encode(sp: *Processor, enc: *Backend, texts: []const []const u8, limits: Limits, control: Control, admission: ?Admission) ![]f32 {
    const cfg = factory.getEmbeddingGemma2Config(enc.session).?;
    const cb = enc.cb;
    const rows = try a.alloc(f32, 768 * texts.len);
    errdefer a.free(rows);
    for (texts, 0..) |text, index| {
        try control.check();
        const prefix = if (index == 0) "task: search result | query: " else "title: none | text: ";
        const rendered = try std.mem.concat(a, u8, &.{ prefix, text });
        defer a.free(rendered);
        var tokens = try sp.tokenizer().encodeForModel(a, rendered, 8193);
        defer tokens.deinit();
        const n = std.mem.indexOfScalar(i32, tokens.attention_mask, 0) orelse return error.EmbeddingInputTooLong;
        try common.validateInputTokenLimit(limits, n);
        var lease = if (admission) |owner| try owner.scratch(cb.kind() == .cuda, try text_admission.textEncoderWorkspace(n), 0) else null;
        defer if (lease) |*held| held.release();
        const ids = try a.alloc(i64, n);
        defer a.free(ids);
        for (ids, tokens.ids[0..n]) |*dst, id| dst.* = id;
        const mask = try a.alloc(i64, n);
        defer a.free(mask);
        @memset(mask, 1);
        const vector = try @import("../pipelines/embedding_gemma2.zig").preparedTextOnPlan(&cb, a, cfg, ids, mask, 768, &enc.plan_cache);
        defer a.free(vector);
        for (rows[index * 768 ..][0..768], vector) |*dst, v| dst.* = @floatCast(@as(f16, @floatCast(v)));
    }
    return rows;
}

pub const Config = struct {
    encoder: []const u8,
    cuda: bool,
    head: ?[]const u8 = null,
    policy: Policy = .learned,
    generation: ?struct {
        weights: []const u8,
        adapter: ?[]const u8 = null,
        reader_checkpoint: ?[]const u8 = null,
        decoder: []const u8,
        prompts: []const u8,
        task: []const u8,
    } = null,
};

/// Include both tokenizers and the reader's expanded F32 weights in the
/// same admission as the native encoder/decoder. The host retains the reader
/// tensors after uploading them. Free staging space once loading succeeds.
pub fn loadPlan(config: Config) !plan.ModelLoadAdmissionPlan {
    const generation = config.generation orelse return error.MissingDecoder;
    const backend: @import("../backends/backends.zig").BackendRuntime = .{ .backend = if (config.cuda) .cuda else .native };
    var total = plan.ModelLoadAdmissionPlan{ .peak = .{}, .resident = .{} };
    for ([_][]const u8{ config.encoder, generation.decoder }, 0..) |dir, i| {
        var man = try @import("../models/manifest.zig").loadFromDir(a, dir);
        defer man.deinit();
        const model = try plan.estimateModelLoadAdmission(dir, man, backend, null, false);
        const tok = try plan.tokenizerLoadAdmissionPlan(a, dir, &man, if (i == 0) .sentencepiece else .huggingface);
        total.peak = try (try total.peak.merge(model.peak)).merge(tok.peak);
        total.resident = try (try total.resident.merge(model.resident)).merge(tok.resident);
    }
    const bytes = try file.fileSize(a, generation.weights);
    if (bytes > 400 * 1024 * 1024) return error.ResourceLimitExceeded;
    const head_bytes = if (config.head) |dir| blk: {
        const path = try std.fs.path.join(a, &.{ dir, "span-head.safetensors" });
        defer a.free(path);
        break :blk try file.fileSize(a, path);
    } else 0;
    if (head_bytes > 40 * 1024 * 1024) return error.ResourceLimitExceeded;
    const expanded: usize = @intCast(2 * (bytes + head_bytes));
    const retained = run_memory.AdmissionAmounts{ .host_weight_bytes = expanded, .backend_weight_bytes = if (config.cuda) expanded else 0 };
    total.resident = try total.resident.merge(retained);
    total.peak = try (try total.peak.merge(retained)).merge(.{ .host_scratch_bytes = @intCast(bytes + head_bytes + @as(usize, if (generation.reader_checkpoint != null) checkpoint.max_size else if (generation.adapter != null) projection.size else 0)) });
    return total;
}

const text_admission = @import("../execution/embedding_gemma2_admission.zig");

pub const Admission = struct {
    manager: *@import("model_manager.zig").ModelManager,
    limits: run_memory.Limits,

    fn scratch(self: Admission, cuda: bool, work: usize, host: usize) !run_memory.AdmissionLease {
        return self.manager.acquireRunResourceAmounts(if (cuda) .gpu else .cpu, self.limits, if (cuda)
            .{ .host_scratch_bytes = host, .backend_scratch_bytes = work }
        else
            .{ .host_scratch_bytes = try std.math.add(usize, host, work) });
    }

    fn acquire(self: Admission, dec: *Backend, tokens: usize, limit: usize) !run_memory.AdmissionLease {
        const config = factory.getGptConfig(dec.session) orelse return error.NotGptModel;
        const cuda = dec.cb.kind() == .cuda;
        const kind: @import("../runtime/root.zig").kv.pool.BackendKind = if (cuda) .cuda else .native;
        const estimate = try run_memory.estimateGptGeneration(kind, factory.recommendedKvDTypeForSession(dec.session, kind), config, tokens, limit, tokens);
        return self.manager.acquireRunResourceAmounts(if (cuda) .gpu else .cpu, self.limits, try run_memory.AdmissionAmounts.fromEstimate(estimate));
    }
};

pub const Service = struct {
    arena: std.heap.ArenaAllocator,
    enc: Backend,
    sp: Processor,
    loaded: ?copy.Loaded = null,
    policy: Policy,
    qa: ?struct { weights: *Weights, tok: tokenizer.Tokenizer, prompt: Prompt, dec: Backend } = null,

    pub fn create(io: std.Io, config: Config) !*Service {
        if (config.generation == null and (config.head == null or config.policy != .verified)) return error.MissingSpanHead;
        return init(io, config);
    }

    /// Dev-only extraction without a decoder or a previously fitted verifier.
    pub fn createSpanTrainer(io: std.Io, encoder: []const u8, head: []const u8) !*Service {
        return init(io, .{ .encoder = encoder, .cuda = true, .head = head });
    }

    pub fn trainingVectors(self: *Service, tmp: std.mem.Allocator, texts: []const []const u8) ![]f32 {
        const vectors = try encode(&self.sp, &self.enc, texts, .{}, .{ .native_call_policy = .in_process }, null);
        defer a.free(vectors);
        return tmp.dupe(f32, vectors);
    }

    fn init(io: std.Io, config: Config) !*Service {
        const self = try a.create(Service);
        errdefer a.destroy(self);
        self.arena = std.heap.ArenaAllocator.init(a);
        errdefer self.arena.deinit();
        const alloc = self.arena.allocator();
        self.policy = config.policy;
        self.qa = null;
        self.loaded = null;
        if (config.generation) |opts| {
            const json = try file.readFileMax(a, opts.prompts, 64 * 1024);
            defer a.free(json);
            const tasks = try std.json.parseFromSliceLeaky(std.json.Value, alloc, json, .{ .allocate = .alloc_always });
            if (tasks != .object) return error.InvalidPrompts;
            const prompt = try std.json.parseFromValueLeaky(Prompt, alloc, tasks.object.get(opts.task) orelse return error.UnknownTask, .{});
            if (prompt.max_new_tokens == 0 or prompt.max_new_tokens > 512 or prompt.max_length > 8192) return error.InvalidPrompts;
            const weights = try Weights.createWithAdapter(io, opts.weights, config.cuda, opts.adapter, opts.reader_checkpoint);
            errdefer weights.destroy();
            if (weights.reader == .qwen) return error.ExpectedGemmarilla;
            if (config.policy == .gain and (weights.reader != .general or opts.adapter != null or opts.reader_checkpoint != null)) return error.GainRequiresGeneralReader;
            const hf = try @import("model_manager.zig").loadHuggingFaceTokenizerFromDir(a, opts.decoder);
            const tok = hf.tokenizer();
            errdefer tok.deinitTokenizer();
            self.qa = .{ .weights = weights, .tok = tok, .prompt = prompt, .dec = try Backend.init(opts.decoder, config.cuda) };
        }
        errdefer self.releaseDecoder();
        const sp_path = try std.fs.path.join(a, &.{ config.encoder, "tokenizer.model" });
        defer a.free(sp_path);
        self.sp = try Processor.initFromPath(a, sp_path);
        errdefer self.sp.deinit();
        const info = self.sp.modelInfo();
        if (info.bos_id != 2 or info.eos_id != 1 or info.vocabulary_size != 262144) return error.WrongEncoderTokenizer;
        self.enc = try Backend.init(config.encoder, config.cuda);
        errdefer self.enc.deinit();
        if (factory.getEmbeddingGemma2Config(self.enc.session) == null) return error.ExpectedEmbeddingGemma2;
        if (config.head) |path| {
            self.loaded = try copy.Loaded.load(alloc, path, config.policy);
            errdefer self.loaded.?.deinit();
            try self.loaded.?.prepare(a, &self.enc.cb);
        }
        return self;
    }

    fn releaseDecoder(self: *Service) void {
        if (self.qa) |*qa| {
            qa.dec.deinit();
            qa.tok.deinitTokenizer();
            qa.weights.destroy();
        }
    }

    pub fn destroy(self: *Service) void {
        if (self.loaded) |*head| head.deinit();
        self.enc.deinit();
        self.sp.deinit();
        self.releaseDecoder();
        self.arena.deinit();
        a.destroy(self);
    }

    /// Result slices borrow the request arena. Detach all cancellation state before reuse.
    pub fn infer(self: *Service, io: std.Io, tmp: std.mem.Allocator, request: Request, max_tokens: ?usize, limits: Limits, control: Control, admission: ?Admission) !Result {
        return self.inferImpl(io, tmp, request, max_tokens, limits, control, admission, if (self.loaded) |*h| h else null, null, null);
    }

    /// Run one arm of the dev evaluator without swapping service-owned state.
    /// Both readers share the frozen encoder, span head and decoder, never KV.
    pub fn inferForEvaluation(self: *Service, io: std.Io, tmp: std.mem.Allocator, request: Request, limit: usize, weights: *Weights, hybrid: bool) !Result {
        if (self.qa == null or self.loaded == null or self.policy != .learned or weights.reader != self.qa.?.weights.reader) return error.InvalidMemorillaConfig;
        return self.inferImpl(io, tmp, request, limit, .{}, .{ .io = io, .native_call_policy = .in_process }, null, if (hybrid) &self.loaded.? else null, weights, null);
    }

    /// Capture proposals from the same forward pass used for extraction.
    pub fn evaluateSpan(self: *Service, io: std.Io, tmp: std.mem.Allocator, request: Request, pool: ?*Pool) !Result {
        if (self.qa != null or self.loaded == null) return error.InvalidMemorillaConfig;
        return self.inferImpl(io, tmp, request, null, .{}, .{ .io = io, .native_call_policy = .in_process }, null, &self.loaded.?, null, pool);
    }

    fn inferImpl(self: *Service, io: std.Io, tmp: std.mem.Allocator, request: Request, max_tokens: ?usize, limits: Limits, control: Control, admission: ?Admission, span_head: ?*const copy.Loaded, reader_override: ?*Weights, pool: ?*Pool) !Result {
        try control.check();
        const limit = if (self.qa) |qa| @min(max_tokens orelse qa.prompt.max_new_tokens, qa.prompt.max_new_tokens) else 1;
        if (limit == 0) return error.InvalidMaxTokens;
        try common.validateRequestLimits(limits, request.documents.len, limit);
        self.enc.cb.execution_control = control;
        defer self.enc.cb.execution_control = null;
        const policy = self.policy;
        const question = std.mem.trim(u8, request.question, " \r\n\t");
        if (question.len == 0 or std.mem.indexOf(u8, question, "<|") != null or std.mem.indexOf(u8, question, "|>") != null) return error.InvalidQuestion;
        if (request.documents.len == 0) return error.MissingDocument;
        if (request.documents.len > 4096) return error.InvalidMemorillaInput;
        for (request.documents) |doc| if (doc.len == 0) return error.InvalidMemorillaInput;
        const texts = try std.mem.concat(tmp, []const u8, &.{ &.{question}, request.documents });
        // Keep the vectors, source maps and decoded response admitted while
        // encoder, span head, pooled reader and decoder take turns using scratch.
        const cuda = self.enc.cb.kind() == .cuda;
        const vector_bytes = texts.len * 768 * @sizeOf(f32);
        var retained = if (admission) |owner| try owner.scratch(cuda, 0, 16 * 1024 * 1024 + vector_bytes) else null;
        defer if (retained) |*held| held.release();
        const timing = if (pool) |p| p.timing else null;
        var last: std.Io.Timestamp = if (timing != null) std.Io.Clock.awake.now(io) else undefined;
        const vectors = try encode(&self.sp, &self.enc, texts, limits, control, admission);
        if (timing) |t| t.encoding_ms = @import("../pipelines/gemmarilla_candidates.zig").Timing.lap(io, &last);
        defer a.free(vectors);
        const evidence = if (span_head) |h| blk: {
            // Selection sees at most two 512-token passages. Re-encoding
            // adds up to 256 question tokens and the two framing tokens.
            const rows = @as(usize, 512) * @min(2, request.documents.len);
            const features = rows * h.spec.width * @sizeOf(f32);
            const head = @import("../pipelines/memorilla_span.zig").Head.forwardBytes(h.spec, rows);
            var span_lease = if (admission) |owner| try owner.scratch(cuda, @max(head, try text_admission.textEncoderWorkspace(770)), features) else null;
            defer if (span_lease) |*held| held.release();
            const cfg = factory.getEmbeddingGemma2Config(self.enc.session).?;
            break :blk try copy.select(tmp, io, &self.enc.plan_cache, h, &self.sp, &self.enc.cb, cfg, texts, vectors, pool);
        } else null;
        const qa = if (self.qa) |*q| q else {
            const ev = evidence.?;
            return .{ .answer = if (ev.open) ev.span_text else "UNKNOWN", .evidence = ev };
        };
        const weights = reader_override orelse qa.weights;
        const reader = @tagName(weights.reader);
        const tok = qa.tok;
        const prompt = qa.prompt;
        if (policy == .required and !evidence.?.open) {
            return .{ .reader = reader, .prompt_ids = &.{}, .generated_ids = &.{}, .answer = "UNKNOWN", .evidence = evidence };
        }
        const markers: [16][9]u8 = @splat("<|image|>".*);
        const system = try std.mem.concat(tmp, u8, &.{
            "<bos><|turn>system\n", prompt.system, "\nMemory", std.mem.asBytes(&markers), "Memory<turn|>\n<|turn>user\n",
        });
        const user = try std.mem.concat(tmp, u8, &.{ question, prompt.suffix, "<turn|>\n<|turn>model\n" });
        // Keep the sampled IDs verbatim, including their per-layer identities.
        // A closed gate follows precisely the original soft prompt path.
        const encoded = if (evidence != null and evidence.?.open) blk: {
            const record = evidence.?;
            // An excerpt is a continuation inside the user turn. Whole-string
            // decoding strips the first metaspace, which would reject an exact
            // match whenever the window starts with a word boundary.
            var literal: std.ArrayList(u8) = .empty;
            for (record.window_ids) |id| try literal.appendSlice(tmp, try tok.decodeToken(tmp, id, false));
            if (!std.mem.eql(u8, literal.items, record.window_text)) return error.EvidenceTokenizerMismatch;
            const left = try tok.encode(tmp, try std.mem.concat(tmp, u8, &.{ system, "Source excerpt:\n" }));
            const right = try tok.encode(tmp, try std.mem.concat(tmp, u8, &.{ "\n\n", user }));
            break :blk try std.mem.concat(tmp, i32, &.{ left, record.window_ids, right });
        } else try tok.encode(tmp, try std.mem.concat(tmp, u8, &.{ system, user }));
        if (encoded.len > prompt.max_length) return error.PromptTooLong;
        try common.validateInputTokenLimit(limits, encoded.len);
        weights.compute.io = io;
        defer weights.compute.io = null;
        weights.cb.execution_control = control;
        defer weights.cb.execution_control = null;
        qa.dec.cb.execution_control = control;
        defer qa.dec.cb.execution_control = null;
        const ids = try tmp.alloc(i64, encoded.len);
        for (ids, encoded) |*dst, id| dst.* = id;
        const memory = blk: {
            // Same attention workspace bound as the released Qwen reader,
            // with the Gemmarilla embedding width and actual passage count.
            const workspace = 128 * 1024 * 1024 + request.documents.len * 768 * 16 * @sizeOf(f32);
            var pooled = if (admission) |owner| try owner.scratch(cuda, workspace, 0) else null;
            defer if (pooled) |*held| held.release();
            break :blk try weights.reader.read(&weights.plan_cache, &weights.cb, a, vectors[768..], vectors[0..768]);
        };
        defer a.free(memory);
        var lease = if (admission) |owner| try owner.acquire(&qa.dec, encoded.len, limit) else null;
        defer if (lease) |*held| held.release();
        const generated = try decode(&qa.dec, ids, memory, limit, control, null);
        defer a.free(generated);
        const trimmed = try decodeAnswer(tmp, tok, generated);
        const reject = policy == .required and !copy.supported(evidence.?.window_text, trimmed);
        return .{ .reader = reader, .prompt_ids = ids, .generated_ids = try tmp.dupe(i64, generated), .answer = if (reject) "UNKNOWN" else trimmed, .evidence = evidence };
    }
};

test "Gemmarilla CUDA extraction runs pooled and token attention on successive passages" {
    const built = @import("../architectures/built.zig");
    try built.skipUnless(.gpt);
    try built.skipUnless(.embedding_gemma2);
    if (!@import("build_options").enable_cuda) return error.SkipZigTest;
    const env = @import("antfly_platform").env;
    const encoder = env.getenv("ANTFLY_TEST_GEMMARILLA_ENCODER") orelse return error.SkipZigTest;
    const head = env.getenv("ANTFLY_TEST_GEMMARILLA_SPAN") orelse return error.SkipZigTest;
    const svc = try Service.createSpanTrainer(std.testing.io, encoder, head);
    defer svc.destroy();
    for ([_][]const u8{ "The city is Paris.", "The city is London." }) |passage| {
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const result = try svc.evaluateSpan(std.testing.io, arena.allocator(), .{
            .question = "What is the city?",
            .documents = &.{passage},
        }, null);
        const ev = result.evidence.?;
        try std.testing.expectEqualStrings(passage, ev.window_text);
        try std.testing.expect(std.math.isFinite(ev.margin));
    }
}
