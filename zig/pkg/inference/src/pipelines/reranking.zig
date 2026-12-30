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

// Reranking pipeline: cross-encoder scoring of query-document pairs.
//
// Accepts a query and list of documents, returns relevance scores.
// Uses [CLS] query [SEP] document [SEP] tokenization for cross-encoders.

const text_inputs = @import("../execution/text_inputs.zig");
const std = @import("std");
const backends = @import("../backends/backends.zig");
const tokenizer_mod = @import("inference_tokenizer");
const Tokenizer = tokenizer_mod.Tokenizer;
const Tensor = backends.Tensor;
const runtime = @import("../runtime/root.zig");
const session_mod = @import("../backends/session.zig");
const qwen3vl_reranker = @import("../architectures/qwen3vl_reranker.zig");

pub const ScoringMode = enum {
    cross_encoder,
    late_interaction,
    /// Conditional-generation rerankers whose binary relevance head is built
    /// from the final active token rather than a CLS classifier position.
    generative_yes_no,
};

pub const SingleTextEncoding = enum {
    encoder,
    generation,
};

pub const RerankingConfig = struct {
    max_length: usize = 512,
    batch_size: usize = 32,
    /// Cross-encoder forwards hold at most this many padded tokens (rows
    /// times the chunk's sequence width), with at most `batch_size` rows.
    /// 0 bounds rows by `batch_size` alone.
    max_batch_tokens: usize = 0,
    mode: ScoringMode = .cross_encoder,
    single_text_encoding: SingleTextEncoding = .encoder,
    add_bos_token: bool = false,
    generative_prompt_profile: qwen3vl_reranker.PromptProfile = .qwen3_vl,
    /// An empty instruction selects the model-family default from the pinned
    /// Qwen prompt profile.
    generative_instruction: []const u8 = "",
    max_prompt_bytes: usize = qwen3vl_reranker.default_max_prompt_bytes,
    /// Dynamic text encoders should execute only through the longest active
    /// pair in the batch rather than paying for max_length padding.
    trim_padding_to_batch_max: bool = true,
    distributed: runtime.distributed.Config = .{},
};

pub const RankedResult = struct {
    index: usize,
    score: f32,
};

/// Tokenized reranking inputs shared by admission, usage accounting, and
/// execution. Preparing once prevents large candidate sets from paying the
/// tokenizer cost two or three times before the model runs.
pub const PreparedRerankInputs = struct {
    allocator: std.mem.Allocator,
    mode: ScoringMode,
    items: []tokenizer_mod.EncodeResult,
    query: ?tokenizer_mod.EncodeResult = null,
    owner_session_ptr: *anyopaque,
    owner_session_vtable: *const backends.Session.VTable,
    owner_tokenizer_ptr: *anyopaque,
    owner_tokenizer_vtable: *const Tokenizer.VTable,
    max_length: usize,
    batch_size: usize,
    max_batch_tokens: usize = 0,
    single_text_encoding: SingleTextEncoding,
    add_bos_token: bool,
    trim_padding_to_batch_max: bool,
    preprocess_permit: ?session_mod.RunPermit = null,
    cross_permit: ?session_mod.RunPermit = null,
    generative_permit: ?session_mod.RunPermit = null,
    late_query_permit: ?session_mod.RunPermit = null,
    late_document_permit: ?session_mod.RunPermit = null,
    generative_prompt_profile: qwen3vl_reranker.PromptProfile,
    generative_instruction_hash: u64,
    max_prompt_bytes: usize,
    max_input_tokens_per_item: usize = 0,
    prompt_tokens: usize = 0,

    pub fn deinit(self: *@This()) void {
        if (self.preprocess_permit) |*permit| permit.deinit();
        if (self.cross_permit) |*permit| permit.deinit();
        if (self.generative_permit) |*permit| permit.deinit();
        if (self.late_query_permit) |*permit| permit.deinit();
        if (self.late_document_permit) |*permit| permit.deinit();
        for (self.items) |*item| item.deinit();
        self.allocator.free(self.items);
        if (self.query) |*query| query.deinit();
        self.* = undefined;
    }
};

/// Caller-owned evidence captured only by the offline qualification CLI. The
/// production serving path leaves this null, so prompt/token/logit capture adds
/// no allocations or synchronization to ordinary reranking requests.
pub const GenerativeQualificationTrace = struct {
    pub const Pair = struct {
        rendered_prompt: []u8,
        token_ids: []i32,
    };

    allocator: std.mem.Allocator,
    pairs: std.ArrayListUnmanaged(Pair) = .empty,
    raw_logits: std.ArrayListUnmanaged(f32) = .empty,

    pub fn init(allocator: std.mem.Allocator) GenerativeQualificationTrace {
        return .{ .allocator = allocator };
    }

    pub fn deinit(self: *GenerativeQualificationTrace) void {
        for (self.pairs.items) |pair| {
            self.allocator.free(pair.rendered_prompt);
            self.allocator.free(pair.token_ids);
        }
        self.pairs.deinit(self.allocator);
        self.raw_logits.deinit(self.allocator);
        self.* = undefined;
    }

    fn appendPair(self: *GenerativeQualificationTrace, prompt: []const u8, token_ids: []const i32) !void {
        const prompt_copy = try self.allocator.dupe(u8, prompt);
        errdefer self.allocator.free(prompt_copy);
        const ids_copy = try self.allocator.dupe(i32, token_ids);
        errdefer self.allocator.free(ids_copy);
        try self.pairs.append(self.allocator, .{
            .rendered_prompt = prompt_copy,
            .token_ids = ids_copy,
        });
    }
};

/// Compatibility alias while callers migrate to the package-wide contract.
pub const ExecutionControl = @import("../execution_control.zig").InferenceExecutionControl;

pub const RerankingPipeline = struct {
    batch_dispatch: ?@import("../execution/tensor_dispatch.zig").Dispatch = null,
    allocator: std.mem.Allocator,
    session: backends.Session,
    tok: Tokenizer,
    config: RerankingConfig,
    /// Optional caller-owned gate for stateful backend execution. Tokenization
    /// remains parallel; only the session forward pass is serialized.
    execution_lock: ?*std.atomic.Mutex = null,
    generative_qualification_trace: ?*GenerativeQualificationTrace = null,
    execution_control: ?ExecutionControl = null,

    pub fn init(
        allocator: std.mem.Allocator,
        session: backends.Session,
        tok: Tokenizer,
        config: RerankingConfig,
    ) RerankingPipeline {
        return .{
            .allocator = allocator,
            .session = session,
            .tok = tok,
            .config = config,
        };
    }

    pub fn usesDistributedGpuHosted(self: *const RerankingPipeline) bool {
        return self.config.distributed.enabled and
            self.config.distributed.world_size > 1 and
            self.session.backend().usesGpuHostedSession();
    }

    pub fn usesTensorParallelGpuHosted(self: *const RerankingPipeline) bool {
        return self.usesDistributedGpuHosted() and self.config.distributed.mode == .tensor_parallel;
    }

    /// Score query-document pairs using the configured reranker mode.
    /// Returns scores in the same order as documents.
    pub fn rerank(self: *RerankingPipeline, query: []const u8, documents: []const []const u8) ![]f32 {
        try self.checkExecution();
        if (documents.len == 0) return try self.allocator.alloc(f32, 0);
        var prepared = try self.prepareInputs(query, documents);
        defer prepared.deinit();
        return try self.rerankPrepared(&prepared);
    }

    pub fn prepareInputs(self: *RerankingPipeline, query: []const u8, documents: []const []const u8) !PreparedRerankInputs {
        return self.prepareInputsInternal(query, documents, true);
    }

    fn prepareInputsInternal(self: *RerankingPipeline, query: []const u8, documents: []const []const u8, admit: bool) !PreparedRerankInputs {
        if (self.config.mode == .generative_yes_no and
            (self.config.max_length < qwen3vl_reranker.protectedAssistantSuffixTokens(self.config.generative_prompt_profile) or
                self.config.batch_size == 0))
        {
            return error.InvalidRerankerConfiguration;
        }
        var preprocess_permit: ?session_mod.RunPermit = null;
        var cross_permit: ?session_mod.RunPermit = null;
        var generative_permit: ?session_mod.RunPermit = null;
        var late_query_permit: ?session_mod.RunPermit = null;
        var late_document_permit: ?session_mod.RunPermit = null;
        errdefer {
            if (preprocess_permit) |*permit| permit.deinit();
            if (cross_permit) |*permit| permit.deinit();
            if (generative_permit) |*permit| permit.deinit();
            if (late_query_permit) |*permit| permit.deinit();
            if (late_document_permit) |*permit| permit.deinit();
        }
        if (admit and documents.len != 0) {
            const preprocess_rows = switch (self.config.mode) {
                .cross_encoder, .generative_yes_no => documents.len,
                .late_interaction => std.math.add(usize, documents.len, 1) catch
                    return error.ResourceLimitExceeded,
            };
            const preprocess_tokens = std.math.mul(usize, preprocess_rows, self.config.max_length) catch
                return error.ResourceLimitExceeded;
            preprocess_permit = try self.session.admitHostPreprocess(
                std.math.mul(usize, preprocess_tokens, 32) catch
                    return error.ResourceLimitExceeded,
            );
        }
        const items = try self.allocator.alloc(tokenizer_mod.EncodeResult, documents.len);
        var initialized: usize = 0;
        errdefer {
            for (items[0..initialized]) |*item| item.deinit();
            self.allocator.free(items);
        }
        var prepared = PreparedRerankInputs{
            .allocator = self.allocator,
            .mode = self.config.mode,
            .items = items,
            .owner_session_ptr = self.session.ptr,
            .owner_session_vtable = self.session.vtable,
            .owner_tokenizer_ptr = self.tok.ptr,
            .owner_tokenizer_vtable = self.tok.vtable,
            .max_length = self.config.max_length,
            .batch_size = self.config.batch_size,
            .max_batch_tokens = self.config.max_batch_tokens,
            .single_text_encoding = self.config.single_text_encoding,
            .add_bos_token = self.config.add_bos_token,
            .trim_padding_to_batch_max = self.config.trim_padding_to_batch_max,
            .preprocess_permit = preprocess_permit,
            .cross_permit = cross_permit,
            .generative_permit = generative_permit,
            .late_query_permit = late_query_permit,
            .late_document_permit = late_document_permit,
            .generative_prompt_profile = self.config.generative_prompt_profile,
            .generative_instruction_hash = std.hash.Wyhash.hash(0, self.config.generative_instruction),
            .max_prompt_bytes = self.config.max_prompt_bytes,
        };
        preprocess_permit = null;
        cross_permit = null;
        generative_permit = null;
        late_query_permit = null;
        late_document_permit = null;
        errdefer {
            if (prepared.preprocess_permit) |*permit| permit.deinit();
            if (prepared.cross_permit) |*permit| permit.deinit();
            if (prepared.generative_permit) |*permit| permit.deinit();
            if (prepared.late_query_permit) |*permit| permit.deinit();
            if (prepared.late_document_permit) |*permit| permit.deinit();
            if (prepared.query) |*encoded| encoded.deinit();
        }
        switch (self.config.mode) {
            .cross_encoder => for (documents, 0..) |document, index| {
                if ((index & 7) == 0) try self.checkExecution();
                items[index] = try self.tok.encodeForPair(self.allocator, query, document, self.config.max_length);
                initialized += 1;
                const active = activeTokenLength(items[index].attention_mask);
                prepared.max_input_tokens_per_item = @max(prepared.max_input_tokens_per_item, active);
                prepared.prompt_tokens = std.math.add(usize, prepared.prompt_tokens, active) catch return error.ResourceLimitExceeded;
            },
            .generative_yes_no => for (documents, 0..) |document, index| {
                if ((index & 7) == 0) try self.checkExecution();
                items[index] = try self.encodeGenerativeYesNoPair(query, document);
                initialized += 1;
                const active = activeTokenLength(items[index].attention_mask);
                prepared.max_input_tokens_per_item = @max(prepared.max_input_tokens_per_item, active);
                prepared.prompt_tokens = std.math.add(usize, prepared.prompt_tokens, active) catch return error.ResourceLimitExceeded;
            },
            .late_interaction => {
                try self.checkExecution();
                prepared.query = try self.encodeSingleText(query);
                const query_tokens = activeTokenLength(prepared.query.?.attention_mask);
                for (documents, 0..) |document, index| {
                    if ((index & 7) == 0) try self.checkExecution();
                    items[index] = try self.encodeSingleText(document);
                    initialized += 1;
                    const document_tokens = activeTokenLength(items[index].attention_mask);
                    prepared.max_input_tokens_per_item = @max(prepared.max_input_tokens_per_item, @max(query_tokens, document_tokens));
                    prepared.prompt_tokens = std.math.add(usize, prepared.prompt_tokens, query_tokens) catch return error.ResourceLimitExceeded;
                    prepared.prompt_tokens = std.math.add(usize, prepared.prompt_tokens, document_tokens) catch return error.ResourceLimitExceeded;
                }
            },
        }
        try self.checkExecution();
        if (admit and documents.len != 0) switch (self.config.mode) {
            .cross_encoder => {
                const fixed_len = hasFixedTextSequenceLength(self.session.inputInfo());
                const effective_len = if (self.config.trim_padding_to_batch_max and !fixed_len)
                    @max(@as(usize, 1), prepared.max_input_tokens_per_item)
                else
                    self.config.max_length;
                prepared.cross_permit = try self.admitTextRun(
                    @min(documents.len, self.crossEncoderChunkRows(prepared.max_input_tokens_per_item)),
                    effective_len,
                );
            },
            .generative_yes_no => {
                prepared.generative_permit = try self.admitTextRun(
                    @min(documents.len, self.config.batch_size),
                    @max(@as(usize, 1), prepared.max_input_tokens_per_item),
                );
            },
            .late_interaction => {
                const query_len = activeTokenLength(prepared.query.?.attention_mask);
                var document_len: usize = 1;
                for (prepared.items) |item| {
                    document_len = @max(document_len, activeTokenLength(item.attention_mask));
                }
                const fixed_len = hasFixedTextSequenceLength(self.session.inputInfo());
                const effective_query_len = if (self.config.trim_padding_to_batch_max and !fixed_len)
                    @max(@as(usize, 1), query_len)
                else
                    self.config.max_length;
                const effective_document_len = if (self.config.trim_padding_to_batch_max and !fixed_len)
                    document_len
                else
                    self.config.max_length;
                prepared.late_query_permit = try self.admitTextRun(1, effective_query_len);
                prepared.late_document_permit = try self.admitTextRun(
                    @min(documents.len, @max(@as(usize, 1), self.config.batch_size)),
                    effective_document_len,
                );
            },
        };
        return prepared;
    }

    pub fn rerankPrepared(self: *RerankingPipeline, prepared: *PreparedRerankInputs) ![]f32 {
        if (prepared.owner_session_ptr != self.session.ptr or
            prepared.owner_session_vtable != self.session.vtable or
            prepared.owner_tokenizer_ptr != self.tok.ptr or
            prepared.owner_tokenizer_vtable != self.tok.vtable or
            prepared.mode != self.config.mode or
            prepared.max_length != self.config.max_length or
            prepared.batch_size != self.config.batch_size or
            prepared.max_batch_tokens != self.config.max_batch_tokens or
            prepared.single_text_encoding != self.config.single_text_encoding or
            prepared.add_bos_token != self.config.add_bos_token or
            prepared.trim_padding_to_batch_max != self.config.trim_padding_to_batch_max or
            prepared.generative_prompt_profile != self.config.generative_prompt_profile or
            prepared.generative_instruction_hash != std.hash.Wyhash.hash(0, self.config.generative_instruction) or
            prepared.max_prompt_bytes != self.config.max_prompt_bytes)
            return error.InvalidPreparedRerankInputs;
        if (prepared.items.len == 0) return try self.allocator.alloc(f32, 0);
        const scores = try switch (self.config.mode) {
            .cross_encoder => self.rerankCrossEncoderPrepared(
                prepared.items,
                if (prepared.cross_permit) |*permit| permit else return error.InvalidPreparedRerankInputs,
            ),
            .generative_yes_no => self.rerankGenerativeYesNoPrepared(
                prepared.items,
                if (prepared.generative_permit) |*permit| permit else return error.InvalidPreparedRerankInputs,
            ),
            .late_interaction => self.rerankLateInteractionPrepared(
                prepared.query orelse return error.InvalidPreparedRerankInputs,
                prepared.items,
                if (prepared.late_query_permit) |*permit| permit else return error.InvalidPreparedRerankInputs,
                if (prepared.late_document_permit) |*permit| permit else return error.InvalidPreparedRerankInputs,
            ),
        };
        errdefer self.allocator.free(scores);
        try self.checkExecution();
        return scores;
    }

    /// Returns the largest exact non-padding token footprint for a scored
    /// query/document item using the same encoding mode as `rerank`.
    pub fn maxInputTokensPerItem(
        self: *RerankingPipeline,
        query: []const u8,
        documents: []const []const u8,
    ) !usize {
        var prepared = try self.prepareInputsInternal(query, documents, false);
        defer prepared.deinit();
        return prepared.max_input_tokens_per_item;
    }

    fn encodeGenerativeYesNoPair(
        self: *RerankingPipeline,
        query: []const u8,
        document: []const u8,
    ) !tokenizer_mod.EncodeResult {
        const alloc = self.allocator;
        const prompt = try qwen3vl_reranker.renderTextPromptForProfileAlloc(
            alloc,
            self.config.generative_prompt_profile,
            self.config.generative_instruction,
            query,
            document,
            self.config.max_prompt_bytes,
        );
        defer alloc.free(prompt);
        if (self.config.generative_prompt_profile == .qwen3_text)
            return self.encodeQwen3TextPrompt(prompt);
        const raw_ids = try self.tok.encode(alloc, prompt);
        defer alloc.free(raw_ids);
        if (raw_ids.len == 0) return error.InvalidRerankerSequence;

        const unsigned_ids = try alloc.alloc(u32, raw_ids.len);
        defer alloc.free(unsigned_ids);
        const vocab_size = self.tok.vocabSize();
        for (raw_ids, unsigned_ids) |id, *unsigned| {
            if (id < 0 or @as(usize, @intCast(id)) >= vocab_size) {
                return error.InvalidRerankerTokenId;
            }
            unsigned.* = @intCast(id);
        }

        const special_ids = try self.tok.allSpecialTokenIds(alloc);
        defer alloc.free(special_ids);

        const bounded = try qwen3vl_reranker.truncateForScoringWithProtectedSuffix(
            alloc,
            unsigned_ids,
            self.config.max_length,
            special_ids,
            qwen3vl_reranker.protectedAssistantSuffixTokens(self.config.generative_prompt_profile),
            .strict_bounded,
        );
        defer alloc.free(bounded);
        const result = try alloc.alloc(i32, bounded.len);
        errdefer alloc.free(result);
        for (bounded, result) |id, *out| out.* = @intCast(id);
        const attention_mask = try alloc.alloc(i32, bounded.len);
        errdefer alloc.free(attention_mask);
        @memset(attention_mask, 1);
        if (self.generative_qualification_trace) |trace| {
            try trace.appendPair(prompt, result);
        }
        return .{
            .ids = result,
            .attention_mask = attention_mask,
            .allocator = alloc,
        };
    }

    fn encodeQwen3TextPrompt(self: *RerankingPipeline, prompt: []const u8) !tokenizer_mod.EncodeResult {
        const alloc = self.allocator;
        // The pinned text reference tokenizes these sections independently and
        // truncates only the body. VL's special-marker-preserving truncation
        // changes this contract when documents contain literal special tokens.
        const prefix = qwen3vl_reranker.qwen3_text_prefix;
        const suffix = qwen3vl_reranker.qwen3_text_assistant_suffix;
        const prefix_ids = try self.tok.encode(alloc, prefix);
        defer alloc.free(prefix_ids);
        const body_ids = try self.tok.encode(alloc, prompt[prefix.len .. prompt.len - suffix.len]);
        defer alloc.free(body_ids);
        const suffix_ids = try self.tok.encode(alloc, suffix);
        defer alloc.free(suffix_ids);
        const result = try joinQwen3TextTokens(alloc, prefix_ids, body_ids, suffix_ids, self.config.max_length);
        errdefer alloc.free(result);
        const vocab_size = self.tok.vocabSize();
        for (result) |id| {
            if (id < 0 or @as(usize, @intCast(id)) >= vocab_size) return error.InvalidRerankerTokenId;
        }
        if (self.generative_qualification_trace) |trace| try trace.appendPair(prompt, result);
        const attention_mask = try alloc.alloc(i32, result.len);
        errdefer alloc.free(attention_mask);
        @memset(attention_mask, 1);
        return .{
            .ids = result,
            .attention_mask = attention_mask,
            .allocator = alloc,
        };
    }

    fn rerankGenerativeYesNoPrepared(
        self: *RerankingPipeline,
        encoded: []const tokenizer_mod.EncodeResult,
        run_permit: *session_mod.RunPermit,
    ) ![]f32 {
        const alloc = self.allocator;
        const scores = try alloc.alloc(f32, encoded.len);
        errdefer alloc.free(scores);
        const raw = if (self.generative_qualification_trace != null) try alloc.alloc(f32, encoded.len) else null;
        defer if (raw) |values| alloc.free(values);
        const chunk_limit = self.config.batch_size;

        // Batches take the pairs in order of length, so a batch pads its
        // rows to a width close to each of theirs; scores go back to the
        // caller's order. Each pair's rows are the same at any batch row
        // count, so the order does not change a score.
        const order = try alloc.alloc(usize, encoded.len);
        defer alloc.free(order);
        for (order, 0..) |*slot, index| slot.* = index;
        const ByLength = struct {
            fn lessThan(items: []const tokenizer_mod.EncodeResult, a: usize, b: usize) bool {
                return activeTokenLength(items[a].attention_mask) < activeTokenLength(items[b].attention_mask);
            }
        };
        std.sort.pdq(usize, order, encoded, ByLength.lessThan);
        const chunk = try alloc.alloc(tokenizer_mod.EncodeResult, @min(chunk_limit, encoded.len));
        defer alloc.free(chunk);

        var offset: usize = 0;
        while (offset < encoded.len) {
            try self.checkExecution();
            const chunk_len = @min(chunk_limit, encoded.len - offset);
            const indices = order[offset .. offset + chunk_len];
            for (indices, chunk[0..chunk_len]) |index, *item| item.* = encoded[index];
            var chunk_raw: [64]f32 = undefined;
            const chunk_scores = try self.rerankGenerativeYesNoPreparedBatch(
                chunk[0..chunk_len],
                run_permit,
                if (raw != null and chunk_len <= chunk_raw.len) chunk_raw[0..chunk_len] else null,
            );
            defer alloc.free(chunk_scores);
            for (indices, chunk_scores, 0..) |index, score, at| {
                scores[index] = score;
                if (raw) |values| values[index] = chunk_raw[at];
            }
            offset += chunk_len;
        }
        if (self.generative_qualification_trace) |trace| try trace.raw_logits.appendSlice(trace.allocator, raw.?);
        return scores;
    }

    fn rerankGenerativeYesNoPreparedBatch(
        self: *RerankingPipeline,
        encoded: []const tokenizer_mod.EncodeResult,
        run_permit: *session_mod.RunPermit,
        raw_out: ?[]f32,
    ) ![]f32 {
        const alloc = self.allocator;
        var effective_len: usize = 1;
        for (encoded) |item| {
            if (item.ids.len != item.attention_mask.len) return error.UnexpectedInputShape;
            effective_len = @max(effective_len, activeTokenLength(item.attention_mask));
        }
        effective_len = self.batchSequenceWidth(effective_len);

        const element_count = std.math.mul(usize, encoded.len, effective_len) catch
            return error.ResourceLimitExceeded;
        const all_ids = try alloc.alloc(i32, element_count);
        defer alloc.free(all_ids);
        const all_mask = try alloc.alloc(i32, element_count);
        defer alloc.free(all_mask);
        const all_type_ids = try alloc.alloc(i64, element_count);
        defer alloc.free(all_type_ids);
        @memset(all_ids, self.tok.specialTokens().pad_id);
        @memset(all_mask, 0);
        @memset(all_type_ids, 0);
        for (encoded, 0..) |item, local_index| {
            const active = activeTokenLength(item.attention_mask);
            const row_start = local_index * effective_len;
            @memcpy(all_ids[row_start..][0..active], item.ids[0..active]);
            @memcpy(all_mask[row_start..][0..active], item.attention_mask[0..active]);
        }

        var run = try self.runTextEncoder(
            all_ids,
            all_mask,
            all_type_ids,
            encoded.len,
            effective_len,
            false,
            run_permit,
        );
        defer run.deinit();
        const output = try run.output();
        if (self.generative_qualification_trace != null) {
            const raw = output.asFloat32();
            const out = raw_out orelse return error.ResourceLimitExceeded;
            if (output.shape.len != 2 or
                output.shape[0] != @as(i64, @intCast(encoded.len)) or
                output.shape[1] != 1 or
                raw.len != encoded.len or out.len != encoded.len)
            {
                return error.UnexpectedOutputShape;
            }
            @memcpy(out, raw);
        }
        return try self.extractScores(output, encoded.len);
    }

    fn rerankCrossEncoderPrepared(
        self: *RerankingPipeline,
        encoded: []const tokenizer_mod.EncodeResult,
        run_permit: *session_mod.RunPermit,
    ) ![]f32 {
        const scores = try self.allocator.alloc(f32, encoded.len);
        errdefer self.allocator.free(scores);
        var max_active: usize = 0;
        for (encoded) |item| max_active = @max(max_active, activeTokenLength(item.attention_mask));
        const chunk_size = self.crossEncoderChunkRows(max_active);
        var offset: usize = 0;
        while (offset < encoded.len) {
            try self.checkExecution();
            const chunk_len = @min(chunk_size, encoded.len - offset);
            const chunk_scores = try self.rerankCrossEncoderPreparedBatch(
                encoded[offset .. offset + chunk_len],
                run_permit,
            );
            defer self.allocator.free(chunk_scores);
            @memcpy(scores[offset .. offset + chunk_len], chunk_scores);
            offset += chunk_len;
        }
        return scores;
    }

    fn rerankCrossEncoderPreparedBatch(
        self: *RerankingPipeline,
        encoded: []const tokenizer_mod.EncodeResult,
        run_permit: *session_mod.RunPermit,
    ) ![]f32 {
        const alloc = self.allocator;
        const max_len = self.config.max_length;
        const batch = encoded.len;

        const fixed_len = hasFixedTextSequenceLength(self.session.inputInfo());
        const trim_padding = self.config.trim_padding_to_batch_max and !fixed_len;
        var effective_len: usize = if (trim_padding) 1 else max_len;
        if (trim_padding) {
            for (encoded) |item| {
                effective_len = @max(effective_len, activeTokenLength(item.attention_mask));
            }
        }
        effective_len = self.batchSequenceWidth(effective_len);

        const element_count = std.math.mul(usize, batch, effective_len) catch
            return error.ResourceLimitExceeded;
        const all_ids = try alloc.alloc(i32, element_count);
        defer alloc.free(all_ids);
        const all_mask = try alloc.alloc(i32, element_count);
        defer alloc.free(all_mask);
        const all_type_ids = try alloc.alloc(i64, element_count);
        defer alloc.free(all_type_ids);

        for (encoded, 0..) |result, i| {
            if (result.ids.len < effective_len or result.attention_mask.len < effective_len)
                return error.UnexpectedInputShape;
            const row_ids = result.ids[0..effective_len];
            const row_mask = result.attention_mask[0..effective_len];
            @memcpy(all_ids[i * effective_len .. (i + 1) * effective_len], row_ids);
            @memcpy(all_mask[i * effective_len .. (i + 1) * effective_len], row_mask);
            self.buildCrossEncoderTokenTypes(
                all_type_ids[i * effective_len .. (i + 1) * effective_len],
                row_ids,
                row_mask,
            );
        }

        var run = try self.runTextEncoder(
            all_ids,
            all_mask,
            all_type_ids,
            batch,
            effective_len,
            true,
            run_permit,
        );
        defer run.deinit();

        return try self.extractScores(try run.output(), batch);
    }

    fn rerankLateInteractionPrepared(
        self: *RerankingPipeline,
        query_encoded: tokenizer_mod.EncodeResult,
        documents: []const tokenizer_mod.EncodeResult,
        query_permit: *session_mod.RunPermit,
        document_permit: *session_mod.RunPermit,
    ) ![]f32 {
        try self.checkExecution();
        const alloc = self.allocator;
        const max_len = self.config.max_length;
        const trim = self.config.trim_padding_to_batch_max and !hasFixedTextSequenceLength(self.session.inputInfo());
        const query_len = if (trim) self.batchSequenceWidth(@max(@as(usize, 1), activeTokenLength(query_encoded.attention_mask))) else max_len;
        if (query_encoded.ids.len < query_len or query_encoded.attention_mask.len < query_len) return error.UnexpectedInputShape;
        const special = self.tok.specialTokens();
        const chunk_size = @max(@as(usize, 1), self.config.batch_size);

        const query_type_ids = try alloc.alloc(i64, query_len);
        defer alloc.free(query_type_ids);
        @memset(query_type_ids, 0);

        var query_run = try self.runTextEncoder(
            query_encoded.ids[0..query_len],
            query_encoded.attention_mask[0..query_len],
            query_type_ids,
            1,
            query_len,
            false,
            query_permit,
        );
        defer query_run.deinit();
        try self.checkExecution();

        const query_output = try query_run.output();
        if (query_output.dtype != .f32 or query_output.shape.len != 3 or query_output.shape[0] != 1 or query_output.shape[1] != query_len or query_output.shape[2] <= 0) return error.UnexpectedOutputShape;
        const hidden: usize = @intCast(query_output.shape[2]);

        if (query_output.asFloat32().len != (std.math.mul(usize, query_len, hidden) catch return error.UnexpectedOutputShape)) return error.UnexpectedOutputShape;

        const scores = try alloc.alloc(f32, documents.len);
        errdefer alloc.free(scores);

        var offset: usize = 0;
        while (offset < documents.len) {
            try self.checkExecution();
            const chunk_len = @min(chunk_size, documents.len - offset);
            var document_len: usize = if (trim) 1 else max_len;
            if (trim) {
                for (documents[offset..][0..chunk_len]) |encoded| document_len = @max(document_len, activeTokenLength(encoded.attention_mask));
                document_len = self.batchSequenceWidth(document_len);
            }
            const elements = std.math.mul(usize, chunk_len, document_len) catch return error.ResourceLimitExceeded;
            const doc_ids = try alloc.alloc(i32, elements);
            defer alloc.free(doc_ids);
            const doc_mask = try alloc.alloc(i32, elements);
            defer alloc.free(doc_mask);
            const doc_type_ids = try alloc.alloc(i64, elements);
            defer alloc.free(doc_type_ids);
            @memset(doc_type_ids, 0);

            for (documents[offset .. offset + chunk_len], 0..) |encoded, local_idx| {
                if (encoded.ids.len < document_len or encoded.attention_mask.len < document_len) return error.UnexpectedInputShape;
                @memcpy(doc_ids[local_idx * document_len .. (local_idx + 1) * document_len], encoded.ids[0..document_len]);
                @memcpy(doc_mask[local_idx * document_len .. (local_idx + 1) * document_len], encoded.attention_mask[0..document_len]);
            }

            var doc_run = try self.runTextEncoder(
                doc_ids,
                doc_mask,
                doc_type_ids,
                chunk_len,
                document_len,
                false,
                document_permit,
            );
            defer doc_run.deinit();
            const doc_output = try doc_run.output();
            if (doc_output.dtype != .f32 or doc_output.shape.len != 3 or doc_output.shape[0] != chunk_len or doc_output.shape[1] != document_len or doc_output.shape[2] != hidden) return error.UnexpectedOutputShape;

            const query_hidden = query_output.asFloat32();
            const doc_hidden = doc_output.asFloat32();
            if (doc_hidden.len != (std.math.mul(usize, elements, hidden) catch return error.UnexpectedOutputShape)) return error.UnexpectedOutputShape;
            for (0..chunk_len) |local_idx| {
                scores[offset + local_idx] = lateInteractionScore(
                    query_hidden,
                    query_encoded.ids[0..query_len],
                    query_encoded.attention_mask[0..query_len],
                    doc_hidden[local_idx * document_len * hidden .. (local_idx + 1) * document_len * hidden],
                    doc_ids[local_idx * document_len .. (local_idx + 1) * document_len],
                    doc_mask[local_idx * document_len .. (local_idx + 1) * document_len],
                    hidden,
                    special,
                );
            }

            offset += chunk_len;
        }

        return scores;
    }

    fn checkExecution(self: *const RerankingPipeline) !void {
        if (self.execution_control) |control| try control.check();
    }

    /// Rerank and return results sorted by score descending.
    pub fn rerankSorted(self: *RerankingPipeline, query: []const u8, documents: []const []const u8) ![]RankedResult {
        const scores = try self.rerank(query, documents);
        defer self.allocator.free(scores);

        const results = try self.allocator.alloc(RankedResult, scores.len);
        for (scores, 0..) |score, i| {
            results[i] = .{ .index = i, .score = score };
        }

        // Sort by score descending
        std.mem.sort(RankedResult, results, {}, struct {
            fn lessThan(_: void, a: RankedResult, b: RankedResult) bool {
                return a.score > b.score;
            }
        }.lessThan);

        return results;
    }

    /// Extract relevance scores from model output.
    /// Cross-encoders output either [batch, 1] or [batch, num_labels].
    fn extractScores(self: *RerankingPipeline, output: *const Tensor, batch: usize) ![]f32 {
        const data = output.asFloat32();
        const shape = output.shape;

        if (shape.len == 2) {
            if (shape[0] < 0 or @as(usize, @intCast(shape[0])) != batch or shape[1] <= 0)
                return error.UnexpectedOutputShape;
            const num_labels: usize = @intCast(shape[1]);
            const expected = std.math.mul(usize, batch, num_labels) catch return error.UnexpectedOutputShape;
            if (data.len != expected) return error.UnexpectedOutputShape;
        } else if (shape.len == 1) {
            if (shape[0] < 0 or @as(usize, @intCast(shape[0])) != batch or data.len != batch)
                return error.UnexpectedOutputShape;
        } else if (shape.len == 3) {
            if (shape[0] < 0 or @as(usize, @intCast(shape[0])) != batch or shape[1] <= 0 or shape[2] <= 0)
                return error.UnexpectedOutputShape;
            const seq_len: usize = @intCast(shape[1]);
            const num_labels: usize = @intCast(shape[2]);
            const row = std.math.mul(usize, seq_len, num_labels) catch return error.UnexpectedOutputShape;
            const expected = std.math.mul(usize, batch, row) catch return error.UnexpectedOutputShape;
            if (data.len != expected) return error.UnexpectedOutputShape;
        } else {
            return error.UnexpectedOutputShape;
        }

        const scores = try self.allocator.alloc(f32, batch);

        if (shape.len == 2) {
            const num_labels: usize = @intCast(shape[1]);
            if (num_labels == 1) {
                // Single logit — apply sigmoid
                for (0..batch) |b| {
                    scores[b] = sigmoid(data[b]);
                }
            } else {
                // Multi-label — take softmax and use label 1 (relevant) score
                for (0..batch) |b| {
                    const offset = b * num_labels;
                    if (num_labels >= 2) {
                        // Softmax over labels, return P(relevant)
                        const logit_0 = data[offset];
                        const logit_1 = data[offset + 1];
                        const max_val = @max(logit_0, logit_1);
                        const exp_0 = @exp(logit_0 - max_val);
                        const exp_1 = @exp(logit_1 - max_val);
                        scores[b] = exp_1 / (exp_0 + exp_1);
                    } else {
                        scores[b] = sigmoid(data[offset]);
                    }
                }
            }
        } else if (shape.len == 1) {
            // [batch] — raw logits
            for (0..batch) |b| {
                scores[b] = sigmoid(data[b]);
            }
        } else if (shape.len == 3) {
            // 3D: [batch, seq, labels] — take [CLS] position
            const seq_len: usize = @intCast(shape[1]);
            const num_labels: usize = @intCast(shape[2]);
            for (0..batch) |b| {
                const offset = b * seq_len * num_labels; // [CLS] is position 0
                scores[b] = sigmoid(data[offset]);
            }
        }

        return scores;
    }

    const TextRun = struct {
        allocator: std.mem.Allocator,
        outputs: []Tensor,

        pub fn deinit(self: *TextRun) void {
            for (self.outputs) |*o| o.deinit();
            self.allocator.free(self.outputs);
        }

        fn output(self: *const TextRun) !*const Tensor {
            if (self.outputs.len == 0) return error.MissingModelOutput;
            return &self.outputs[0];
        }
    };

    fn runTextEncoder(
        self: *RerankingPipeline,
        all_ids: []const i32,
        all_mask: []const i32,
        token_type_ids: []const i64,
        batch: usize,
        max_len: usize,
        include_cross_segments: bool,
        permit: *session_mod.RunPermit,
    ) !TextRun {
        const alloc = self.allocator;
        const element_count = std.math.mul(usize, batch, max_len) catch
            return error.ResourceLimitExceeded;
        if (all_ids.len != element_count or all_mask.len != element_count or token_type_ids.len != element_count)
            return error.UnexpectedInputShape;
        const ids_i64 = try alloc.alloc(i64, element_count);
        defer alloc.free(ids_i64);
        const mask_i64 = try alloc.alloc(i64, element_count);
        defer alloc.free(mask_i64);

        for (0..element_count) |j| {
            ids_i64[j] = @intCast(all_ids[j]);
            mask_i64[j] = @intCast(all_mask[j]);
        }

        const shape = [_]i64{ @intCast(batch), @intCast(max_len) };
        var input_ids_tensor = try Tensor.initInt64(alloc, "input_ids", &shape, ids_i64);
        defer input_ids_tensor.deinit();
        var attention_mask_tensor = try Tensor.initInt64(alloc, "attention_mask", &shape, mask_i64);
        defer attention_mask_tensor.deinit();
        _ = include_cross_segments; // The caller supplies exact cross/zero segment IDs.
        var input_set = try text_inputs.build(alloc, self.session.inputInfo(), input_ids_tensor, attention_mask_tensor, &shape, .{
            .attention_heads = self.session.model_contract.text_attention_heads,
            .token_type_ids = token_type_ids,
        });
        defer input_set.deinit();

        return .{
            .allocator = alloc,
            .outputs = try self.lockedSessionRun(permit, input_set.slice(), alloc),
        };
    }

    fn lockedSessionRun(
        self: *RerankingPipeline,
        permit: *session_mod.RunPermit,
        inputs: []const Tensor,
        allocator: std.mem.Allocator,
    ) ![]Tensor {
        return @import("../execution/tensor_dispatch.zig").run(allocator, self.session, permit, self.execution_lock, inputs, self.execution_control, self.batch_dispatch);
    }

    fn admitTextRun(
        self: *RerankingPipeline,
        batch: usize,
        sequence: usize,
    ) !session_mod.RunPermit {
        try self.checkExecution();
        const width = self.batchSequenceWidth(sequence);
        const text_plan = try text_inputs.Plan.init(self.session.inputInfo(), &.{ @intCast(batch), @intCast(width) }, .{ .attention_heads = self.session.model_contract.text_attention_heads });
        const signature = text_plan.signature();
        var permit = try self.session.admitShapeRequest(.{ .host_shapes = signature.slice() }, .{
            .batch = batch,
            .sequence = width,
            .input_bytes = text_plan.input_bytes,
            .host_preprocess_bytes = text_plan.temporary_bytes,
        }, self.allocator, self.execution_control);
        errdefer permit.deinit();
        try self.checkExecution();
        return permit;
    }

    /// Rows per cross-encoder forward for pairs of at most `max_active`
    /// tokens: `batch_size`, or fewer when `max_batch_tokens` bounds rows
    /// times the padded width every chunk is admitted at.
    fn crossEncoderChunkRows(self: *const RerankingPipeline, max_active: usize) usize {
        var rows = @max(@as(usize, 1), self.config.batch_size);
        if (self.config.max_batch_tokens == 0) return rows;
        const fixed_len = hasFixedTextSequenceLength(self.session.inputInfo());
        const width = if (self.config.trim_padding_to_batch_max and !fixed_len)
            self.batchSequenceWidth(@max(@as(usize, 1), max_active))
        else
            self.config.max_length;
        rows = @min(rows, @max(@as(usize, 1), self.config.max_batch_tokens / @max(@as(usize, 1), width)));
        return rows;
    }

    fn batchSequenceWidth(self: *const RerankingPipeline, width: usize) usize {
        if (self.batch_dispatch == null) return width;
        return @import("batch_execution.zig").maskedSequenceBucket(self.session, width, self.config.max_length);
    }

    fn encodeSingleText(self: *RerankingPipeline, text: []const u8) !@import("inference_tokenizer").EncodeResult {
        return switch (self.config.single_text_encoding) {
            .encoder => self.tok.encodeForModel(self.allocator, text, self.config.max_length),
            .generation => self.tok.encodeForGenerationConfigured(self.allocator, text, self.config.max_length, self.config.add_bos_token),
        };
    }

    fn buildCrossEncoderTokenTypes(self: *RerankingPipeline, dst: []i64, ids: []const i32, attention_mask: []const i32) void {
        var in_segment_b = false;
        var sep_count: usize = 0;
        for (ids, attention_mask, 0..) |id, mask, idx| {
            if (mask == 0) {
                dst[idx] = 0;
            } else if (in_segment_b) {
                dst[idx] = 1;
            } else {
                dst[idx] = 0;
                if (id == self.tok.specialTokens().sep_id) {
                    sep_count += 1;
                    if (sep_count == 1) in_segment_b = true;
                }
            }
        }
    }
};

fn joinQwen3TextTokens(
    allocator: std.mem.Allocator,
    prefix: []const i32,
    body: []const i32,
    suffix: []const i32,
    max_length: usize,
) ![]i32 {
    const reserved = std.math.add(usize, prefix.len, suffix.len) catch return error.InvalidRerankerConfiguration;
    if (prefix.len == 0 or suffix.len == 0 or reserved >= max_length) return error.InvalidRerankerConfiguration;
    const body_len = @min(body.len, max_length - reserved);
    const result = try allocator.alloc(i32, reserved + body_len);
    @memcpy(result[0..prefix.len], prefix);
    @memcpy(result[prefix.len..][0..body_len], body[0..body_len]);
    @memcpy(result[prefix.len + body_len ..], suffix);
    return result;
}

test "Qwen3 text reranking truncates only body tokens and keeps the complete scoring envelope" {
    const allocator = std.testing.allocator;
    // A special marker beyond the body budget must be discarded along with
    // the rest of that tail, never displacing the beginning of the document.
    const ids = try joinQwen3TextTokens(allocator, &.{ 151644, 1, 2 }, &.{ 3, 4, 5, 151644 }, &.{ 151645, 6, 7 }, 8);
    defer allocator.free(ids);
    try std.testing.expectEqualSlices(i32, &.{ 151644, 1, 2, 3, 4, 151645, 6, 7 }, ids);
    try std.testing.expectError(error.InvalidRerankerConfiguration, joinQwen3TextTokens(allocator, &.{ 1, 2 }, &.{3}, &.{ 4, 5 }, 4));
}

fn activeTokenLength(mask: []const i32) usize {
    var last_active: usize = 0;
    var found = false;
    for (mask, 0..) |value, idx| {
        if (value > 0) {
            last_active = idx;
            found = true;
        }
    }
    return if (found) last_active + 1 else @min(mask.len, 1);
}

fn hasFixedTextSequenceLength(input_info: []const backends.TensorInfo) bool {
    for (input_info) |info| {
        if (!std.mem.eql(u8, info.name, "input_ids")) continue;
        return info.shape.len >= 2 and info.shape[1] > 0;
    }
    return false;
}

test "cross encoder trims dynamic batches but preserves fixed input shapes" {
    const allocator = std.testing.allocator;
    var tokenizer_state = FakeRerankingTokenizer{};

    var dynamic_session = FakeRerankingSession{ .fixed_sequence = false };
    var dynamic_pipeline = RerankingPipeline.init(
        allocator,
        dynamic_session.session(),
        tokenizer_state.tokenizer(),
        .{ .max_length = 8 },
    );
    const documents = [_][]const u8{ "first", "second" };
    try std.testing.expectEqual(
        @as(usize, 5),
        try dynamic_pipeline.maxInputTokensPerItem("query", &documents),
    );
    const dynamic_scores = try dynamic_pipeline.rerank("query", &documents);
    defer allocator.free(dynamic_scores);
    try std.testing.expectEqual(@as(usize, 2), dynamic_scores.len);
    try std.testing.expectEqual(@as(usize, 5), dynamic_session.last_sequence.load(.acquire));

    var fixed_session = FakeRerankingSession{ .fixed_sequence = true };
    var fixed_pipeline = RerankingPipeline.init(
        allocator,
        fixed_session.session(),
        tokenizer_state.tokenizer(),
        .{ .max_length = 8 },
    );
    const fixed_scores = try fixed_pipeline.rerank("query", &documents);
    defer allocator.free(fixed_scores);
    try std.testing.expectEqual(@as(usize, 8), fixed_session.last_sequence.load(.acquire));
}

test "cross encoder bounds working memory with configured batches" {
    const allocator = std.testing.allocator;
    var tokenizer_state = FakeRerankingTokenizer{};
    var session_state = FakeRerankingSession{ .fixed_sequence = false };
    var pipeline = RerankingPipeline.init(
        allocator,
        session_state.session(),
        tokenizer_state.tokenizer(),
        .{ .max_length = 8, .batch_size = 2 },
    );
    const documents = [_][]const u8{ "one", "two", "three", "four", "five" };
    const scores = try pipeline.rerank("query", &documents);
    defer allocator.free(scores);
    try std.testing.expectEqual(@as(usize, documents.len), scores.len);
    try std.testing.expectEqual(@as(usize, 3), session_state.run_count.load(.acquire));
    try std.testing.expectEqual(@as(usize, documents.len * 2), tokenizer_state.encode_count.load(.acquire));
}

test "cross encoder stops a 30-document pass after its first bounded batch" {
    const Control = struct {
        runs: *std.atomic.Value(usize),

        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (self.runs.load(.acquire) != 0) return error.Cancelled;
        }
    };

    const allocator = std.testing.allocator;
    var tokenizer_state = FakeRerankingTokenizer{};
    var session_state = FakeRerankingSession{ .fixed_sequence = false };
    var control = Control{ .runs = &session_state.run_count };
    var pipeline = RerankingPipeline.init(
        allocator,
        session_state.session(),
        tokenizer_state.tokenizer(),
        .{ .max_length = 8, .batch_size = 8 },
    );
    pipeline.execution_control = .{ .ptr = &control, .check_fn = Control.check };
    const documents = @as([30][]const u8, @splat("document"));
    try std.testing.expectError(error.Cancelled, pipeline.rerank("query", &documents));
    try std.testing.expectEqual(@as(usize, 1), session_state.run_count.load(.acquire));
}

test "cross encoder batches are bounded by padded tokens, not pairs" {
    const allocator = std.testing.allocator;
    const documents = @as([30][]const u8, @splat("document"));
    // Short pairs under a budget of eight full-length pairs run as one forward.
    {
        var tokenizer_state = FakeRerankingTokenizer{};
        var session_state = FakeRerankingSession{ .fixed_sequence = false };
        var pipeline = RerankingPipeline.init(allocator, session_state.session(), tokenizer_state.tokenizer(), .{ .max_length = 64, .batch_size = 32, .max_batch_tokens = 8 * 64 });
        const scores = try pipeline.rerank("query", &documents);
        allocator.free(scores);
        try std.testing.expectEqual(@as(usize, 1), session_state.run_count.load(.acquire));
        try std.testing.expectEqual(@as(usize, 30), session_state.max_batch);
    }
    // Full-length pairs keep eight rows a forward.
    {
        var tokenizer_state = FakeRerankingTokenizer{};
        var session_state = FakeRerankingSession{ .fixed_sequence = true };
        var pipeline = RerankingPipeline.init(allocator, session_state.session(), tokenizer_state.tokenizer(), .{ .max_length = 8, .batch_size = 32, .max_batch_tokens = 8 * 8 });
        const scores = try pipeline.rerank("query", &documents);
        allocator.free(scores);
        try std.testing.expectEqual(@as(usize, 4), session_state.run_count.load(.acquire));
        try std.testing.expectEqual(@as(usize, 8), session_state.max_batch);
    }
}

test "cross encoder admission rejects before tokenization" {
    const memory = @import("../runtime/tier/memory.zig");
    var controller = memory.AdmissionController{};
    controller.configureForcedRunDenialsForTesting(1);

    var session_state = FakeRerankingSession{ .fixed_sequence = false };
    var admitted_session = session_state.session();
    admitted_session.run_admission = .{
        .controller = &controller,
        .backend_class = .cpu,
        .limits = .{},
        .static_workspace_bytes = 1,
    };
    var tokenizer_state = FakeRerankingTokenizer{};
    var pipeline = RerankingPipeline.init(
        std.testing.allocator,
        admitted_session,
        tokenizer_state.tokenizer(),
        .{ .max_length = 8 },
    );

    try std.testing.expectError(
        error.ResourceTemporarilyUnavailable,
        pipeline.rerank("query", &.{"document"}),
    );
    try std.testing.expectEqual(@as(usize, 0), tokenizer_state.encode_count.load(.acquire));
}

test "prepared reranking inputs are bound to their pipeline generation" {
    var first_session = FakeRerankingSession{ .fixed_sequence = false };
    var second_session = FakeRerankingSession{ .fixed_sequence = false };
    var tokenizer_state = FakeRerankingTokenizer{};
    var first = RerankingPipeline.init(
        std.testing.allocator,
        first_session.session(),
        tokenizer_state.tokenizer(),
        .{ .max_length = 8 },
    );
    var second = RerankingPipeline.init(
        std.testing.allocator,
        second_session.session(),
        tokenizer_state.tokenizer(),
        .{ .max_length = 8 },
    );
    var prepared = try first.prepareInputs("query", &.{"document"});
    defer prepared.deinit();

    try std.testing.expectError(
        error.InvalidPreparedRerankInputs,
        second.rerankPrepared(&prepared),
    );
    first.config.trim_padding_to_batch_max = false;
    try std.testing.expectError(
        error.InvalidPreparedRerankInputs,
        first.rerankPrepared(&prepared),
    );
}

test "late interaction materializes admitted trimmed widths and unwinds document failures" {
    const allocator = std.testing.allocator;
    var tokenizer_state = FakeRerankingTokenizer{};
    var dynamic = FakeRerankingSession{ .fixed_sequence = false, .token_embeddings = true };
    var pipeline = RerankingPipeline.init(allocator, dynamic.session(), tokenizer_state.tokenizer(), .{ .max_length = 8, .mode = .late_interaction });
    var prepared = try pipeline.prepareInputs("query", &.{"document"});
    defer prepared.deinit();
    const scores = try pipeline.rerankPrepared(&prepared);
    defer allocator.free(scores);
    try std.testing.expectEqual(prepared.max_input_tokens_per_item, dynamic.last_sequence.load(.acquire));
    try std.testing.expect(dynamic.last_sequence.load(.acquire) < 8);
    var fixed = FakeRerankingSession{ .fixed_sequence = true, .token_embeddings = true };
    var exact = RerankingPipeline.init(allocator, fixed.session(), tokenizer_state.tokenizer(), .{ .max_length = 8, .mode = .late_interaction });
    const fixed_scores = try exact.rerank("query", &.{"document"});
    defer allocator.free(fixed_scores);
    try std.testing.expectEqual(@as(usize, 8), fixed.last_sequence.load(.acquire));
    try std.testing.expectEqualSlices(f32, scores, fixed_scores);
    dynamic.run_count.store(0, .release);
    dynamic.fail_document = true;
    try std.testing.expectError(error.TestForwardFailure, pipeline.rerank("query", &.{"document"}));
}

test "prepared late-interaction inputs bind single-text encoding semantics" {
    var session_state = FakeRerankingSession{ .fixed_sequence = false };
    var tokenizer_state = FakeRerankingTokenizer{};
    var pipeline = RerankingPipeline.init(
        std.testing.allocator,
        session_state.session(),
        tokenizer_state.tokenizer(),
        .{
            .max_length = 8,
            .mode = .late_interaction,
            .single_text_encoding = .generation,
            .add_bos_token = true,
        },
    );
    var prepared = try pipeline.prepareInputs("query", &.{"document"});
    defer prepared.deinit();

    pipeline.config.single_text_encoding = .encoder;
    try std.testing.expectError(
        error.InvalidPreparedRerankInputs,
        pipeline.rerankPrepared(&prepared),
    );

    pipeline.config.single_text_encoding = .generation;
    pipeline.config.add_bos_token = false;
    try std.testing.expectError(
        error.InvalidPreparedRerankInputs,
        pipeline.rerankPrepared(&prepared),
    );
}

test "generative yes-no reranking batches exact prompt paths without CLS extraction" {
    const allocator = std.testing.allocator;
    var tokenizer_state = FakeRerankingTokenizer{};
    var session_state = FakeRerankingSession{ .fixed_sequence = false };
    var pipeline = RerankingPipeline.init(
        allocator,
        session_state.session(),
        tokenizer_state.tokenizer(),
        .{
            .max_length = 32,
            .batch_size = 2,
            .mode = .generative_yes_no,
        },
    );
    var trace = GenerativeQualificationTrace.init(allocator);
    defer trace.deinit();
    pipeline.generative_qualification_trace = &trace;
    const documents = [_][]const u8{ "Mars", "Venus", "Jupiter" };
    const scores = try pipeline.rerank("red planet", &documents);
    defer allocator.free(scores);
    try std.testing.expectEqual(@as(usize, 3), scores.len);
    for (scores) |score| try std.testing.expectApproxEqAbs(@as(f32, 0.5), score, 1e-6);
    try std.testing.expectEqual(@as(usize, 2), session_state.run_count.load(.acquire));
    try std.testing.expectEqual(@as(usize, 1), session_state.last_sequence.load(.acquire));
    try std.testing.expectEqual(@as(usize, 3), tokenizer_state.encode_count.load(.acquire));
    try std.testing.expectEqual(@as(usize, 3), trace.pairs.items.len);
    try std.testing.expectEqual(@as(usize, 3), trace.raw_logits.items.len);
    try std.testing.expect(std.mem.indexOf(u8, trace.pairs.items[0].rendered_prompt, "<Query>:red planet") != null);
    try std.testing.expectEqual(@as(f32, 0), trace.raw_logits.items[0]);
}

test "generative yes-no reranking batches pairs by length and returns scores in the caller's order" {
    const allocator = std.testing.allocator;
    var tokenizer_state = FakeRerankingTokenizer{ .byte_tokens = true };
    var session_state = FakeRerankingSession{ .fixed_sequence = false, .logit_active_length = true };
    var pipeline = RerankingPipeline.init(allocator, session_state.session(), tokenizer_state.tokenizer(), .{
        .max_length = 512,
        .batch_size = 2,
        .mode = .generative_yes_no,
    });
    var trace = GenerativeQualificationTrace.init(allocator);
    defer trace.deinit();
    pipeline.generative_qualification_trace = &trace;
    // Lengths long, short, long, short: in length order the two short
    // pairs share the first forward and the two long ones the second.
    const documents = [_][]const u8{ "a much longer document about Mars", "Mars", "a much longer document about Venus", "Venus" };
    const scores = try pipeline.rerank("red planet", &documents);
    defer allocator.free(scores);
    try std.testing.expectEqual(@as(usize, 2), session_state.run_count.load(.acquire));
    for (trace.pairs.items, trace.raw_logits.items, scores) |pair, raw, score| {
        // The raw logit is the pair's own token count, in input order.
        try std.testing.expectEqual(@as(f32, @floatFromInt(pair.token_ids.len)), raw);
        try std.testing.expectApproxEqAbs(1.0 / (1.0 + @exp(-raw)), score, 1e-6);
    }
    // The last forward held the two long pairs: its width is the longest.
    var longest: usize = 0;
    for (trace.pairs.items) |pair| longest = @max(longest, pair.token_ids.len);
    try std.testing.expectEqual(longest, session_state.last_sequence.load(.acquire));
}

test "Qwen3 text reranking selects its distinct prompt profile" {
    const allocator = std.testing.allocator;
    var tokenizer_state = FakeRerankingTokenizer{};
    var session_state = FakeRerankingSession{ .fixed_sequence = false };
    var pipeline = RerankingPipeline.init(
        allocator,
        session_state.session(),
        tokenizer_state.tokenizer(),
        .{
            .max_length = 32,
            .mode = .generative_yes_no,
            .generative_prompt_profile = .qwen3_text,
        },
    );
    var trace = GenerativeQualificationTrace.init(allocator);
    defer trace.deinit();
    pipeline.generative_qualification_trace = &trace;

    var prepared = try pipeline.prepareInputs("red planet", &.{"Mars"});
    defer prepared.deinit();
    const scores = try pipeline.rerankPrepared(&prepared);
    defer allocator.free(scores);
    try std.testing.expectEqual(@as(usize, 1), scores.len);
    try std.testing.expectApproxEqAbs(@as(f32, 0.5), scores[0], 1e-6);
    try std.testing.expectEqual(@as(usize, 1), trace.pairs.items.len);
    try std.testing.expect(std.mem.endsWith(
        u8,
        trace.pairs.items[0].rendered_prompt,
        qwen3vl_reranker.qwen3_text_assistant_suffix,
    ));
    try std.testing.expect(std.mem.indexOf(
        u8,
        trace.pairs.items[0].rendered_prompt,
        qwen3vl_reranker.qwen3_text_default_instruction,
    ) != null);

    pipeline.config.generative_prompt_profile = .qwen3_vl;
    try std.testing.expectError(error.InvalidPreparedRerankInputs, pipeline.rerankPrepared(&prepared));
    try std.testing.expectEqual(@as(usize, 1), session_state.run_count.load(.acquire));
}

test "reranking execution gate blocks the session forward pass" {
    if (@import("builtin").single_threaded) return error.SkipZigTest;

    var gate: std.atomic.Mutex = .unlocked;
    try std.testing.expect(gate.tryLock());

    var session_state = FakeRerankingSession{ .fixed_sequence = false };
    var tokenizer_state = FakeRerankingTokenizer{};
    var pipeline = RerankingPipeline.init(
        std.heap.page_allocator,
        session_state.session(),
        tokenizer_state.tokenizer(),
        .{ .max_length = 8 },
    );
    pipeline.execution_lock = &gate;

    const Worker = struct {
        pipeline: *RerankingPipeline,
        started: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
        failed: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),

        fn run(self: *@This()) void {
            self.started.store(true, .release);
            const scores = self.pipeline.rerank("query", &.{"document"}) catch {
                self.failed.store(true, .release);
                return;
            };
            self.pipeline.allocator.free(scores);
        }
    };

    var worker = Worker{ .pipeline = &pipeline };
    var thread = try std.testing.io.concurrent(Worker.run, .{&worker});
    var thread_awaited = false;
    defer if (!thread_awaited) {
        gate.unlock();
        thread.await(std.testing.io);
    };
    while (!worker.started.load(.acquire)) std.testing.io.sleep(.fromNanoseconds(1), .awake) catch {};
    for (0..64) |_| std.testing.io.sleep(.fromNanoseconds(1), .awake) catch {};
    try std.testing.expectEqual(@as(usize, 0), session_state.run_count.load(.acquire));

    gate.unlock();
    thread.await(std.testing.io);
    thread_awaited = true;
    try std.testing.expect(!worker.failed.load(.acquire));
    try std.testing.expectEqual(@as(usize, 1), session_state.run_count.load(.acquire));
}

test "reranking score extraction rejects malformed output shapes" {
    var pipeline = RerankingPipeline{
        .allocator = std.testing.allocator,
        .session = undefined,
        .tok = undefined,
        .config = .{},
    };
    var output = try Tensor.initFloat32(std.testing.allocator, "logits", &.{ 1, 1 }, &.{0});
    defer output.deinit();
    try std.testing.expectError(error.UnexpectedOutputShape, pipeline.extractScores(&output, 2));
}

const FakeRerankingSession = struct {
    fixed_sequence: bool,
    token_embeddings: bool = false,
    fail_document: bool = false,
    run_count: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
    last_sequence: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
    max_batch: usize = 0,
    /// Each row's logit is its active token count, so a score names its row.
    logit_active_length: bool = false,

    fn session(self: *FakeRerankingSession) backends.Session {
        return .{
            .ptr = self,
            .vtable = &.{
                .run = run,
                .runWithControl = runWithControl,
                .inputInfo = inputInfo,
                .outputInfo = outputInfo,
                .backend = backend,
                .close = close,
            },
        };
    }

    fn run(ptr: *anyopaque, inputs: []const Tensor, allocator: std.mem.Allocator) anyerror![]Tensor {
        const self: *FakeRerankingSession = @ptrCast(@alignCast(ptr));
        const batch: usize = @intCast(inputs[0].shape[0]);
        const sequence: usize = @intCast(inputs[0].shape[1]);
        _ = self.run_count.fetchAdd(1, .acq_rel);
        self.last_sequence.store(sequence, .release);
        self.max_batch = @max(self.max_batch, batch);

        if (self.fail_document and self.run_count.load(.acquire) > 1) return error.TestForwardFailure;
        if (self.token_embeddings) {
            const values = try allocator.alloc(f32, batch * sequence * 2);
            defer allocator.free(values);
            @memset(values, 1);
            const out = try allocator.alloc(Tensor, 1);
            errdefer allocator.free(out);
            out[0] = try Tensor.initFloat32(allocator, "last_hidden_state", &.{ @intCast(batch), @intCast(sequence), 2 }, values);
            return out;
        }

        const logits = try allocator.alloc(f32, batch);
        defer allocator.free(logits);
        @memset(logits, 0.0);
        if (self.logit_active_length) {
            const mask = inputs[1].asInt64();
            for (logits, 0..) |*logit, row| {
                var active: f32 = 0;
                for (mask[row * sequence ..][0..sequence]) |value| active += @floatFromInt(value);
                logit.* = active;
            }
        }
        const out = try allocator.alloc(Tensor, 1);
        out[0] = try Tensor.initFloat32(allocator, "logits", &.{ @intCast(batch), 1 }, logits);
        return out;
    }

    fn runWithControl(
        ptr: *anyopaque,
        inputs: []const Tensor,
        allocator: std.mem.Allocator,
        control: ExecutionControl,
    ) anyerror![]Tensor {
        try control.check();
        const outputs = try run(ptr, inputs, allocator);
        errdefer {
            for (outputs) |*output| output.deinit();
            allocator.free(outputs);
        }
        try control.check();
        return outputs;
    }

    fn inputInfo(ptr: *anyopaque) []const backends.TensorInfo {
        const self: *FakeRerankingSession = @ptrCast(@alignCast(ptr));
        return if (self.fixed_sequence)
            &.{
                .{ .name = "input_ids", .dtype = .i64, .shape = &.{ -1, 8 } },
                .{ .name = "attention_mask", .dtype = .i64, .shape = &.{ -1, 8 } },
            }
        else
            &.{
                .{ .name = "input_ids", .dtype = .i64, .shape = &.{ -1, -1 } },
                .{ .name = "attention_mask", .dtype = .i64, .shape = &.{ -1, -1 } },
            };
    }

    fn outputInfo(raw: *anyopaque) []const backends.TensorInfo {
        const self: *FakeRerankingSession = @ptrCast(@alignCast(raw));
        if (self.token_embeddings) return &.{.{ .name = "last_hidden_state", .dtype = .f32, .shape = &.{ -1, -1, 2 } }};
        return &.{.{ .name = "logits", .dtype = .f32, .shape = &.{ -1, 1 } }};
    }

    fn backend(_: *anyopaque) backends.BackendType {
        return .native;
    }

    fn close(_: *anyopaque) void {}
};

const FakeRerankingTokenizer = struct {
    encode_count: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
    /// One token per byte, so prompts differ in length.
    byte_tokens: bool = false,

    fn tokenizer(self: *FakeRerankingTokenizer) Tokenizer {
        return .{ .ptr = self, .vtable = vtable() };
    }

    fn vtable() *const Tokenizer.VTable {
        return &.{
            .encode = encode,
            .encodeInto = encodeInto,
            .encodeForModel = encodeForModel,
            .encodeGeneration = encodeGeneration,
            .decode = decode,
            .specialTokens = specialTokens,
            .vocabSize = vocabSize,
            .deinit = deinit,
        };
    }

    fn encode(ptr: *anyopaque, allocator: std.mem.Allocator, text: []const u8) anyerror![]i32 {
        const self: *FakeRerankingTokenizer = @ptrCast(@alignCast(ptr));
        _ = self.encode_count.fetchAdd(1, .acq_rel);
        if (self.byte_tokens) {
            const bytes = try allocator.alloc(i32, @max(@as(usize, 1), text.len));
            for (bytes, 0..) |*id, at| id.* = if (at < text.len) @max(@as(i32, 1), @as(i32, text[at]) & 0x7f) else 1;
            return bytes;
        }
        const ids = try allocator.alloc(i32, 1);
        ids[0] = if (text.len == 0) 1 else @intCast(text[0]);
        return ids;
    }

    fn encodeInto(ptr: *anyopaque, allocator: std.mem.Allocator, text: []const u8, out: *std.ArrayListUnmanaged(i32)) anyerror!void {
        const ids = try encode(ptr, allocator, text);
        defer allocator.free(ids);
        try out.appendSlice(allocator, ids);
    }

    fn encodeForModel(ptr: *anyopaque, allocator: std.mem.Allocator, text: []const u8, max_length: usize) anyerror!tokenizer_mod.EncodeResult {
        const tok = Tokenizer{ .ptr = ptr, .vtable = vtable() };
        return tok.encodeForGenerationFallback(allocator, text, max_length, true);
    }

    fn encodeGeneration(ptr: *anyopaque, allocator: std.mem.Allocator, text: []const u8, max_length: usize, add_bos_token: bool) anyerror!tokenizer_mod.EncodeResult {
        const tok = Tokenizer{ .ptr = ptr, .vtable = vtable() };
        return tok.encodeForGenerationFallback(allocator, text, max_length, add_bos_token);
    }

    fn decode(_: *anyopaque, allocator: std.mem.Allocator, _: []const i32) anyerror![]u8 {
        return allocator.dupe(u8, "");
    }

    fn specialTokens(_: *anyopaque) tokenizer_mod.SpecialTokens {
        return .{ .cls_id = 101, .sep_id = 102, .pad_id = 0 };
    }

    fn vocabSize(_: *anyopaque) usize {
        return 256;
    }

    pub fn deinit(_: *anyopaque) void {}
};

test "reranking text run reports missing model output instead of panicking" {
    const run = RerankingPipeline.TextRun{
        .allocator = std.testing.allocator,
        .outputs = &.{},
    };

    try std.testing.expectError(error.MissingModelOutput, run.output());
}

pub fn lateInteractionScore(
    query_hidden: []const f32,
    query_ids: []const i32,
    query_mask: []const i32,
    doc_hidden: []const f32,
    doc_ids: []const i32,
    doc_mask: []const i32,
    hidden: usize,
    special: tokenizer_mod.SpecialTokens,
) f32 {
    var total: f32 = 0.0;
    const query_seq = query_ids.len;
    const doc_seq = doc_ids.len;

    for (0..query_seq) |q_idx| {
        if (!isInteractionToken(query_ids[q_idx], query_mask[q_idx], special)) continue;
        const q_vec = query_hidden[q_idx * hidden .. (q_idx + 1) * hidden];
        var best = -std.math.inf(f32);
        var found = false;
        for (0..doc_seq) |d_idx| {
            if (!isInteractionToken(doc_ids[d_idx], doc_mask[d_idx], special)) continue;
            const d_vec = doc_hidden[d_idx * hidden .. (d_idx + 1) * hidden];
            const sim = cosineSimilarity(q_vec, d_vec);
            if (!found or sim > best) {
                best = sim;
                found = true;
            }
        }
        if (found) total += best;
    }

    return total;
}

fn isInteractionToken(token_id: i32, mask: i32, special: tokenizer_mod.SpecialTokens) bool {
    if (mask == 0) return false;
    return token_id != special.cls_id and token_id != special.sep_id and token_id != special.pad_id;
}

fn cosineSimilarity(a: []const f32, b: []const f32) f32 {
    std.debug.assert(a.len == b.len);
    var dot: f32 = 0.0;
    var a_norm: f32 = 0.0;
    var b_norm: f32 = 0.0;
    for (a, b) |av, bv| {
        dot += av * bv;
        a_norm += av * av;
        b_norm += bv * bv;
    }
    if (a_norm <= 0.0 or b_norm <= 0.0) return 0.0;
    return dot / (@sqrt(a_norm) * @sqrt(b_norm));
}

test "late interaction maxsim ignores special tokens and sums query maxima" {
    const hidden: usize = 2;
    const special = tokenizer_mod.SpecialTokens{ .cls_id = 101, .sep_id = 102, .pad_id = 0, .unk_id = 100, .mask_id = 103 };
    const query_ids = [_]i32{ 101, 11, 12, 102, 0 };
    const query_mask = [_]i32{ 1, 1, 1, 1, 0 };
    const doc_ids = [_]i32{ 101, 22, 23, 102, 0 };
    const doc_mask = [_]i32{ 1, 1, 1, 1, 0 };
    const query_hidden = [_]f32{
        9.0, 9.0,
        1.0, 0.0,
        0.0, 1.0,
        9.0, 9.0,
        0.0, 0.0,
    };
    const doc_hidden = [_]f32{
        9.0, 9.0,
        1.0, 0.0,
        0.6, 0.8,
        9.0, 9.0,
        0.0, 0.0,
    };

    const score = lateInteractionScore(&query_hidden, &query_ids, &query_mask, &doc_hidden, &doc_ids, &doc_mask, hidden, special);
    try std.testing.expectApproxEqAbs(@as(f32, 1.8), score, 1e-4);
}

test "late interaction maxsim is insensitive to padded tail" {
    const hidden: usize = 2;
    const special = tokenizer_mod.SpecialTokens{};
    const query_ids = [_]i32{ 101, 11, 102, 0 };
    const query_mask = [_]i32{ 1, 1, 1, 0 };
    const doc_ids = [_]i32{ 101, 11, 102, 0 };
    const doc_mask = [_]i32{ 1, 1, 1, 0 };
    const query_hidden = [_]f32{ 5.0, 5.0, 1.0, 2.0, 5.0, 5.0, 99.0, 99.0 };
    const doc_hidden = [_]f32{ 5.0, 5.0, 1.0, 2.0, 5.0, 5.0, -99.0, -99.0 };

    const score = lateInteractionScore(&query_hidden, &query_ids, &query_mask, &doc_hidden, &doc_ids, &doc_mask, hidden, special);
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), score, 1e-5);
}

test "reranking score extraction handles single-logit classifier output" {
    const allocator = std.testing.allocator;
    var pipeline: RerankingPipeline = undefined;
    pipeline.allocator = allocator;

    const shape = [_]i64{ 2, 1 };
    const logits = [_]f32{ 0.0, 2.0 };
    var output = try Tensor.initFloat32(allocator, "logits", &shape, &logits);
    defer output.deinit();

    const scores = try pipeline.extractScores(&output, 2);
    defer allocator.free(scores);

    try std.testing.expectApproxEqAbs(@as(f32, 0.5), scores[0], 1e-6);
    try std.testing.expectApproxEqAbs(sigmoid(2.0), scores[1], 1e-6);
}

test "reranking returns an empty score list for empty documents" {
    const allocator = std.testing.allocator;
    var pipeline = RerankingPipeline.init(allocator, undefined, undefined, .{});

    const scores = try pipeline.rerank("what is cuda", &.{});
    defer allocator.free(scores);
    try std.testing.expectEqual(@as(usize, 0), scores.len);
}

test "reranking score extraction handles two-label classifier output" {
    const allocator = std.testing.allocator;
    var pipeline: RerankingPipeline = undefined;
    pipeline.allocator = allocator;

    const shape = [_]i64{ 2, 2 };
    const logits = [_]f32{
        3.0,  1.0,
        -1.0, 2.0,
    };
    var output = try Tensor.initFloat32(allocator, "logits", &shape, &logits);
    defer output.deinit();

    const scores = try pipeline.extractScores(&output, 2);
    defer allocator.free(scores);

    try std.testing.expectApproxEqAbs(@as(f32, 0.11920292), scores[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 0.95257413), scores[1], 1e-6);
}

test "reranking score extraction handles legacy cls-sequence output" {
    const allocator = std.testing.allocator;
    var pipeline: RerankingPipeline = undefined;
    pipeline.allocator = allocator;

    const shape = [_]i64{ 2, 3, 1 };
    const logits = [_]f32{
        1.0,  99.0, 99.0,
        -2.0, 99.0, 99.0,
    };
    var output = try Tensor.initFloat32(allocator, "last_hidden_state", &shape, &logits);
    defer output.deinit();

    const scores = try pipeline.extractScores(&output, 2);
    defer allocator.free(scores);

    try std.testing.expectApproxEqAbs(sigmoid(1.0), scores[0], 1e-6);
    try std.testing.expectApproxEqAbs(sigmoid(-2.0), scores[1], 1e-6);
}

fn sigmoid(x: f32) f32 {
    return 1.0 / (1.0 + @exp(-x));
}
