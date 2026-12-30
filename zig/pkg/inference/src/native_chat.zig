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

// `antfly inference chat`: ollama-style interactive chat with a local
// generative model. Resolves friendly model names, pulls missing models from
// HuggingFace, then runs a multi-turn REPL over the native generation
// pipeline with prompt-prefix KV reuse so follow-up turns only prefill the
// new part of the conversation.

const std = @import("std");
const builtin = @import("builtin");
const build_options = @import("build_options");
const platform = @import("antfly_platform");
const httpx = @import("httpx");
const api = @import("inference_api");
const backends = @import("backends/backends.zig");
const session_factory = @import("architectures/session_factory.zig");
const generation = @import("pipelines/generation.zig");
const model_manager_mod = @import("server/model_manager.zig");
const gpt_mod = @import("models/gpt.zig");
const runtime = @import("runtime/root.zig");
const registry_mod = @import("registry/registry.zig");
const native_backend_choice = @import("native_backend_choice.zig");
const native_generate = @import("native_generate.zig");
const tokenizer_mod = @import("inference_tokenizer");
const ops = @import("ops/ops.zig");

const Qwen4 = @import("architectures/qwen4_session.zig");
const InklingCuda = @import("architectures/inkling2_session.zig");
const InklingMetal = @import("architectures/inkling2_session_metal.zig");
const InklingOps = @import("architectures/inkling2_ops_session.zig");
const InklingOptions = @import("architectures/inkling2_chat.zig").ChatOptions;
const chat_media = @import("chat_media.zig");
const print = std.debug.print;

const default_max_tokens: i32 = 512;
const default_max_context: usize = 8192;
const hard_max_context: usize = 32768;
/// Chat conversations should not lose their KV prefix mid-session; the cache
/// default of five minutes assumes server request churn, not a REPL.
const context_slack_tokens: usize = 64;

const EffortModel = enum { unknown, qwen4, inkling2 };

const ChatEffort = union(enum) {
    name: []const u8,
    number: f64,

    fn parse(input: []const u8) !ChatEffort {
        // /set reads from a reusable line buffer. Keep only canonical names.
        if (std.meta.stringToEnum(Qwen4.Effort, input)) |name| return .{ .name = @tagName(name) };
        if (InklingOptions.named_efforts.getIndex(input)) |index| return .{ .name = InklingOptions.named_efforts.keys()[index] };
        const number = std.fmt.parseFloat(f64, input) catch return error.InvalidParamValue;
        _ = InklingOptions.parseEffort(.{ .float = number }) catch return error.InvalidParamValue;
        return .{ .number = number };
    }

    fn wire(self: ChatEffort) std.json.Value {
        return switch (self) {
            .name => |name| .{ .string = name },
            .number => |n| .{ .float = n },
        };
    }

    fn validate(self: ChatEffort, model: EffortModel) !void {
        switch (model) {
            .qwen4 => _ = try Qwen4.Effort.resolve(self.wire(), null),
            .inkling2 => _ = try InklingOptions.parseEffort(self.wire()),
            .unknown => {},
        }
    }

    pub fn format(self: ChatEffort, writer: *std.Io.Writer) std.Io.Writer.Error!void {
        switch (self) {
            .name => |name| try writer.writeAll(name),
            .number => |n| try writer.print("{d}", .{n}),
        }
    }
};

const Options = struct {
    model: []const u8,
    reasoning_effort: ?ChatEffort = null,
    cache_dtype: ?[]const u8 = null,
    prompt_lookup: bool = false,
    speculative_k: u32 = 4,
    speculation_policy: generation.SpeculationPolicy = .auto,
    backend: native_backend_choice.Choice = .auto,
    max_tokens: i32 = default_max_tokens,
    max_context: usize = 0,
    temperature: ?f32 = null,
    top_p: f32 = 0.95,
    top_k: i32 = 64,
    repetition_penalty: f32 = 1.0,
    system: ?[]const u8 = null,
    models_dir: ?[]const u8 = null,
    hf_token: ?[]const u8 = null,
    server_url: ?[]const u8 = null,
    /// Reserved for multi-turn KV prefix reuse. Streaming chat rejects this
    /// until both local and server paths can preserve correct behavior.
    prompt_cache: bool = false,
    print_timing: bool = false,
    /// `--image`/`--audio`: attached at the start of the first message.
    startup_media: [max_startup_media]StartupMedia = undefined,
    startup_media_len: usize = 0,

    fn startupMedia(self: *const Options) []const StartupMedia {
        return self.startup_media[0..self.startup_media_len];
    }
};

const max_startup_media = 8;
const StartupMedia = struct { kind: chat_media.Kind, path: []const u8 };

/// Sampling parameters the REPL can mutate via `/set`.
const ChatParams = struct {
    effort_model: EffortModel = .unknown,
    reasoning_effort: ?ChatEffort = null,
    cache_dtype: ?[]const u8 = null,
    prompt_lookup: bool = false,
    speculative_k: u32 = 4,
    speculation_policy: generation.SpeculationPolicy = .auto,
    max_tokens: i32,
    temperature: f32,
    top_p: f32,
    top_k: i32,
    repetition_penalty: f32,

    fn fromOptions(opts: Options, default_temperature: f32) ChatParams {
        return .{
            .reasoning_effort = opts.reasoning_effort,
            .cache_dtype = opts.cache_dtype,
            .prompt_lookup = opts.prompt_lookup,
            .speculative_k = opts.speculative_k,
            .speculation_policy = opts.speculation_policy,
            .max_tokens = opts.max_tokens,
            .temperature = opts.temperature orelse default_temperature,
            .top_p = opts.top_p,
            .top_k = opts.top_k,
            .repetition_penalty = opts.repetition_penalty,
        };
    }
};

const ReplCommand = union(enum) {
    bye,
    clear,
    show,
    help,
    set: struct { param: []const u8, value: []const u8 },
    /// `/image <path>`, `/audio <path>`: attach to the next message.
    attach: struct { kind: chat_media.Kind, path: []const u8 },
    unknown: []const u8,
};

const ReplLine = union(enum) {
    message: []const u8,
    command: ReplCommand,
    multiline_toggle,
    empty,
};

fn classifyReplLine(line: []const u8) ReplLine {
    const trimmed = std.mem.trim(u8, line, " \t\r");
    if (trimmed.len == 0) return .empty;
    if (std.mem.eql(u8, trimmed, "\"\"\"")) return .multiline_toggle;
    if (trimmed[0] != '/') return .{ .message = trimmed };
    var it = std.mem.tokenizeAny(u8, trimmed, " \t");
    const cmd = it.next().?;
    if (std.mem.eql(u8, cmd, "/bye") or std.mem.eql(u8, cmd, "/exit") or std.mem.eql(u8, cmd, "/quit")) {
        return .{ .command = .bye };
    }
    if (std.mem.eql(u8, cmd, "/clear")) return .{ .command = .clear };
    if (std.mem.eql(u8, cmd, "/show")) return .{ .command = .show };
    if (std.mem.eql(u8, cmd, "/help")) return .{ .command = .help };
    if (std.mem.eql(u8, cmd, "/image") or std.mem.eql(u8, cmd, "/audio")) {
        const path = std.mem.trim(u8, trimmed[cmd.len..], " \t");
        if (path.len == 0) return .{ .command = .{ .unknown = trimmed } };
        return .{ .command = .{ .attach = .{ .kind = if (std.mem.eql(u8, cmd, "/image")) .image else .audio, .path = path } } };
    }
    if (std.mem.eql(u8, cmd, "/set")) {
        const param = it.next() orelse return .{ .command = .{ .unknown = trimmed } };
        const value = it.next() orelse return .{ .command = .{ .unknown = trimmed } };
        return .{ .command = .{ .set = .{ .param = param, .value = value } } };
    }
    return .{ .command = .{ .unknown = trimmed } };
}

fn applySet(params: *ChatParams, param: []const u8, value: []const u8) !void {
    if (std.mem.eql(u8, param, "reasoning-effort") or std.mem.eql(u8, param, "reasoning_effort")) {
        const level = try ChatEffort.parse(value);
        try level.validate(params.effort_model);
        params.reasoning_effort = level;
    } else if (std.mem.eql(u8, param, "temperature")) {
        const parsed = try std.fmt.parseFloat(f32, value);
        if (!std.math.isFinite(parsed) or parsed < 0 or parsed > 2) return error.InvalidParamValue;
        params.temperature = parsed;
    } else if (std.mem.eql(u8, param, "top-p") or std.mem.eql(u8, param, "top_p")) {
        const parsed = try std.fmt.parseFloat(f32, value);
        if (!std.math.isFinite(parsed) or parsed < 0 or parsed > 1) return error.InvalidParamValue;
        params.top_p = parsed;
    } else if (std.mem.eql(u8, param, "top-k") or std.mem.eql(u8, param, "top_k")) {
        const parsed = try std.fmt.parseInt(i32, value, 10);
        if (parsed < 0) return error.InvalidParamValue;
        params.top_k = parsed;
    } else if (std.mem.eql(u8, param, "max-tokens") or std.mem.eql(u8, param, "max_tokens")) {
        const parsed = try std.fmt.parseInt(i32, value, 10);
        if (parsed < 1) return error.InvalidParamValue;
        params.max_tokens = parsed;
    } else if (std.mem.eql(u8, param, "repetition-penalty") or std.mem.eql(u8, param, "repetition_penalty")) {
        const parsed = try std.fmt.parseFloat(f32, value);
        if (!std.math.isFinite(parsed) or parsed <= 0) return error.InvalidParamValue;
        params.repetition_penalty = parsed;
    } else {
        return error.UnknownParam;
    }
}

/// Conversation history. Message text is arena-owned; the optional system
/// prompt points at argv and survives `/clear`.
const ChatHistory = struct {
    arena: std.heap.ArenaAllocator,
    messages: std.ArrayListUnmanaged(generation.Message) = .empty,
    system_text: ?[]const u8,
    system_count: usize = 0,
    /// First non-dropped message index (>= system_count). Advanced when the
    /// rendered conversation exceeds the context budget.
    start: usize = 0,

    fn init(base_allocator: std.mem.Allocator, system_text: ?[]const u8) !ChatHistory {
        var self = ChatHistory{
            .arena = std.heap.ArenaAllocator.init(base_allocator),
            .system_text = system_text,
        };
        try self.reset();
        return self;
    }

    pub fn deinit(self: *ChatHistory) void {
        self.arena.deinit();
    }

    fn reset(self: *ChatHistory) !void {
        self.messages = .empty;
        self.system_count = 0;
        if (self.system_text) |sys| {
            try self.messages.append(self.arena.allocator(), .{ .role = "system", .content = sys });
            self.system_count = 1;
        }
        self.start = self.system_count;
    }

    fn clear(self: *ChatHistory) !void {
        _ = self.arena.reset(.retain_capacity);
        try self.reset();
    }

    fn appendUser(self: *ChatHistory, text: []const u8) !void {
        const owned = try self.arena.allocator().dupe(u8, text);
        try self.messages.append(self.arena.allocator(), .{ .role = "user", .content = owned });
    }

    /// A user message with media, kept in the order the user wrote it.
    fn appendUserMedia(self: *ChatHistory, text: []const u8, parts: []const chat_media.Part, attachments: []const chat_media.Attachment) !void {
        const a = self.arena.allocator();
        var images: std.ArrayListUnmanaged([]const u8) = .empty;
        var clips: std.ArrayListUnmanaged([]const u8) = .empty;
        const ordered = try a.alloc(generation.Message.ContentPart, parts.len);
        for (parts, ordered) |part, *out| out.* = switch (part) {
            .text => |segment| .{ .text = try a.dupe(u8, segment) },
            .media => |index| switch (attachments[index].kind) {
                .image => image: {
                    try images.append(a, try a.dupe(u8, attachments[index].bytes));
                    break :image .{ .image = images.items.len - 1 };
                },
                .audio => audio: {
                    try clips.append(a, try a.dupe(u8, attachments[index].bytes));
                    break :audio .{ .audio = clips.items.len - 1 };
                },
            },
        };
        try self.messages.append(a, .{
            .role = "user",
            .content = try a.dupe(u8, text),
            .image_bytes = if (images.items.len != 0) images.items else null,
            .audio_bytes = if (clips.items.len != 0) clips.items else null,
            .content_parts = ordered,
        });
    }

    fn appendAssistant(self: *ChatHistory, text: []const u8, reasoning: ?[]const u8) !void {
        const owned = try self.arena.allocator().dupe(u8, text);
        try self.messages.append(self.arena.allocator(), .{
            .role = "assistant",
            .content = owned,
            .reasoning_content = if (reasoning) |value| try self.arena.allocator().dupe(u8, value) else null,
        });
    }

    /// Drop the most recent message (used to roll back a user turn whose
    /// generation failed or whose prompt cannot fit the context window).
    fn popLast(self: *ChatHistory) void {
        if (self.messages.items.len > self.system_count) {
            _ = self.messages.pop();
            if (self.start > self.messages.items.len) self.start = self.messages.items.len;
        }
    }

    fn visibleCount(self: *const ChatHistory) usize {
        return self.system_count + (self.messages.items.len - self.start);
    }

    /// Copy the visible window (system messages plus everything from `start`)
    /// into `out`.
    fn collectVisible(self: *const ChatHistory, allocator: std.mem.Allocator, out: *std.ArrayListUnmanaged(generation.Message)) !void {
        out.clearRetainingCapacity();
        try out.ensureTotalCapacity(allocator, self.visibleCount());
        for (self.messages.items[0..self.system_count]) |msg| out.appendAssumeCapacity(msg);
        for (self.messages.items[self.start..]) |msg| out.appendAssumeCapacity(msg);
    }

    /// How many messages the next context trim should drop from the front of
    /// the visible window, preserving user/assistant alternation. Null when
    /// only the newest message (plus system) remains.
    fn nextTrimDrop(self: *const ChatHistory) ?usize {
        const remaining = self.messages.items.len - self.start;
        if (remaining <= 1) return null;
        const first = self.messages.items[self.start];
        if (remaining >= 3 and std.mem.eql(u8, first.role, "user")) {
            const second = self.messages.items[self.start + 1];
            if (std.mem.eql(u8, second.role, "assistant")) return 2;
        }
        return 1;
    }

    /// Drop old visible messages and rebuild the arena around the retained
    /// window. Advancing an index alone would keep every discarded turn alive
    /// for the lifetime of a long-running REPL.
    fn trimOldest(self: *ChatHistory, count: usize) !void {
        if (count == 0 or count > self.messages.items.len - self.start) return error.InvalidTrimCount;
        const retained_start = self.start + count;
        var replacement = std.heap.ArenaAllocator.init(self.arena.child_allocator);
        errdefer replacement.deinit();
        var retained = std.ArrayListUnmanaged(generation.Message).empty;
        const replacement_allocator = replacement.allocator();
        if (self.system_text) |sys| {
            // `system_text` is argv-owned rather than arena-owned so it remains
            // valid across both this rebuild and `/clear` arena resets.
            try retained.append(replacement_allocator, .{ .role = "system", .content = sys });
        }
        for (self.messages.items[retained_start..]) |msg| {
            try retained.append(replacement_allocator, .{
                .role = msg.role,
                .content = try replacement_allocator.dupe(u8, msg.content),
                .reasoning_content = if (msg.reasoning_content) |thought| try replacement_allocator.dupe(u8, thought) else null,
                .image_bytes = try dupeMedia(replacement_allocator, msg.image_bytes),
                .audio_bytes = try dupeMedia(replacement_allocator, msg.audio_bytes),
                .content_parts = if (msg.content_parts) |parts| parts: {
                    const copied = try replacement_allocator.alloc(generation.Message.ContentPart, parts.len);
                    for (parts, copied) |part, *out| out.* = switch (part) {
                        .text => |segment| .{ .text = try replacement_allocator.dupe(u8, segment) },
                        else => part,
                    };
                    break :parts copied;
                } else null,
            });
        }

        self.arena.deinit();
        self.arena = replacement;
        self.messages = retained;
        self.system_count = @intFromBool(self.system_text != null);
        self.start = self.system_count;
    }
};

fn dupeMedia(allocator: std.mem.Allocator, items: ?[]const []const u8) !?[]const []const u8 {
    const list = items orelse return null;
    const copied = try allocator.alloc([]const u8, list.len);
    for (list, copied) |bytes, *out| out.* = try allocator.dupe(u8, bytes);
    return copied;
}

/// Media attached with `/image`, `/audio` or a startup flag, waiting for the
/// next message.
const PendingMedia = struct {
    arena: std.heap.ArenaAllocator,
    items: std.ArrayListUnmanaged(chat_media.Attachment) = .empty,

    fn init(allocator: std.mem.Allocator) PendingMedia {
        return .{ .arena = std.heap.ArenaAllocator.init(allocator) };
    }

    fn deinit(self: *PendingMedia) void {
        self.arena.deinit();
    }

    fn clear(self: *PendingMedia) void {
        self.items = .empty;
        _ = self.arena.reset(.retain_capacity);
    }

    fn add(self: *PendingMedia, path: []const u8, kind: chat_media.Kind, support: ?chat_media.Support) !void {
        const a = self.arena.allocator();
        const attachment = try chat_media.load(a, path, kind, chat_media.Resolver.disk(), support);
        try self.items.append(a, attachment);
        echoAttachment(attachment);
    }
};

fn echoAttachment(attachment: chat_media.Attachment) void {
    switch (attachment.kind) {
        .image => if (@import("pipelines/image.zig").inspectEncodedForInference(attachment.bytes, null)) |info| {
            print("attached {s} ({d}x{d})\n", .{ attachment.name, info.width, info.height });
        } else |_| {
            print("attached {s} (image, {d} KB)\n", .{ attachment.name, attachment.bytes.len / 1024 });
        },
        .audio => print("attached {s} (audio, {d} KB)\n", .{ attachment.name, attachment.bytes.len / 1024 }),
    }
}

fn printMediaRefusal(err: anyerror) bool {
    switch (err) {
        error.UnsupportedImageInput => print("this model has no image encoder; nothing was sent\n", .{}),
        error.UnsupportedAudioInput => print("this model has no audio encoder; nothing was sent\n", .{}),
        error.FileNotFound => print("no such media file\n", .{}),
        error.UnexpectedMediaKind => print("that file is not the kind of media the command attaches (images: png jpg jpeg webp gif; audio: wav mp3 m4a)\n", .{}),
        else => return false,
    }
    return true;
}

/// Set from the SIGINT handler; polled by the token callback so Ctrl-C stops
/// the in-flight generation instead of killing the REPL. A second Ctrl-C
/// while the flag is still set exits the process.
var chat_interrupt = std.atomic.Value(bool).init(false);

fn handleSigint(_: std.posix.SIG) callconv(.c) void {
    if (chat_interrupt.swap(true, .acq_rel)) {
        // Only async-signal-safe work here (see the note in main.zig about
        // signal-context stop paths): exit() is a plain syscall.
        std.process.exit(130);
    }
}

fn installSigintHandler() void {
    if (builtin.os.tag == .windows) return;
    const act = std.posix.Sigaction{
        .handler = .{ .handler = handleSigint },
        .mask = std.posix.sigemptyset(),
        .flags = 0,
    };
    std.posix.sigaction(.INT, &act, null);
}

fn durationMillis(from: std.Io.Timestamp, to: std.Io.Timestamp) u64 {
    const nanos = std.Io.Timestamp.durationTo(from, to).nanoseconds;
    if (nanos <= 0) return 0;
    return @intCast(@divTrunc(nanos, std.time.ns_per_ms));
}

fn tokensPerSecond(tokens: usize, millis: u64) f64 {
    if (tokens == 0 or millis == 0) return 0.0;
    return @as(f64, @floatFromInt(tokens)) * 1000.0 / @as(f64, @floatFromInt(millis));
}

/// Returns ~/.antfly/inference/models if $HOME is set, otherwise ./models.
fn defaultModelsDir(allocator: std.mem.Allocator) []const u8 {
    if (platform.env.getenv("ANTFLY_INFERENCE_MODELS_DIR")) |value| return value;
    const home = platform.env.getenv("HOME") orelse return "./models";
    return std.fs.path.join(allocator, &.{ home, ".antfly", "inference", "models" }) catch "./models";
}

fn looksLikePath(name: []const u8) bool {
    return std.mem.startsWith(u8, name, "/") or
        std.mem.startsWith(u8, name, "./") or
        std.mem.startsWith(u8, name, "../") or
        std.mem.startsWith(u8, name, "~/");
}

fn printKnownAliases() void {
    print("known model aliases:\n", .{});
    for (registry_mod.friendly_aliases) |entry| {
        print("  {s:<16} -> {s}\n", .{ entry.alias, entry.ref });
    }
    print("or pass a HuggingFace reference (owner/name[:variant][@revision]) or a local model directory.\n", .{});
}

/// Resolve the positional model argument to a local model directory, pulling
/// the model from HuggingFace when it is not installed yet. Returned path is
/// allocator-owned.
fn resolveModelDir(allocator: std.mem.Allocator, io: std.Io, opts: Options) ![]const u8 {
    const name = opts.model;
    if (looksLikePath(name)) return try allocator.dupe(u8, name);

    const alias_ref = registry_mod.resolveFriendlyRef(name);
    if (alias_ref == null) {
        // Not a known alias: an existing directory wins before we try to
        // interpret the argument as a remote model reference.
        if (std.Io.Dir.cwd().access(io, name, .{})) |_| {
            return try allocator.dupe(u8, name);
        } else |_| {}
    }
    const ref_str = alias_ref orelse name;
    const ref = registry_mod.ModelRef.parse(ref_str) catch {
        print("unknown model: {s}\n\n", .{name});
        printKnownAliases();
        return error.InvalidArguments;
    };

    const models_dir = opts.models_dir orelse defaultModelsDir(allocator);
    // An installation of exactly this reference, in the repository container
    // or at its pre-container location. Hand-placed directories at the
    // install location are trusted as before.
    if (try registry_mod.installedModelDirAlloc(allocator, io, models_dir, ref)) |installed| return installed;
    const token = opts.hf_token orelse platform.env.getenv("HF_TOKEN");
    print("pulling {s}...\n", .{ref_str});
    var reg = registry_mod.ModelRegistry.init(allocator, models_dir);
    defer reg.deinit();
    try reg.pull(io, ref_str, .{ .token = token }, null, null, .auto);
    print("pull complete.\n", .{});
    return (try registry_mod.installedModelDirAlloc(allocator, io, models_dir, ref)) orelse error.ModelNotFound;
}

pub fn main(allocator: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    const opts = parseArgs(args) catch |err| switch (err) {
        error.HelpRequested => return,
        else => return err,
    };
    try native_backend_choice.validate(opts.backend);
    switch (opts.backend) {
        .auto, .native, .metal, .cuda => {},
        else => {
            print("chat supports --backend auto|native|metal|cuda\n", .{});
            return error.InvalidArguments;
        },
    }

    if (opts.prompt_cache) {
        print("--prompt-cache is not available in the streaming chat CLI yet\n", .{});
        return error.InvalidArguments;
    }
    if (opts.server_url) |server_url| {
        if (opts.prompt_lookup) return error.UnsupportedServerGenerateOption;
        return runServerChat(allocator, io, opts, server_url);
    }
    return runLocalChat(allocator, io, opts);
}

const LocalChatSession = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    model: *model_manager_mod.LoadedModel,
    model_dir: []const u8,
    gpt_config: gpt_mod.Config,
    tokenizer: tokenizer_mod.Tokenizer,
    cb: ops.ComputeBackend,
    run_budget: *runtime.tier.memory.RunBudget,
    kv_dtype: runtime.kv.pool.KvDType,
    kv_manager: *runtime.kv.manager.KvManager,
    kv_storage: *runtime.kv.storage_runtime.KvStorageRuntime,
    pool_id: runtime.kv.block.KvPoolId,
    effective_max_context: usize,
    print_timing: bool,
    ansi: bool,
    media: chat_media.Support = .{},

    fn promptBudget(self: *const LocalChatSession, params: ChatParams) usize {
        const reserved = @as(usize, @intCast(@max(params.max_tokens, 1))) + context_slack_tokens;
        if (self.effective_max_context <= reserved + 1) return 1;
        return self.effective_max_context - reserved;
    }

    /// Render the visible history and advance `history.start` until the
    /// prompt fits the context budget. Returns the messages to send, or null
    /// when even the newest user message alone does not fit (that message is
    /// rolled back so the user can retry with shorter input).
    fn planTurnMessages(
        self: *LocalChatSession,
        turn_allocator: std.mem.Allocator,
        history: *ChatHistory,
        params: ChatParams,
        visible: *std.ArrayListUnmanaged(generation.Message),
    ) !?[]const generation.Message {
        const budget = self.promptBudget(params);
        var dropped: usize = 0;
        while (true) {
            try history.collectVisible(turn_allocator, visible);
            const rendered = if (self.model.chat_tmpl) |tmpl|
                try tmpl.apply(turn_allocator, visible.items, true)
            else
                try generation.formatMessages(turn_allocator, visible.items);
            var encoded = try generation.encodePromptForGeneration(
                self.tokenizer,
                turn_allocator,
                rendered,
                budget + 1,
                self.model.manifest.add_bos_token,
                self.model.manifest.bos_token,
            );
            defer encoded.deinit();
            var token_count: usize = 0;
            while (token_count < encoded.attention_mask.len and encoded.attention_mask[token_count] != 0) : (token_count += 1) {}
            if (token_count <= budget) {
                if (dropped > 0) {
                    printDim(self.ansi, "(context full: dropped the {d} oldest messages)\n", .{dropped});
                }
                return visible.items;
            }
            if (history.nextTrimDrop()) |drop| {
                try history.trimOldest(drop);
                dropped += drop;
                continue;
            }
            printDim(self.ansi, "(message too long for the {d}-token context window; try shorter input or --max-context)\n", .{self.effective_max_context});
            history.popLast();
            return null;
        }
    }

    fn runTurn(self: *LocalChatSession, history: *ChatHistory, params: ChatParams) !void {
        if (params.reasoning_effort != null) return error.UnsupportedReasoningEffort;
        var turn_arena = std.heap.ArenaAllocator.init(self.allocator);
        defer turn_arena.deinit();
        const turn_allocator = turn_arena.allocator();

        var visible = std.ArrayListUnmanaged(generation.Message).empty;
        const messages = (try self.planTurnMessages(turn_allocator, history, params, &visible)) orelse return;

        chat_interrupt.store(false, .release);
        var decode_state = generation.NativeDecodeState.initPaged(
            self.allocator,
            self.kv_manager,
            self.pool_id,
            self.model.shared_moe_cache,
        );
        decode_state.kv_storage = self.kv_storage;
        defer decode_state.deinit();

        var printer = StreamPrinter{ .io = self.io };
        var pipeline = generation.NativeGenerationPipeline{
            .allocator = self.allocator,
            .io = self.io,
            .cb = self.cb,
            .session = self.model.session,
            .media_run_budget = self.run_budget,
            .gpt_config = self.gpt_config,
            .kv_dtype = self.kv_dtype,
            .shared_moe_cache = self.model.shared_moe_cache,
            .tokenizer = self.tokenizer,
            .add_bos_token = self.model.manifest.add_bos_token,
            .bos_token = self.model.manifest.bos_token,
            .chat_template = self.model.chat_tmpl,
            .print_timing = self.print_timing,
            .model_dir = self.model_dir,
            .gguf_projector_path = self.model.manifest.gguf_projector_path,
            .decode_state = &decode_state,
            .continue_ctx = @ptrCast(&printer),
            .continue_fn = StreamPrinter.shouldContinue,
        };
        const config = generation.GenerationConfig{
            .max_tokens = params.max_tokens,
            .prompt_lookup = params.prompt_lookup,
            .speculative_k = params.speculative_k,
            .speculation_policy = params.speculation_policy,
            .temperature = params.temperature,
            .top_p = params.top_p,
            .top_k = params.top_k,
            .repetition_penalty = params.repetition_penalty,
        };

        try streamLocalTurn(self.io, self.ansi, history, &printer, &pipeline, messages, config);
    }

    fn mediaSupport(self: *LocalChatSession) ?chat_media.Support {
        return self.media;
    }

    fn showInfo(self: *LocalChatSession, params: ChatParams) void {
        print("model: {s}\n", .{self.model_dir});
        print("backend: {s}\n", .{@tagName(self.model.session.backend())});
        print("family: {s}  layers: {d}  model context: {d}  chat context: {d}\n", .{
            @tagName(self.gpt_config.family),
            self.gpt_config.num_hidden_layers,
            self.gpt_config.max_position_embeddings,
            self.effective_max_context,
        });
        print("params: temperature={d:.2} top-p={d:.2} top-k={d} max-tokens={d} repetition-penalty={d:.2}\n", .{
            params.temperature,
            params.top_p,
            params.top_k,
            params.max_tokens,
            params.repetition_penalty,
        });
        print("prompt cache: unavailable in streaming chat\n", .{});
    }
};

fn streamLocalTurn(io: std.Io, ansi: bool, history: *ChatHistory, printer: *StreamPrinter, pipeline: anytype, messages: []const generation.Message, config: generation.GenerationConfig) !void {
    const turn_started_at = std.Io.Timestamp.now(io, .awake);
    var result = pipeline.generateStreaming(messages, config, @ptrCast(printer), StreamPrinter.onToken) catch |err| {
        if (err == error.Cancelled and chat_interrupt.load(.acquire)) return error.ChatInterrupted;
        return err;
    };
    defer result.deinit();
    const turn_finished_at = std.Io.Timestamp.now(io, .awake);
    if (!printer.wrote_text and result.text.len > 0) {
        print("{s}", .{result.text});
    }
    if (!printer.wrote_text and result.text.len == 0 and result.tokens_used > 0) {
        printDim(ansi, "(the model produced {d} private thought-channel tokens and no public reply)", .{result.tokens_used});
    }
    print("\n", .{});
    // `ANTFLY_QWEN4_OPS_DUMP_IDS=1`: print the exact greedy token ids this
    // turn produced, so `qwen4 generate`'s ids can be diffed against the
    // hand-built session's instead of comparing decoded text (which hides a
    // divergence that still decodes to the same bytes, or masks one that
    // doesn't).
    if (@import("antfly_platform").env.getenvBool("ANTFLY_QWEN4_OPS_DUMP_IDS")) {
        if (result.token_ids) |ids| {
            print("[ids]", .{});
            for (ids) |id| print(" {d}", .{id});
            print("\n", .{});
        }
    }

    const interrupted = chat_interrupt.load(.acquire);
    const ttft_ms: ?u64 = if (printer.first_token_at) |at| durationMillis(turn_started_at, at) else null;
    printTurnFooter(ansi, &result, ttft_ms, durationMillis(turn_started_at, turn_finished_at), interrupted);
    chat_interrupt.store(false, .release);

    try history.appendAssistant(result.text, result.reasoning_text);
}

fn runResidentChat(comptime Pipeline: type, allocator: std.mem.Allocator, io: std.Io, opts: Options, model: *model_manager_mod.LoadedModel, resident: anytype, context_limit: usize) !void {
    const is_qwen4 = Pipeline == Qwen4.Pipeline;
    if (!is_qwen4 and opts.cache_dtype != null) return error.UnsupportedCacheDType;
    const Runner = struct {
        allocator: std.mem.Allocator,
        io: std.Io,
        model: *model_manager_mod.LoadedModel,
        resident: @TypeOf(resident),
        max_context: usize,

        fn runTurn(self: *@This(), history: *ChatHistory, params: ChatParams) !void {
            const output: usize = @intCast(params.max_tokens);
            if (output > self.max_context) return error.InferenceInputTokensExceeded;
            const config: generation.GenerationConfig = .{
                .max_tokens = params.max_tokens,
                .prompt_lookup = params.prompt_lookup,
                .speculative_k = params.speculative_k,
                .speculation_policy = params.speculation_policy,
                .temperature = params.temperature,
                .repetition_penalty = params.repetition_penalty,
                .top_k = params.top_k,
                .top_p = params.top_p,
                .cache_dtype = params.cache_dtype,
                .reasoning_effort = if (params.reasoning_effort) |level| level.wire() else null,
            };
            var messages = std.ArrayListUnmanaged(generation.Message).empty;
            defer messages.deinit(self.allocator);
            var pipeline = while (true) {
                try history.collectVisible(self.allocator, &messages);
                break Pipeline.init(self.allocator, self.resident, self.model.session, self.model.getTokenizer(), .{}, messages.items, config, self.max_context - output + 1) catch |err| {
                    if (err != error.InferenceInputTokensExceeded) return err;
                    const drop = history.nextTrimDrop() orelse return err;
                    try history.trimOldest(drop);
                    continue;
                };
            };
            defer pipeline.deinit();
            var printer = StreamPrinter{ .io = self.io };
            pipeline.continue_ctx = @ptrCast(&printer);
            pipeline.continue_fn = StreamPrinter.shouldContinue;
            try streamLocalTurn(self.io, supportsAnsi(self.io), history, &printer, &pipeline, messages.items, config);
        }

        /// Inkling 2 has a vision encoder; Qwen4 here is text only.
        fn mediaSupport(_: *@This()) ?chat_media.Support {
            return if (is_qwen4) .{} else .{ .image = true };
        }

        fn showInfo(self: *@This(), params: ChatParams) void {
            const default_effort = ChatEffort{ .name = if (is_qwen4) "off" else "none" };
            print("{s} {s}, context {d}", .{
                if (is_qwen4) "Qwen4" else "Inkling 2 Mini",
                if (self.model.session.backend() == .cuda) "CUDA" else "Metal",
                self.max_context,
            });
            if (is_qwen4) print(", KV {s}", .{params.cache_dtype orelse "f16"});
            print(", reasoning effort {f}, max tokens {d}\n", .{ params.reasoning_effort orelse default_effort, params.max_tokens });
        }
    };
    var session = Runner{
        .allocator = allocator,
        .io = io,
        .model = model,
        .resident = resident,
        .max_context = @min(if (opts.max_context != 0) opts.max_context else if (is_qwen4) hard_max_context else default_max_context, context_limit),
    };
    var history = try ChatHistory.init(allocator, opts.system);
    defer history.deinit();
    var params = ChatParams.fromOptions(opts, 0);
    params.effort_model = if (is_qwen4) .qwen4 else .inkling2;
    if (params.reasoning_effort) |level| try level.validate(params.effort_model);
    installSigintHandler();
    session.showInfo(params);
    return runRepl(allocator, io, &history, &params, &session, opts.startupMedia());
}

const StreamPrinter = struct {
    io: std.Io,
    first_token_at: ?std.Io.Timestamp = null,
    wrote_text: bool = false,

    fn shouldContinue(_: *anyopaque) bool {
        return !chat_interrupt.load(.acquire);
    }

    fn onToken(raw_ctx: *anyopaque, token_text: []const u8) bool {
        const self: *@This() = @ptrCast(@alignCast(raw_ctx));
        if (chat_interrupt.load(.acquire)) return false;
        if (token_text.len > 0) {
            if (self.first_token_at == null) {
                self.first_token_at = std.Io.Timestamp.now(self.io, .awake);
            }
            print("{s}", .{token_text});
            self.wrote_text = true;
        }
        return true;
    }
};

fn printDim(ansi: bool, comptime fmt: []const u8, args: anytype) void {
    if (ansi) {
        print("\x1b[2m" ++ fmt ++ "\x1b[0m", args);
    } else {
        print(fmt, args);
    }
}

fn printTurnFooter(
    ansi: bool,
    result: *const generation.GenerationResult,
    ttft_ms: ?u64,
    total_ms: u64,
    interrupted: bool,
) void {
    // When a session omits stage timings, exclude prefill using the first
    // visible token as the start of the decode span.
    const decode_ms = if (result.timing_ms) |timing| timing.decode else if (ttft_ms) |ttft| total_ms -| ttft else total_ms;
    const reason = if (interrupted) "interrupted" else result.finish_reason;
    if (ttft_ms) |ttft| {
        printDim(ansi, "({d} tok \u{b7} {d:.1} tok/s \u{b7} ttft {d}ms \u{b7} {d} prompt / {d} cached \u{b7} {s})\n", .{
            result.tokens_used,
            tokensPerSecond(result.tokens_used, decode_ms),
            ttft,
            result.prompt_tokens,
            result.cached_prompt_tokens,
            reason,
        });
    } else {
        printDim(ansi, "({d} tok \u{b7} {d:.1} tok/s \u{b7} {d} prompt / {d} cached \u{b7} {s})\n", .{
            result.tokens_used,
            tokensPerSecond(result.tokens_used, decode_ms),
            result.prompt_tokens,
            result.cached_prompt_tokens,
            reason,
        });
    }
}

fn printReplHelp() void {
    print(
        \\slash commands:
        \\  /bye, /exit, /quit      leave the chat
        \\  /clear                  reset conversation history
        \\  /set <param> <value>    temperature, top-p, top-k, max-tokens, repetition-penalty, reasoning-effort
        \\  /show                   model, parameter, and prompt-cache info
        \\  /image <path>           attach an image to your next message
        \\  /audio <path>           attach an audio clip to your next message
        \\
        \\media: a path to an existing image (png jpg jpeg webp gif) or audio clip
        \\(wav mp3 m4a) inside a message is sent in its place; quoted, escaped
        \\(My\ Shots) and ~ paths work. Start a token with \ to keep it as text.
        \\  /help                   this list
        \\  """                     begin/end multi-line input
        \\
    , .{});
}

fn runLocalChat(allocator: std.mem.Allocator, io: std.Io, opts: Options) !void {
    const model_dir = try resolveModelDir(allocator, io, opts);
    defer allocator.free(model_dir);

    var session_manager = backends.SessionManager.initWithIo(allocator, io);
    // The chat process owns its native calls (the Gemma 4 A4B runtime).
    session_manager.native_call_policy = .in_process;
    session_manager.process_termination_available = false;
    session_manager.load_inkling2_draft = !opts.prompt_lookup;
    native_backend_choice.configureSessionPreference(&session_manager, opts.backend);
    var model_manager = model_manager_mod.ModelManager.init(allocator, session_manager);
    defer model_manager.deinit();

    const load_started_at = std.Io.Timestamp.now(io, .awake);
    print("loading {s}...\n", .{model_dir});
    const model = try model_manager.loadFromDir(model_dir);
    const load_finished_at = std.Io.Timestamp.now(io, .awake);

    if (InklingOps.Runtime.fromSession(model.session)) |planned|
        return runResidentChat(InklingOps.Pipeline, allocator, io, opts, model, planned, planned.model.text.model_max_length);
    if (comptime build_options.enable_cuda) {
        if (Qwen4.Runtime.fromSession(model.session)) |resident| {
            const core = @import("architectures/qwen4_graph.zig");
            const limit: usize = if (std.mem.eql(u8, opts.cache_dtype orelse "", "fp8")) core.fp8_max_ctx else core.max_ctx;
            return runResidentChat(Qwen4.Pipeline, allocator, io, opts, model, resident, limit);
        }
        if (InklingCuda.Runtime.fromSession(model.session)) |resident|
            return runResidentChat(InklingCuda.Pipeline, allocator, io, opts, model, resident, resident.model.text.model_max_length);
    }
    if (comptime build_options.enable_metal) {
        if (InklingMetal.Runtime.fromSession(model.session)) |resident|
            return runResidentChat(InklingMetal.ServingPipeline, allocator, io, opts, model, resident, resident.model.text.model_max_length);
    }
    if (opts.cache_dtype != null) return error.UnsupportedCacheDType;
    const gpt_config = session_factory.getGptConfig(model.session) orelse {
        print("{s} is not a generative model\n", .{model_dir});
        return error.InvalidModelForGeneration;
    };
    const tokenizer = model.getTokenizer();

    const backend_kind: runtime.kv.pool.BackendKind = switch (model.session.backend()) {
        .native => .native,
        .metal => .metal,
        .cuda => .cuda,
        else => {
            print("chat requires a native, metal, or cuda generation backend (model loaded as {s})\n", .{@tagName(model.session.backend())});
            return error.UnsupportedChatBackend;
        },
    };

    const model_context: usize = if (gpt_config.max_position_embeddings > 0)
        @intCast(gpt_config.max_position_embeddings)
    else
        hard_max_context;
    var effective_max_context: usize = if (opts.max_context > 0)
        opts.max_context
    else
        @min(model_context, default_max_context);
    effective_max_context = @min(effective_max_context, @min(model_context, hard_max_context));

    const requested_kv_dtype = session_factory.recommendedKvDTypeForSession(model.session, backend_kind);
    const kv_dtype = native_generate.effectiveGenerationKvDType(
        requested_kv_dtype,
        backend_kind,
        gpt_config,
        effective_max_context,
        @intCast(@max(opts.max_tokens, 1)),
    );

    const budget_class: runtime.tier.memory.BackendClass = if (backend_kind != .native) .gpu else .cpu;
    const budget_limits = try session_factory.resolveBudgetLimitsForSessions(&.{model.session}, runtime.tier.memory.defaultLimitsForBackend(budget_class), .{});
    var run_budget = runtime.tier.memory.RunBudget.init(budget_limits);
    // Chat can change temperature and output length between turns.
    const component: runtime.tier.memory.GptGenerationBudgetComponent = .{
        .backend = backend_kind,
        .kv_dtype = kv_dtype,
        .config = gpt_config,
        .verification = generation.promptLookupWorkspace(backend_kind, gpt_config, .{
            .prompt_lookup = opts.prompt_lookup,
            .speculation_policy = opts.speculation_policy,
            .speculative_k = opts.speculative_k,
            .temperature = 0,
            .max_tokens = 1 + runtime.tier.memory.generation_max_speculative_k,
        }, false),
    };
    run_budget.reserveEstimate(try component.estimate(
        effective_max_context,
        @intCast(@max(opts.max_tokens, 1)),
        256,
    )) catch |err| {
        if (err == error.MemoryBudgetExceeded) {
            print("model does not fit the inference memory budget at --max-context {d}; try a smaller --max-context\n", .{effective_max_context});
        }
        return err;
    };

    var cb = session_factory.getComputeBackendWithBudget(model.session, allocator, &run_budget) catch |err| {
        if (err == error.MemoryBudgetExceeded) {
            print("model does not fit the inference memory budget; try a smaller --max-context\n", .{});
        }
        return err;
    };
    defer cb.deinit();

    const sliding_trim_forced = platform.env.getenvBool("ANTFLY_INFERENCE_KV_SLIDING_TRIM");
    const sliding_window_size = gpt_config.kvPoolSlidingWindowSize(sliding_trim_forced);
    const pool_config: runtime.kv.pool.KvPoolConfig = .{
        .backend = backend_kind,
        .dtype = kv_dtype,
        .page_size_tokens = 16,
        .num_layers_packed = @intCast(gpt_config.num_hidden_layers),
        .num_kv_heads = gpt_config.maxKvHeads(),
        .head_dim = gpt_config.maxHeadDim(),
        .sliding_window_size = sliding_window_size,
    };

    var kv_manager = runtime.kv.manager.KvManager.init(allocator);
    defer kv_manager.deinit();
    const pool_id = try kv_manager.addPool(pool_config);
    var kv_storage = try runtime.kv.storage_runtime.KvStorageRuntime.init(allocator, pool_config);
    defer kv_storage.deinit();
    try cb.provisionKvDeviceWriteHook(&kv_storage);

    const ansi = supportsAnsi(io);
    print("loaded ({s}, {d}ms). Type /help for commands, /bye to exit.\n", .{
        @tagName(model.session.backend()),
        durationMillis(load_started_at, load_finished_at),
    });

    var session = LocalChatSession{
        .allocator = allocator,
        .io = io,
        .model = model,
        .model_dir = model_dir,
        .gpt_config = gpt_config,
        .tokenizer = tokenizer,
        .cb = cb,
        .run_budget = &run_budget,
        .kv_dtype = kv_dtype,
        .kv_manager = &kv_manager,
        .kv_storage = &kv_storage,
        .pool_id = pool_id,
        .effective_max_context = effective_max_context,
        .print_timing = opts.print_timing,
        .ansi = ansi,
        .media = localMediaSupport(allocator, model, gpt_config),
    };

    var history = try ChatHistory.init(allocator, opts.system);
    defer history.deinit();
    var params = ChatParams.fromOptions(opts, 0.7);

    installSigintHandler();
    try runRepl(allocator, io, &history, &params, &session, opts.startupMedia());
}

/// What a generation model's projector (or built-in vision config) takes.
fn localMediaSupport(allocator: std.mem.Allocator, model: *model_manager_mod.LoadedModel, config: gpt_mod.Config) chat_media.Support {
    const projector = @import("architectures/projector_format.zig");
    if (model.manifest.gguf_projector_path) |path| {
        const kind = projector.detectPath(allocator, path) catch return .{ .image = config.isMultimodal() };
        return switch (kind) {
            .clip_gemma4_image_audio => .{ .image = true, .audio = true },
            .clip_gemma4_audio => .{ .audio = true },
            .unknown => .{ .image = config.isMultimodal() },
            else => .{ .image = true },
        };
    }
    return .{ .image = config.isMultimodal() };
}

fn supportsAnsi(io: std.Io) bool {
    return std.Io.File.stderr().supportsAnsiEscapeCodes(io) catch false;
}

/// The REPL loop. `runner` provides `runTurn(history, params)` and
/// `showInfo(params)`; a stub runner keeps this testable without a model.
fn runRepl(
    allocator: std.mem.Allocator,
    io: std.Io,
    history: *ChatHistory,
    params: *ChatParams,
    runner: anytype,
    startup: []const StartupMedia,
) !void {
    var pending = PendingMedia.init(allocator);
    defer pending.deinit();
    for (startup) |media| pending.add(media.path, media.kind, runner.mediaSupport()) catch |err| {
        if (!printMediaRefusal(err)) print("cannot attach {s}: {s}\n", .{ media.path, @errorName(err) });
        return err;
    };
    var stdin_buf: [64 * 1024]u8 = undefined;
    // readerStreaming: piped stdin stats as size 0, so the positional
    // File.reader would report EOF immediately (scripted use, smoke tests).
    var stdin_reader = std.Io.File.stdin().readerStreaming(io, &stdin_buf);
    const stdin = &stdin_reader.interface;

    var multiline: ?std.ArrayListUnmanaged(u8) = null;
    defer if (multiline) |*buf| buf.deinit(allocator);

    while (true) {
        if (multiline == null) print(">>> ", .{}) else print("... ", .{});
        const line = (stdin.takeDelimiter('\n') catch |err| switch (err) {
            error.StreamTooLong => {
                print("input line too long\n", .{});
                return err;
            },
            else => return err,
        }) orelse break;

        if (multiline) |*buf| {
            const trimmed = std.mem.trim(u8, line, " \t\r");
            if (std.mem.eql(u8, trimmed, "\"\"\"")) {
                const message = std.mem.trim(u8, buf.items, " \t\r\n");
                if (message.len > 0) {
                    try submitMessage(history, params.*, runner, message, &pending);
                }
                buf.deinit(allocator);
                multiline = null;
            } else {
                try buf.appendSlice(allocator, line);
                try buf.append(allocator, '\n');
            }
            continue;
        }

        switch (classifyReplLine(line)) {
            .empty => continue,
            .multiline_toggle => {
                multiline = .empty;
            },
            .message => |text| try submitMessage(history, params.*, runner, text, &pending),
            .command => |cmd| switch (cmd) {
                .bye => break,
                .clear => {
                    try history.clear();
                    pending.clear();
                    print("conversation cleared\n", .{});
                },
                .attach => |media| pending.add(media.path, media.kind, runner.mediaSupport()) catch |err| {
                    if (!printMediaRefusal(err)) print("cannot attach {s}: {s}\n", .{ media.path, @errorName(err) });
                },
                .show => runner.showInfo(params.*),
                .help => printReplHelp(),
                .set => |set| {
                    applySet(params, set.param, set.value) catch {
                        print("usage: /set <temperature|top-p|top-k|max-tokens|repetition-penalty|reasoning-effort> <value>\n", .{});
                        continue;
                    };
                    print("{s} = {s}\n", .{ set.param, set.value });
                },
                .unknown => |raw| {
                    print("unknown command: {s} (try /help)\n", .{raw});
                },
            },
        }
    }
}

fn submitMessage(history: *ChatHistory, params: ChatParams, runner: anytype, text: []const u8, pending: *PendingMedia) !void {
    var scratch = std.heap.ArenaAllocator.init(history.arena.child_allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const parsed = chat_media.parse(a, text, chat_media.Resolver.disk(), runner.mediaSupport()) catch |err| {
        if (printMediaRefusal(err)) return;
        return err;
    };
    if (pending.items.items.len == 0 and parsed.attachments.len == 0) {
        try history.appendUser(text);
    } else {
        // Attached media goes first, then the message in the order written.
        const offset = pending.items.items.len;
        const attachments = try a.alloc(chat_media.Attachment, offset + parsed.attachments.len);
        @memcpy(attachments[0..offset], pending.items.items);
        @memcpy(attachments[offset..], parsed.attachments);
        const parts = try a.alloc(chat_media.Part, offset + parsed.parts.len);
        for (parts[0..offset], 0..) |*part, index| part.* = .{ .media = index };
        for (parsed.parts, parts[offset..]) |part, *out| out.* = switch (part) {
            .text => part,
            .media => |index| .{ .media = index + offset },
        };
        for (parsed.attachments) |attachment| echoAttachment(attachment);
        try history.appendUserMedia(parsed.text, parts, attachments);
        pending.clear();
    }
    runner.runTurn(history, params) catch |err| {
        history.popLast();
        if (err == error.ChatInterrupted) {
            chat_interrupt.store(false, .release);
            print("\n", .{});
            return;
        }
        print("generation failed: {s}\n", .{@errorName(err)});
    };
}

const ServerChatSession = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    http: *httpx.Client,
    url: []const u8,
    model_name: []const u8,
    backend: native_backend_choice.Choice,
    effective_max_context: usize,
    ansi: bool,

    fn requestWithInterrupt(
        self: *ServerChatSession,
        body: []const u8,
        writer: *native_generate.ServerGenerateSseWriter,
    ) !httpx.Response {
        const headers = [_][2][]const u8{
            .{ "Accept", "text/event-stream" },
        };
        return self.http.requestToWriter(.POST, self.url, .{
            .json = body,
            .headers = &headers,
            .timeout_ms = 300_000,
            .cancellation = .fromAtomic(&chat_interrupt),
        }, writer, null, null) catch |err| {
            if (err == error.Cancelled and chat_interrupt.load(.acquire)) return error.ChatInterrupted;
            return err;
        };
    }

    fn promptBudget(self: *const ServerChatSession, params: ChatParams) usize {
        const reserved = @as(usize, @intCast(@max(params.max_tokens, 1))) + context_slack_tokens;
        if (self.effective_max_context <= reserved + 1) return 1;
        return self.effective_max_context - reserved;
    }

    /// A tokenizer is owned by the remote server, so use a deliberately
    /// conservative upper bound: a byte can become at most one byte-fallback
    /// token, with fixed room for chat-template role markers per message.
    fn estimatedPromptTokenUpperBound(messages: []const generation.Message) usize {
        var total: usize = 32;
        for (messages) |msg| total +|= msg.textBytes() +| 16;
        return total;
    }

    fn planTurnMessages(
        self: *ServerChatSession,
        turn_allocator: std.mem.Allocator,
        history: *ChatHistory,
        params: ChatParams,
        visible: *std.ArrayListUnmanaged(generation.Message),
    ) !?[]const generation.Message {
        const budget = self.promptBudget(params);
        var dropped: usize = 0;
        while (true) {
            try history.collectVisible(turn_allocator, visible);
            if (estimatedPromptTokenUpperBound(visible.items) <= budget) {
                if (dropped > 0) {
                    printDim(self.ansi, "(context full: dropped the {d} oldest messages)\n", .{dropped});
                }
                return visible.items;
            }
            if (history.nextTrimDrop()) |drop| {
                try history.trimOldest(drop);
                dropped += drop;
                continue;
            }
            printDim(self.ansi, "(message too long for the {d}-token server context budget; try shorter input or --max-context)\n", .{self.effective_max_context});
            history.popLast();
            return null;
        }
    }

    fn runTurn(self: *ServerChatSession, history: *ChatHistory, params: ChatParams) !void {
        var turn_arena = std.heap.ArenaAllocator.init(self.allocator);
        defer turn_arena.deinit();
        const turn_allocator = turn_arena.allocator();

        var visible = std.ArrayListUnmanaged(generation.Message).empty;
        const planned = (try self.planTurnMessages(turn_allocator, history, params, &visible)) orelse return;
        var messages = try turn_allocator.alloc(api.ChatMessage, planned.len);
        for (planned, 0..) |msg, i| {
            const role: api.Role = if (std.mem.eql(u8, msg.role, "assistant"))
                .assistant
            else if (std.mem.eql(u8, msg.role, "system"))
                .system
            else
                .user;
            messages[i] = .{
                .role = role,
                .content = if (msg.content_parts) |parts| try serverContentParts(turn_allocator, msg, parts) else .{ .string = msg.content },
                .reasoning_content = msg.reasoning_content,
            };
        }

        const request = makeServerGenerateRequest(self.model_name, messages, params, self.backend);
        const body = try httpx.json.Json.stringify(turn_allocator, request);

        var thought = std.ArrayListUnmanaged(u8).empty;
        defer thought.deinit(self.allocator);
        var capture = std.ArrayListUnmanaged(u8).empty;
        var stream_writer = native_generate.ServerGenerateSseWriter{
            .allocator = self.allocator,
            .capture = &capture,
            .reasoning_capture = &thought,
        };
        defer capture.deinit(self.allocator);
        defer stream_writer.deinit();

        chat_interrupt.store(false, .release);
        const started_at = std.Io.Timestamp.now(self.io, .awake);
        var resp = self.requestWithInterrupt(body, &stream_writer) catch |err| {
            if (err != error.ChatInterrupted) return err;
            const finished_at = std.Io.Timestamp.now(self.io, .awake);
            print("\n", .{});
            printDim(self.ansi, "({d}ms \u{b7} interrupted)\n", .{durationMillis(started_at, finished_at)});
            chat_interrupt.store(false, .release);
            if (capture.items.len == 0) return error.ChatInterrupted;
            try history.appendAssistant(capture.items, if (thought.items.len == 0) null else thought.items);
            return;
        };
        defer resp.deinit();
        const finished_at = std.Io.Timestamp.now(self.io, .awake);
        chat_interrupt.store(false, .release);

        if (!resp.ok()) {
            if (stream_writer.buffer.items.len > 0) {
                print("server_error status={d} body={s}\n", .{ resp.status.code, stream_writer.buffer.items });
            } else {
                print("server_error status={d}\n", .{resp.status.code});
            }
            return error.GenerateRequestFailed;
        }
        try stream_writer.finish();
        if (stream_writer.stream_error) return error.GenerateRequestFailed;

        print("\n", .{});
        const finish_reason = if (stream_writer.finish_reason) |reason| @tagName(reason) else "unknown";
        printDim(self.ansi, "({d}ms \u{b7} {s})\n", .{ durationMillis(started_at, finished_at), finish_reason });

        try history.appendAssistant(capture.items, if (thought.items.len == 0) null else thought.items);
    }

    /// The server checks media against the model it loads.
    fn mediaSupport(_: *ServerChatSession) ?chat_media.Support {
        return null;
    }

    fn showInfo(self: *ServerChatSession, params: ChatParams) void {
        if (params.reasoning_effort) |level| print("reasoning effort: {f}\n", .{level});
        print("server: {s}\n", .{self.url});
        print("model: {s}\n", .{self.model_name});
        print("backend: {s}  context: {d}\n", .{
            @tagName(self.backend),
            self.effective_max_context,
        });
        print("params: temperature={d:.2} top-p={d:.2} top-k={d} max-tokens={d} repetition-penalty={d:.2}\n", .{
            params.temperature,
            params.top_p,
            params.top_k,
            params.max_tokens,
            params.repetition_penalty,
        });
    }
};

/// A message with media as ordered `text` and `media` parts.
fn serverContentParts(allocator: std.mem.Allocator, msg: generation.Message, parts: []const generation.Message.ContentPart) !std.json.Value {
    var array = std.json.Array.init(allocator);
    for (parts) |part| {
        var object: std.json.ObjectMap = .empty;
        switch (part) {
            .text => |text| {
                try object.put(allocator, "type", .{ .string = "text" });
                try object.put(allocator, "text", .{ .string = text });
            },
            .image, .audio => {
                const kind: chat_media.Kind = if (part == .image) .image else .audio;
                const list = (if (kind == .image) msg.image_bytes else msg.audio_bytes) orelse return error.InvalidMessageMedia;
                const index = if (part == .image) part.image else part.audio;
                if (index >= list.len) return error.InvalidMessageMedia;
                const bytes = list[index];
                const encoded = try allocator.alloc(u8, std.base64.standard.Encoder.calcSize(bytes.len));
                _ = std.base64.standard.Encoder.encode(encoded, bytes);
                try object.put(allocator, "type", .{ .string = "media" });
                try object.put(allocator, "data", .{ .string = encoded });
                try object.put(allocator, "mime_type", .{ .string = chat_media.sniffMime(bytes, kind) });
            },
        }
        try array.append(.{ .object = object });
    }
    return .{ .array = array };
}

fn serverBackendOverride(choice: native_backend_choice.Choice) ?api.ModelBackend {
    return switch (choice) {
        .auto => null,
        .native => .native,
        .metal => .metal,
        .cuda => .cuda,
        .xla, .webgpu => unreachable,
    };
}

fn makeServerGenerateRequest(
    model_name: []const u8,
    messages: []const api.ChatMessage,
    params: ChatParams,
    backend: native_backend_choice.Choice,
) api.GenerateRequest {
    return .{
        .model = model_name,
        .messages = messages,
        .max_tokens = params.max_tokens,
        .temperature = params.temperature,
        .top_p = params.top_p,
        .top_k = params.top_k,
        .repetition_penalty = params.repetition_penalty,
        .backend = serverBackendOverride(backend),
        .cache_dtype = params.cache_dtype,
        .reasoning_effort = if (params.reasoning_effort) |level| level.wire() else null,
        .stream = true,
    };
}

fn runServerChat(allocator: std.mem.Allocator, io: std.Io, opts: Options, server_url: []const u8) !void {
    if (opts.models_dir != null or opts.hf_token != null) {
        print("--models-dir and --token apply only to local chat and cannot be used with --server\n", .{});
        return error.InvalidArguments;
    }
    const resolved_ref = registry_mod.resolveFriendlyRef(opts.model) orelse opts.model;
    const model_name = resolved_ref;

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    var http = httpx.Client.init(allocator, io_impl.io());
    defer http.deinit();

    const url = try native_generate.generateEndpointUrl(allocator, server_url);
    defer allocator.free(url);

    var session = ServerChatSession{
        .allocator = allocator,
        .io = io,
        .http = &http,
        .url = url,
        .model_name = model_name,
        .backend = opts.backend,
        .effective_max_context = @min(if (opts.max_context > 0) opts.max_context else default_max_context, hard_max_context),
        .ansi = supportsAnsi(io),
    };

    var history = try ChatHistory.init(allocator, opts.system);
    defer history.deinit();
    var params = ChatParams.fromOptions(opts, if (opts.reasoning_effort != null or opts.cache_dtype != null) 0 else 0.7);

    print("chatting with {s} via {s}. Type /help for commands, /bye to exit.\n", .{ model_name, server_url });
    installSigintHandler();
    try runRepl(allocator, io, &history, &params, &session, opts.startupMedia());
}

fn parseArgs(args: []const []const u8) !Options {
    if (args.len < 1) {
        printUsage();
        return error.InvalidArguments;
    }
    if (std.mem.eql(u8, args[0], "--help") or std.mem.eql(u8, args[0], "-h")) {
        printUsage();
        return error.HelpRequested;
    }

    var opts = Options{ .model = args[0] };
    var i: usize = 1;
    while (i < args.len) : (i += 1) {
        const arg = args[i];
        if (std.mem.eql(u8, arg, "--backend")) {
            i += 1;
            if (i >= args.len) return error.MissingBackendValue;
            opts.backend = native_backend_choice.parse(args[i]) orelse return error.InvalidBackend;
        } else if (std.mem.eql(u8, arg, "--max-tokens")) {
            i += 1;
            if (i >= args.len) return error.MissingMaxTokens;
            opts.max_tokens = try std.fmt.parseInt(i32, args[i], 10);
            if (opts.max_tokens < 1) return error.InvalidArguments;
        } else if (std.mem.eql(u8, arg, "--prompt-lookup")) {
            opts.prompt_lookup = true;
        } else if (std.mem.eql(u8, arg, "--speculative-k")) {
            i += 1;
            if (i >= args.len) return error.InvalidSpeculativeK;
            opts.speculative_k = try std.fmt.parseInt(u32, args[i], 10);
            if (opts.speculative_k == 0 or opts.speculative_k > 16) return error.InvalidSpeculativeK;
        } else if (std.mem.eql(u8, arg, "--speculation-policy")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            opts.speculation_policy = generation.parseSpeculationPolicy(args[i]) orelse return error.InvalidArguments;
        } else if (std.mem.eql(u8, arg, "--cache-dtype")) {
            i += 1;
            if (i >= args.len or !(std.mem.eql(u8, args[i], "fp8") or std.mem.eql(u8, args[i], "f16"))) return error.InvalidArguments;
            opts.cache_dtype = args[i];
        } else if (std.mem.eql(u8, arg, "--max-context")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            opts.max_context = try std.fmt.parseInt(usize, args[i], 10);
            if (opts.max_context < 256 or opts.max_context > hard_max_context) return error.InvalidArguments;
        } else if (std.mem.eql(u8, arg, "--reasoning-effort")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            opts.reasoning_effort = ChatEffort.parse(args[i]) catch return error.InvalidArguments;
        } else if (std.mem.eql(u8, arg, "--temperature")) {
            i += 1;
            if (i >= args.len) return error.MissingTemperature;
            const temperature = try std.fmt.parseFloat(f32, args[i]);
            if (!std.math.isFinite(temperature) or temperature < 0 or temperature > 2) return error.InvalidArguments;
            opts.temperature = temperature;
        } else if (std.mem.eql(u8, arg, "--top-p")) {
            i += 1;
            if (i >= args.len) return error.MissingTopP;
            opts.top_p = try std.fmt.parseFloat(f32, args[i]);
            if (!std.math.isFinite(opts.top_p) or opts.top_p < 0 or opts.top_p > 1) return error.InvalidArguments;
        } else if (std.mem.eql(u8, arg, "--top-k")) {
            i += 1;
            if (i >= args.len) return error.MissingTopK;
            opts.top_k = try std.fmt.parseInt(i32, args[i], 10);
            if (opts.top_k < 0) return error.InvalidArguments;
        } else if (std.mem.eql(u8, arg, "--repetition-penalty")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            opts.repetition_penalty = try std.fmt.parseFloat(f32, args[i]);
            if (!std.math.isFinite(opts.repetition_penalty) or opts.repetition_penalty <= 0) return error.InvalidArguments;
        } else if (std.mem.eql(u8, arg, "--system")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            opts.system = args[i];
        } else if (std.mem.eql(u8, arg, "--models-dir")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            opts.models_dir = args[i];
        } else if (std.mem.eql(u8, arg, "--token")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            opts.hf_token = args[i];
        } else if (std.mem.eql(u8, arg, "--server")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            opts.server_url = args[i];
        } else if (std.mem.eql(u8, arg, "--prompt-cache")) {
            opts.prompt_cache = true;
        } else if (std.mem.eql(u8, arg, "--no-prompt-cache")) {
            opts.prompt_cache = false;
        } else if (std.mem.eql(u8, arg, "--print-timing")) {
            opts.print_timing = true;
        } else if (std.mem.eql(u8, arg, "--image") or std.mem.eql(u8, arg, "--audio")) {
            i += 1;
            if (i >= args.len or opts.startup_media_len >= max_startup_media) return error.InvalidArguments;
            opts.startup_media[opts.startup_media_len] = .{ .kind = if (std.mem.eql(u8, arg, "--image")) .image else .audio, .path = args[i] };
            opts.startup_media_len += 1;
        } else if (std.mem.eql(u8, arg, "--help") or std.mem.eql(u8, arg, "-h")) {
            printUsage();
            return error.HelpRequested;
        } else {
            print("unknown option: {s}\n", .{arg});
            printUsage();
            return error.InvalidArguments;
        }
    }
    return opts;
}

fn printUsage() void {
    print(
        \\usage: antfly inference chat <model> [options]
        \\
        \\<model> is a friendly alias (gemma4-e2b, gemma4-e4b), a HuggingFace
        \\reference (owner/name[:variant][@revision]), or a local model directory. Known
        \\models are pulled automatically on first use.
        \\
        \\options:
        \\  --backend <choice>        auto|native|metal|cuda (default: auto)
        \\  --max-tokens <n>          per-turn response limit (default: 512)
        \\  --max-context <n>         context window budget in tokens
        \\                            (default: min(model context, 8192))
        \\  --prompt-lookup           propose from committed tokens for local greedy text
        \\  --speculative-k <n>       maximum proposal length (default 4)
        \\  --speculation-policy <p>  auto|force|off (default auto)
        \\  --cache-dtype <f16|fp8>    Qwen4 CUDA KV storage (default f16)
        \\  --reasoning-effort <level>  Qwen4: off, low, high, xhigh
        \\                            Inkling 2: none, minimal, low, medium, high, xhigh, max or 0..0.99
        \\  --temperature <float>     sampling temperature (local Qwen4/Inkling, explicit effort or cache dtype: 0; otherwise 0.7)
        \\  --top-p <float>           nucleus sampling (default: 0.95)
        \\  --top-k <n>               top-k sampling (default: 64)
        \\  --repetition-penalty <f>  repetition penalty (default: 1.0)
        \\  --system <text>           system prompt (survives /clear)
        \\  --models-dir <dir>        models directory (default: ~/.antfly/inference/models)
        \\  --token <token>           HuggingFace token for pulls (or HF_TOKEN)
        \\  --server <url>            chat against a running inference server
        \\  --prompt-cache            reserved; rejected until streaming prefix reuse is safe
        \\  --print-timing            verbose per-turn pipeline timing
        \\
        \\slash commands: /bye /clear /set /show /help, and """ for multi-line input.
        \\Ctrl-C stops the current response; Ctrl-D or /bye exits.
        \\
    , .{});
}

test "classifyReplLine parses commands, messages, and multiline toggles" {
    try std.testing.expect(classifyReplLine("") == .empty);
    try std.testing.expect(classifyReplLine("   ") == .empty);
    try std.testing.expect(classifyReplLine("\"\"\"") == .multiline_toggle);
    try std.testing.expect(classifyReplLine("  \"\"\"  ") == .multiline_toggle);

    const msg = classifyReplLine("  hello world  ");
    try std.testing.expectEqualStrings("hello world", msg.message);

    try std.testing.expect(classifyReplLine("/bye").command == .bye);
    try std.testing.expect(classifyReplLine("/exit").command == .bye);
    try std.testing.expect(classifyReplLine("/quit").command == .bye);
    try std.testing.expect(classifyReplLine("/clear").command == .clear);
    try std.testing.expect(classifyReplLine("/show").command == .show);
    try std.testing.expect(classifyReplLine("/help").command == .help);

    const set = classifyReplLine("/set temperature 0.7").command.set;
    try std.testing.expectEqualStrings("temperature", set.param);
    try std.testing.expectEqualStrings("0.7", set.value);

    try std.testing.expect(classifyReplLine("/set temperature").command == .unknown);
    try std.testing.expect(classifyReplLine("/frobnicate").command == .unknown);
}

test "applySet validates parameters and values" {
    var params = ChatParams{
        .max_tokens = 512,
        .temperature = 0.7,
        .top_p = 0.95,
        .top_k = 64,
        .repetition_penalty = 1.0,
    };
    try applySet(&params, "temperature", "0.2");
    try std.testing.expectApproxEqAbs(@as(f32, 0.2), params.temperature, 0.0001);
    try applySet(&params, "reasoning-effort", "low");
    try std.testing.expectEqualStrings("low", params.reasoning_effort.?.name);
    params.effort_model = .qwen4;
    try std.testing.expectError(error.InvalidQwen4Effort, applySet(&params, "reasoning-effort", "medium"));
    params.effort_model = .inkling2;
    try applySet(&params, "reasoning-effort", "medium");
    try std.testing.expectEqualStrings("medium", params.reasoning_effort.?.wire().string);
    try applySet(&params, "reasoning-effort", "0.35");
    try std.testing.expectEqual(@as(f64, 0.35), params.reasoning_effort.?.wire().float);
    try std.testing.expectError(error.InvalidParamValue, applySet(&params, "reasoning-effort", "1"));
    try std.testing.expectError(error.InvalidInkling2Effort, applySet(&params, "reasoning-effort", "off"));
    try applySet(&params, "top-p", "0.9");
    try std.testing.expectApproxEqAbs(@as(f32, 0.9), params.top_p, 0.0001);
    try applySet(&params, "top_k", "40");
    try std.testing.expectEqual(@as(i32, 40), params.top_k);
    try applySet(&params, "max-tokens", "128");
    try std.testing.expectEqual(@as(i32, 128), params.max_tokens);
    try applySet(&params, "repetition-penalty", "1.1");
    try std.testing.expectApproxEqAbs(@as(f32, 1.1), params.repetition_penalty, 0.0001);

    try std.testing.expectError(error.UnknownParam, applySet(&params, "nope", "1"));
    try std.testing.expectError(error.InvalidParamValue, applySet(&params, "max-tokens", "0"));
    try std.testing.expectError(error.InvalidParamValue, applySet(&params, "top-p", "1.5"));
    try std.testing.expectError(error.InvalidParamValue, applySet(&params, "top-p", "nan"));
    try std.testing.expectError(error.InvalidParamValue, applySet(&params, "temperature", "inf"));
    try std.testing.expectError(error.InvalidParamValue, applySet(&params, "repetition-penalty", "nan"));
    try std.testing.expectError(error.InvalidCharacter, applySet(&params, "temperature", "abc"));
}

test "ChatHistory keeps the system message across clear and trims in pairs" {
    var history = try ChatHistory.init(std.testing.allocator, "be brief");
    defer history.deinit();

    try std.testing.expectEqual(@as(usize, 1), history.messages.items.len);
    try history.appendUser("first question");
    try history.appendAssistant("first answer", null);
    try history.appendUser("second question");
    try std.testing.expectEqual(@as(usize, 4), history.messages.items.len);
    try std.testing.expectEqual(@as(usize, 4), history.visibleCount());

    // Oldest droppable unit is the completed user/assistant pair.
    try std.testing.expectEqual(@as(usize, 2), history.nextTrimDrop().?);
    try history.trimOldest(history.nextTrimDrop().?);
    try std.testing.expectEqual(@as(usize, 2), history.visibleCount());
    try std.testing.expectEqual(@as(usize, 2), history.messages.items.len);
    // Only the newest user message remains: nothing left to trim.
    try std.testing.expect(history.nextTrimDrop() == null);

    var visible = std.ArrayListUnmanaged(generation.Message).empty;
    defer visible.deinit(std.testing.allocator);
    try history.collectVisible(std.testing.allocator, &visible);
    try std.testing.expectEqual(@as(usize, 2), visible.items.len);
    try std.testing.expectEqualStrings("system", visible.items[0].role);
    try std.testing.expectEqualStrings("second question", visible.items[1].content);

    history.popLast();
    try std.testing.expectEqual(@as(usize, 1), history.visibleCount());

    try history.clear();
    try std.testing.expectEqual(@as(usize, 1), history.messages.items.len);
    try std.testing.expectEqualStrings("be brief", history.messages.items[0].content);
    try std.testing.expectEqual(@as(usize, 1), history.start);
}

test "ChatHistory preserves retained reasoning when trimming older turns" {
    var history = try ChatHistory.init(std.testing.allocator, null);
    defer history.deinit();
    try history.appendUser("first");
    try history.appendAssistant("one", "first thought");
    try history.appendUser("second");
    try history.appendAssistant("two", "second thought");
    try history.appendUser("third");
    try history.trimOldest(history.nextTrimDrop().?);
    try std.testing.expectEqualStrings("second thought", history.messages.items[1].reasoning_content.?);
}

test "ChatHistory without system prompt trims single leading messages" {
    var history = try ChatHistory.init(std.testing.allocator, null);
    defer history.deinit();
    try std.testing.expectEqual(@as(usize, 0), history.messages.items.len);

    try history.appendUser("only question");
    try std.testing.expect(history.nextTrimDrop() == null);

    try history.appendAssistant("answer", null);
    try history.appendUser("follow-up");
    try std.testing.expectEqual(@as(usize, 2), history.nextTrimDrop().?);
}

test "parseArgs parses model, flags, and rejects unknown options" {
    const opts = try parseArgs(&.{
        "gemma4-e2b",
        "--max-tokens",
        "128",
        "--temperature",
        "0",
        "--system",
        "be brief",
        "--prompt-cache",
        "--server",
        "http://127.0.0.1:8090",
    });
    try std.testing.expectEqualStrings("gemma4-e2b", opts.model);
    try std.testing.expectEqual(@as(i32, 128), opts.max_tokens);
    try std.testing.expectApproxEqAbs(@as(f32, 0), opts.temperature.?, 0.0001);
    try std.testing.expectEqualStrings("be brief", opts.system.?);
    try std.testing.expect(opts.prompt_cache);
    try std.testing.expectEqualStrings("http://127.0.0.1:8090", opts.server_url.?);

    try std.testing.expectError(error.InvalidArguments, parseArgs(&.{}));
    try std.testing.expectError(error.InvalidArguments, parseArgs(&.{ "gemma4-e2b", "--wat" }));
    try std.testing.expectError(error.InvalidArguments, parseArgs(&.{ "gemma4-e2b", "--temperature", "nan" }));
    try std.testing.expectError(error.InvalidArguments, parseArgs(&.{ "gemma4-e2b", "--top-p", "inf" }));
    try std.testing.expectError(error.InvalidArguments, parseArgs(&.{ "gemma4-e2b", "--top-k", "-1" }));
    try std.testing.expectError(error.InvalidArguments, parseArgs(&.{ "gemma4-e2b", "--repetition-penalty", "nan" }));
    const fp8 = try parseArgs(&.{ "qwen/model", "--cache-dtype", "fp8" });
    try std.testing.expectEqualStrings("fp8", fp8.cache_dtype.?);
    try std.testing.expectError(error.InvalidArguments, parseArgs(&.{ "qwen/model", "--cache-dtype", "bad" }));
    try std.testing.expectError(error.HelpRequested, parseArgs(&.{"--help"}));
}

test "prompt cache is rejected before local or server chat starts" {
    try std.testing.expectError(
        error.InvalidArguments,
        main(std.testing.allocator, std.testing.io, &.{ "owner/model", "--prompt-cache" }),
    );
    try std.testing.expectError(
        error.InvalidArguments,
        main(std.testing.allocator, std.testing.io, &.{ "owner/model", "--server", "http://127.0.0.1:1", "--prompt-cache" }),
    );
}

test "server prompt estimate is conservative and bounded" {
    const messages = [_]generation.Message{
        .{ .role = "system", .content = "brief" },
        .{ .role = "user", .content = "hello" },
    };
    try std.testing.expectEqual(@as(usize, 74), ServerChatSession.estimatedPromptTokenUpperBound(&messages));
}

test "server request carries backend and sampling options" {
    const messages = [_]api.ChatMessage{.{
        .role = .user,
        .content = .{ .string = "hello" },
    }};
    const params = ChatParams{
        .max_tokens = 37,
        .temperature = 0.4,
        .top_p = 0.8,
        .top_k = 12,
        .repetition_penalty = 1.1,
    };
    const request = makeServerGenerateRequest("owner/model:gguf:Q4_K_M", &messages, params, .metal);
    try std.testing.expectEqualStrings("owner/model:gguf:Q4_K_M", request.model);
    try std.testing.expectEqual(api.ModelBackend.metal, request.backend.?);
    try std.testing.expect(request.prompt_cache == null);
    try std.testing.expect(request.prompt_cache_key == null);
    try std.testing.expectEqual(@as(?i64, 37), request.max_tokens);
    try std.testing.expectEqual(@as(?i64, 12), request.top_k);
}

test "chat forwards Qwen4 cache precision with named effort and Inkling numeric effort" {
    const qwen = try parseArgs(&.{ "qwen/model", "--cache-dtype", "fp8", "--reasoning-effort", "high" });
    const qwen_request = makeServerGenerateRequest(qwen.model, &.{}, ChatParams.fromOptions(qwen, 0), .cuda);
    try std.testing.expectEqualStrings("fp8", qwen_request.cache_dtype.?);
    try std.testing.expectEqualStrings("high", qwen_request.reasoning_effort.?.string);

    const inkling = try parseArgs(&.{ "inkling/model", "--reasoning-effort", "0.35" });
    const inkling_request = makeServerGenerateRequest(inkling.model, &.{}, ChatParams.fromOptions(inkling, 0), .cuda);
    try std.testing.expect(inkling_request.cache_dtype == null);
    try std.testing.expectEqual(@as(f64, 0.35), inkling_request.reasoning_effort.?.float);
}

test "server request cancellation interrupts a blocked response" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    chat_interrupt.store(false, .release);
    defer chat_interrupt.store(false, .release);

    // Leave the accepted request intentionally unserved. The interrupt task
    // must cancel the in-flight socket wait rather than waiting for 300s.
    var server = try httpx.TestServer.start(allocator, io, &.{});
    defer server.deinit();
    const url = try server.url("/v1/generate");
    defer allocator.free(url);
    var client = httpx.Client.init(allocator, io);
    defer client.deinit();
    var session: ServerChatSession = undefined;
    session.http = &client;
    session.url = url;
    var writer = native_generate.ServerGenerateSseWriter{ .allocator = allocator };
    defer writer.deinit();

    const Interrupt = struct {
        fn run(test_io: std.Io) std.Io.Cancelable!void {
            try (std.Io.Timeout{ .duration = .{
                .raw = std.Io.Duration.fromMilliseconds(40),
                .clock = .awake,
            } }).sleep(test_io);
            chat_interrupt.store(true, .release);
        }
    };
    var group = std.Io.Group.init;
    try group.concurrent(io, Interrupt.run, .{io});
    defer group.await(io) catch {};

    try std.testing.expectError(
        error.ChatInterrupted,
        session.requestWithInterrupt("{}", &writer),
    );
}

test "looksLikePath detects explicit path prefixes" {
    try std.testing.expect(looksLikePath("/abs/model"));
    try std.testing.expect(looksLikePath("./model"));
    try std.testing.expect(looksLikePath("../model"));
    try std.testing.expect(!looksLikePath("gemma4-e2b"));
    try std.testing.expect(!looksLikePath("owner/name"));
}

test "runRepl drives a stub runner through commands and messages" {
    const StubRunner = struct {
        turns: usize = 0,
        shows: usize = 0,
        last_message: [256]u8 = undefined,
        last_message_len: usize = 0,

        fn runTurn(self: *@This(), history: *ChatHistory, params: ChatParams) !void {
            _ = params;
            self.turns += 1;
            const last = history.messages.items[history.messages.items.len - 1];
            const len = @min(last.content.len, self.last_message.len);
            @memcpy(self.last_message[0..len], last.content[0..len]);
            self.last_message_len = len;
            try history.appendAssistant("ok", null);
        }

        fn showInfo(self: *@This(), params: ChatParams) void {
            _ = params;
            self.shows += 1;
        }

        fn mediaSupport(_: *@This()) ?chat_media.Support {
            return null;
        }
    };

    // Exercise the pure line-classification plus history plumbing the way the
    // REPL does, without a TTY: feed classified lines through submitMessage.
    var history = try ChatHistory.init(std.testing.allocator, null);
    defer history.deinit();
    var params = ChatParams{
        .max_tokens = 16,
        .temperature = 0,
        .top_p = 0,
        .top_k = 0,
        .repetition_penalty = 1.0,
    };
    var runner = StubRunner{};
    var pending = PendingMedia.init(std.testing.allocator);
    defer pending.deinit();

    try submitMessage(&history, params, &runner, "hello", &pending);
    try std.testing.expectEqual(@as(usize, 1), runner.turns);
    try std.testing.expectEqualStrings("hello", runner.last_message[0..runner.last_message_len]);
    try std.testing.expectEqual(@as(usize, 2), history.messages.items.len);

    switch (classifyReplLine("/set temperature 0.3")) {
        .command => |cmd| switch (cmd) {
            .set => |set| try applySet(&params, set.param, set.value),
            else => unreachable,
        },
        else => unreachable,
    }
    try std.testing.expectApproxEqAbs(@as(f32, 0.3), params.temperature, 0.0001);

    try history.clear();
    try std.testing.expectEqual(@as(usize, 0), history.messages.items.len);
}

test "chat history keeps media parts in order and through trims" {
    const attachments = [_]chat_media.Attachment{
        .{ .kind = .image, .bytes = "png-bytes", .name = "a.png", .mime = "image/png" },
        .{ .kind = .audio, .bytes = "wav-bytes", .name = "b.wav", .mime = "audio/wav" },
    };
    const parts = [_]chat_media.Part{ .{ .text = "look at " }, .{ .media = 0 }, .{ .text = " and hear " }, .{ .media = 1 } };
    var fresh = try ChatHistory.init(std.testing.allocator, null);
    defer fresh.deinit();
    try fresh.appendUserMedia("look at  and hear ", &parts, &attachments);
    try fresh.appendUser("next");
    try fresh.trimOldest(0 + 1);
    try fresh.appendUserMedia("look at  and hear ", &parts, &attachments);
    try fresh.appendAssistant("ok", null);
    try fresh.trimOldest(1);
    const retained = fresh.messages.items[fresh.start];
    try std.testing.expectEqualStrings("look at ", retained.content_parts.?[0].text);
    try std.testing.expectEqualStrings("png-bytes", retained.image_bytes.?[retained.content_parts.?[1].image]);
    try std.testing.expectEqualStrings("wav-bytes", retained.audio_bytes.?[retained.content_parts.?[3].audio]);
}

test "/image and /audio commands carry their path" {
    switch (classifyReplLine("/image '/Users/me/My Shots/a.png'")) {
        .command => |cmd| switch (cmd) {
            .attach => |media| {
                try std.testing.expectEqual(chat_media.Kind.image, media.kind);
                try std.testing.expectEqualStrings("'/Users/me/My Shots/a.png'", media.path);
            },
            else => return error.TestUnexpectedResult,
        },
        else => return error.TestUnexpectedResult,
    }
    switch (classifyReplLine("/audio")) {
        .command => |cmd| try std.testing.expect(cmd == .unknown),
        else => return error.TestUnexpectedResult,
    }
}

test "prompt lookup survives resident chat parameter construction" {
    const opts = try parseArgs(&.{ "model", "--prompt-lookup", "--speculative-k", "3", "--speculation-policy", "force" });
    const params = ChatParams.fromOptions(opts, 0);
    try std.testing.expect(params.prompt_lookup and params.speculative_k == 3 and params.speculation_policy == .force);
    try std.testing.expectError(error.InvalidSpeculativeK, parseArgs(&.{ "model", "--speculative-k", "0" }));
}
