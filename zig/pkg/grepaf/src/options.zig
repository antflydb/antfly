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
const Allocator = std.mem.Allocator;

pub const default_max_requests: usize = 1000;
pub const Options = struct {
    openai_api_key: ?[]const u8 = null,
    antfly_api_key: ?[]const u8 = null,
    explicit_token: ?[]const u8 = null,
    workspace_watch: bool = false,
    workspace_parallel_open: bool = false,
    workspace_memory_limit: usize = 256 * 1024 * 1024,
    workspace_watch_memory_limit: usize = 32 * 1024 * 1024,
    workspace_watch_limit: usize = 65536,
    workspace_max_files: usize = 100000,
    table_config: ?[]const u8 = null,
    table_config_json: ?[]const u8 = null,
    use_profile: bool = false,
    source_list: bool = false,
    search: ?[]const u8 = null,
    allow_live: bool = false,
    // Borrowed from the invocation arena after source-service discovery.
    source_ids: ?[]const []const u8 = null,
    source_task: ?[]const u8 = null,
    source_decider: ?[]const u8 = null,
    source_generator: ?[]const u8 = null,
    explicit_threshold: bool = false,
    doctor: bool = false,
    source_catalog: ?[]const u8 = null,
    source_endpoint: ?[]const u8 = null,
    source_table: []const u8 = "antfly_sources",
    source_principals: std.ArrayList([]const u8) = .empty,
    source_profile: ?[]const u8 = null,
    source_session: ?*@import("connection.zig").Session = null,
    artifacts: std.ArrayList([]const u8) = .empty,
    all_artifacts: bool = false,
    sources: std.ArrayList([]const u8) = .empty,
    tables: std.ArrayList([]const u8) = .empty,
    table_token: ?[]const u8 = null,
    table_filter: ?[]const u8 = null,
    require_complete: bool = false,
    allow_incomplete: bool = false,
    max_index_documents: usize = 100000,
    max_spill_bytes: usize = 1024 * 1024 * 1024,
    max_pending_output: usize = 64 * 1024 * 1024,
    generate: ?[]const u8 = null,
    pcre2_version: bool = false,
    engine: enum { default, pcre2, auto } = .default,
    regex_size_limit: usize = 64 * 1024 * 1024,
    dfa_size_limit: usize = 64 * 1024 * 1024,
    pcre2_unicode: bool = true,
    ignore_messages: bool = true,
    stop_on_nonmatch: bool = false,
    hostname_bin: ?[]const u8 = null,
    pcre2_match_limit: u32 = 10_000_000,
    search_zip: bool = false,
    encoding: []const u8 = "auto",
    mmap: bool = false,
    mmap_auto: bool = true,
    temporary_dir: ?[]const u8 = null,
    include_zero: bool = false,
    vimgrep: bool = false,
    debug: bool = false,
    trace: bool = false,
    field_match_separator: []const u8 = ":",
    field_context_separator: []const u8 = "-",
    hyperlink_format: ?[]const u8 = null,
    hostname: []const u8 = "localhost",
    colors: std.ArrayList([]const u8) = .empty,
    no_ignore_dot: bool = false,
    no_ignore_exclude: bool = false,
    no_ignore_files: bool = false,
    glob_case_insensitive: bool = false,
    ignore_file_case_insensitive: bool = false,
    type_clear: std.ArrayList([]const u8) = .empty,
    pre: ?[]const u8 = null,
    pre_globs: std.ArrayList([]const u8) = .empty,
    patterns: std.ArrayList([]const u8) = .empty,
    paths: std.ArrayList([]const u8) = .empty,
    globs: std.ArrayList([]const u8) = .empty,
    fixed: bool = false,
    ignore_case: bool = false,
    word: bool = false,
    whole_line: bool = false,
    invert: bool = false,
    line_numbers: bool = false,
    line_numbers_explicit: bool = false,
    filename: ?bool = null,
    heading: ?bool = null,
    column: bool = false,
    byte_offset: bool = false,
    only_matching: bool = false,
    count_matches: bool = false,
    files_without_match: bool = false,
    null_paths: bool = false,
    null_data: bool = false,
    passthru: bool = false,
    trim: bool = false,
    stats: bool = false,
    no_config: bool = false,
    line_buffered: bool = false,
    block_buffered: bool = false,
    no_messages: bool = false,
    smart_case: bool = false,
    unicode: bool = true,
    multiline: bool = false,
    multiline_dotall: bool = false,
    crlf: bool = false,
    follow: bool = false,
    no_ignore_vcs: bool = false,
    no_ignore_global: bool = false,
    no_ignore_parent: bool = false,
    require_git: bool = true,
    one_file_system: bool = false,
    skip_oversize: bool = false,
    max_columns: usize = std.math.maxInt(usize),
    max_columns_preview: bool = false,
    max_depth: usize = std.math.maxInt(usize),
    jobs: usize = 0,
    jobs_auto: bool = false,
    decision_concurrency: usize = 0,
    color: enum { auto, always, never } = .auto,
    replacement: ?[]const u8 = null,
    sort: ?[]const u8 = null,
    reverse_sort: bool = false,
    path_separator: ?[]const u8 = null,
    context_separator: []const u8 = "--",
    pattern_files: std.ArrayList([]const u8) = .empty,
    ignore_files: std.ArrayList([]const u8) = .empty,
    types: std.ArrayList([]const u8) = .empty,
    types_not: std.ArrayList([]const u8) = .empty,
    type_add: std.ArrayList([]const u8) = .empty,
    iglobs: std.ArrayList([]const u8) = .empty,
    glob_order: std.ArrayList(struct { pattern: []const u8, insensitive: bool }) = .empty,
    type_list: bool = false,
    jev_mode: bool = false,
    inventory: bool = false,
    include_dependencies: bool = false,
    include_sensitive: bool = false,
    unrestricted_count: usize = 0,
    file_threshold: f64 = 0.25,
    max_files: usize = 1500,
    max_result_files: usize = std.math.maxInt(usize),
    suppress_progress: bool = false,
    semantic_files_only: bool = false,
    max_regions_per_file: usize = std.math.maxInt(usize),
    filters: std.ArrayList([]const u8) = .empty,
    source_excerpt_bytes: usize = std.math.maxInt(usize),
    queries: std.ArrayList([]const u8) = .empty,
    cache_ttl_seconds: u64 = 86400,
    no_cache: bool = false,
    cached_only: bool = false,
    model_revision: ?[]const u8 = null,
    cache_dir: ?[]const u8 = null,
    cache_clear: bool = false,
    refine: bool = true,
    triage: bool = false,
    broad: bool = false,
    ranked: bool = true,
    retries: usize = 3,
    retry_base_ms: u64 = 100,
    max_requests: usize = default_max_requests,
    max_requests_explicit: bool = false,
    max_source_bytes: usize = std.math.maxInt(usize),
    max_output_bytes: usize = std.math.maxInt(usize),
    exclude: std.ArrayList([]const u8) = .empty,
    only: std.ArrayList([]const u8) = .empty,
    not: std.ArrayList([]const u8) = .empty,
    files_with_matches: bool = false,
    count: bool = false,
    quiet: bool = false,
    files: bool = false,
    hidden: bool = false,
    no_ignore: bool = false,
    text: bool = false,
    binary: bool = false,
    json: bool = false,
    json_compact: bool = false,
    // Private workspace registration negotiation; never enabled by CLI flags.
    json_batches: bool = false,
    json_tuples: bool = false,
    help: bool = false,
    version: bool = false,
    before: usize = 0,
    after: usize = 0,
    max_count: usize = std.math.maxInt(usize),
    max_file_bytes: usize = std.math.maxInt(usize),
    ask: ?[]const u8 = null,
    media: enum { text, images } = .text,
    indexed_media_transport: enum { @"inline", source } = .@"inline",
    max_image_bytes: usize = 512 * 1024,
    max_image_pixels: u64 = 16 * 1024 * 1024,
    endpoint: []const u8 = "http://127.0.0.1:8080/ai/v1/decisions",
    model: ?[]const u8 = null,
    backend: enum { http, local } = .http,
    decision_transport: enum { single, antfly_batch } = .antfly_batch,
    decision_context: enum { legacy, shared_v1 } = .legacy,
    models_dir: ?[]const u8 = null,
    library_path: ?[]const u8 = null,
    provider_name: []const u8 = "antfly",
    dictionary_path: ?[]const u8 = null,
    dictionary_format: @import("antfly_compress").brotli.DictionaryFormat = .auto,
    dictionary_size_limit: usize = 64 * 1024 * 1024,
    decompression_window: usize = 64 * 1024 * 1024,
    token: ?[]const u8 = null,
    threshold: f64 = 0.5,
    chunk_lines: usize = 80,
    context_lines: usize = 8,
    decision_batch_wait_ms: u64 = 1,
    batch_size: usize = 8,
    max_regions: usize = std.math.maxInt(usize),
    timeout_ms: u64 = 60_000,
    global_ignore: ?[]const u8 = null,
    home: ?[]const u8 = null,
    git_config: ?[]const u8 = null,

    fn relax(self: *Options) void {
        self.unrestricted_count += 1;
        if (self.unrestricted_count >= 1) self.no_ignore = true;
        if (self.unrestricted_count >= 2) self.hidden = true;
        if (self.unrestricted_count >= 3) self.text = true;
    }
    fn setMode(self: *Options, mode: enum { count, count_matches, files_with, files_without, json }) void {
        self.count = false;
        self.count_matches = false;
        self.files_with_matches = false;
        self.files_without_match = false;
        self.json = false;
        self.json_compact = false;
        switch (mode) {
            .count => self.count = true,
            .count_matches => self.count_matches = true,
            .files_with => self.files_with_matches = true,
            .files_without => self.files_without_match = true,
            .json => self.json = true,
        }
    }
    /// Shared by process startup and each workspace request, after parsing.
    pub fn finalizeProvider(self: *Options, a: Allocator) !void {
        if (self.ask == null) return;
        if (@import("providers.zig").removed(self.provider_name)) return error.JevRequiresAntflyGateway;
        if (self.backend != .local) {
            self.endpoint = try @import("providers.zig").decisionEndpoint(a, self.endpoint);
        }
        if (self.explicit_token) |token| self.token = token;
        if (self.token == null and std.mem.eql(u8, self.provider_name, "openai") and std.mem.eql(u8, self.endpoint, "https://api.openai.com/v1/decisions")) self.token = self.openai_api_key;
        if (self.token == null and std.mem.eql(u8, self.provider_name, "antfly")) self.token = self.antfly_api_key;
        if (self.token) |token| {
            if (token.len == 0 or token.len > 8192) return error.InvalidCredential;
            for (token) |ch| if (std.ascii.isWhitespace(ch) or ch < 32 or ch == 127) return error.InvalidCredential;
        }
        if (self.backend != .local and self.decision_transport == .single and self.decision_context == .shared_v1) return error.SharedContextRequiresAntflyBatch;
    }
    pub fn decisionBatchSize(self: *const Options) usize {
        return if (self.backend == .local or self.decision_transport == .antfly_batch) self.batch_size else 1;
    }
    pub fn selectProvider(self: *Options, name: []const u8) !void {
        const profiles = @import("providers.zig");
        if (profiles.removed(name)) return error.JevRequiresAntflyGateway;
        const provider = profiles.get(name) orelse return error.UnsupportedProvider;
        self.provider_name = name;
        self.endpoint = provider.endpoint;
        self.model = provider.model;
        self.token = null;
        self.backend = if (provider.protocol == .local) .local else .http;
        self.decision_transport = if (provider.protocol == .decisions) .single else .antfly_batch;
        self.decision_context = .legacy;
    }
    pub fn setEndpoint(self: *Options, endpoint: []const u8) void {
        // Stored credentials are endpoint-bound. Overrides require a newly
        // supplied token (or an explicitly selected provider's environment key).
        if (!std.mem.eql(u8, self.endpoint, endpoint)) self.token = null;
        self.endpoint = endpoint;
    }
    pub fn providerJobs(self: *const Options) usize {
        return @max(1, if (self.decision_concurrency == 0) self.jobs else self.decision_concurrency);
    }
    pub fn deinit(self: *Options, a: Allocator) void {
        self.patterns.deinit(a);
        self.paths.deinit(a);
        self.globs.deinit(a);
        self.glob_order.deinit(a);
        inline for (.{ "artifacts", "sources", "source_principals", "tables", "filters", "colors", "type_clear", "pre_globs", "pattern_files", "ignore_files", "types", "types_not", "type_add", "iglobs", "queries", "exclude", "only", "not" }) |field| @field(self, field).deinit(a);
    }

    pub fn fenced(self: *const Options) bool {
        return if (self.source_session) |session| session.fenced() else false;
    }
    pub fn sourced(self: *const Options) bool {
        return self.use_profile or self.source_catalog != null or self.source_endpoint != null;
    }
    pub fn indexed(self: *const Options) bool {
        return self.sourced() or self.table_config != null or self.table_config_json != null;
    }
    pub fn parse(self: *Options, a: Allocator, args: []const []const u8) !void {
        var positional: std.ArrayList([]const u8) = .empty;
        defer positional.deinit(a);
        var decision_mode = false;
        var answer = false;
        var ranked_compatible = true;
        var provider_overrides = struct { model: bool = false, endpoint: bool = false, transport: bool = false, context: bool = false }{};
        for (args) |arg| {
            if (std.mem.eql(u8, arg, "--")) break;
            if (std.mem.eql(u8, arg, "--ask") or std.mem.startsWith(u8, arg, "--ask=")) {
                decision_mode = true;
            }
        }
        const ask_command = !self.jev_mode and args.len > 0 and std.mem.eql(u8, args[0], "ask");
        self.jev_mode = self.jev_mode or ask_command;
        if (self.jev_mode) {
            if (self.chunk_lines == 80) self.chunk_lines = 150;
            if (self.context_lines == 8) self.context_lines = 12;
            if (self.file_threshold == 0.25) self.file_threshold = 0.6;
            if (self.max_result_files == std.math.maxInt(usize)) self.max_result_files = 15;
            if (self.max_regions_per_file == std.math.maxInt(usize)) self.max_regions_per_file = 5;
            if (self.max_count == std.math.maxInt(usize)) self.max_count = 10;
        }
        var i: usize = 0;
        if (ask_command) i = 1;
        if (args.len > 0 and std.mem.eql(u8, args[0], "files")) {
            self.files = true;
            self.inventory = true;
            i = 1;
        }
        if (args.len == 2 and std.mem.eql(u8, args[0], "cache") and std.mem.eql(u8, args[1], "clear")) {
            self.cache_clear = true;
            return;
        }
        var flags = true;
        while (i < args.len) : (i += 1) {
            const arg = args[i];
            if (flags and std.mem.eql(u8, arg, "--")) {
                flags = false;
                continue;
            }
            if (!flags or arg.len < 2 or arg[0] != '-') {
                try positional.append(a, arg);
                continue;
            }
            if (std.mem.startsWith(u8, arg, "--")) {
                const eq = std.mem.indexOfScalar(u8, arg, '=');
                const name = arg[0 .. eq orelse arg.len];
                const inline_value = if (eq) |j| arg[j + 1 ..] else null;
                // Check option names as they are parsed. Values may themselves look like flags.
                if (!rankedOption(name)) ranked_compatible = false;
                if (std.mem.eql(u8, name, "--answer")) {
                    if (inline_value != null) return error.UnexpectedFlagValue;
                    if (answer) return error.ConflictingFlags;
                    answer = true;
                    continue;
                }
                if (std.mem.eql(u8, name, "--all-artifacts")) {
                    self.all_artifacts = true;
                    continue;
                }
                if (std.mem.eql(u8, name, "--allow-live")) {
                    if (inline_value != null) return error.UnexpectedFlagValue;
                    self.allow_live = true;
                    continue;
                }
                if (std.mem.eql(u8, name, "--sort-files")) {
                    self.sort = "path";
                    continue;
                }
                if (std.mem.eql(u8, name, "--no-sort-files")) {
                    self.sort = null;
                    continue;
                }
                if (std.mem.eql(u8, name, "--no-pcre2")) {
                    self.engine = .default;
                    continue;
                }
                if (std.mem.eql(u8, name, "--no-pcre2-unicode")) {
                    self.pcre2_unicode = false;
                    continue;
                }
                if (std.mem.eql(u8, name, "--pcre2-unicode")) {
                    self.pcre2_unicode = true;
                    continue;
                }
                if (std.mem.eql(u8, name, "--no-ignore-messages")) {
                    self.ignore_messages = false;
                    continue;
                }
                if (std.mem.eql(u8, name, "--binary")) {
                    self.binary = true;
                    continue;
                }
                if (std.mem.eql(u8, name, "--pcre2-version")) {
                    self.pcre2_version = true;
                    continue;
                }
                if (std.mem.eql(u8, name, "--no-pre")) {
                    self.pre = null;
                    continue;
                }
                if (std.mem.eql(u8, name, "--pcre2")) {
                    self.engine = .pcre2;
                    continue;
                }
                if (std.mem.eql(u8, name, "--auto-hybrid-regex")) {
                    self.engine = .auto;
                    continue;
                }
                if (std.mem.eql(u8, name, "--search-zip")) {
                    self.search_zip = true;
                    self.pre = null;
                    continue;
                }
                if (std.mem.eql(u8, name, "--no-pre")) {
                    self.pre = null;
                    continue;
                }
                if (std.mem.eql(u8, name, "--no-search-zip")) {
                    self.search_zip = false;
                    continue;
                }
                if (self.jev_mode and std.mem.eql(u8, name, "--files")) {
                    self.semantic_files_only = true;
                    continue;
                }
                if (std.mem.eql(u8, name, "--pretty")) {
                    self.color = .always;
                    self.heading = true;
                    self.line_numbers = true;
                    self.line_numbers_explicit = true;
                    continue;
                }
                if (std.mem.eql(u8, name, "--vimgrep")) {
                    self.vimgrep = true;
                    self.filename = true;
                    self.heading = false;
                    self.column = true;
                    self.line_numbers = true;
                    continue;
                }
                if (std.mem.eql(u8, name, "--no-mmap")) {
                    self.mmap = false;
                    self.mmap_auto = false;
                    continue;
                }
                const bool_flags = .{
                    .{ "--stop-on-nonmatch", "stop_on_nonmatch" },
                    .{ "--include-dependencies", "include_dependencies" },
                    .{ "--include-sensitive", "include_sensitive" },
                    .{ "--mmap", "mmap" },
                    .{ "--include-zero", "include_zero" },
                    .{ "--debug", "debug" },
                    .{ "--trace", "trace" },
                    .{ "--no-ignore-dot", "no_ignore_dot" },
                    .{ "--no-ignore-exclude", "no_ignore_exclude" },
                    .{ "--no-ignore-files", "no_ignore_files" },
                    .{ "--glob-case-insensitive", "glob_case_insensitive" },
                    .{ "--ignore-file-case-insensitive", "ignore_file_case_insensitive" },
                    .{ "--no-config", "no_config" },
                    .{ "--line-buffered", "line_buffered" },
                    .{ "--block-buffered", "block_buffered" },
                    .{ "--column", "column" },
                    .{ "--byte-offset", "byte_offset" },
                    .{ "--only-matching", "only_matching" },
                    .{ "--count-matches", "count_matches" },
                    .{ "--files-without-match", "files_without_match" },
                    .{ "--null", "null_paths" },
                    .{ "--null-data", "null_data" },
                    .{ "--passthru", "passthru" },
                    .{ "--trim", "trim" },
                    .{ "--stats", "stats" },
                    .{ "--no-messages", "no_messages" },
                    .{ "--smart-case", "smart_case" },
                    .{ "--multiline", "multiline" },
                    .{ "--multiline-dotall", "multiline_dotall" },
                    .{ "--crlf", "crlf" },
                    .{ "--follow", "follow" },
                    .{ "--no-ignore-vcs", "no_ignore_vcs" },
                    .{ "--no-ignore-global", "no_ignore_global" },
                    .{ "--no-ignore-parent", "no_ignore_parent" },
                    .{ "--one-file-system", "one_file_system" },
                    .{ "--type-list", "type_list" },
                    .{ "--no-cache", "no_cache" },
                    .{ "--cached-only", "cached_only" },
                    .{ "--workspace-watch", "workspace_watch" },
                    .{ "--workspace-parallel-open", "workspace_parallel_open" },
                    .{ "--triage", "triage" },
                    .{ "--broad", "broad" },
                    .{ "--refine", "refine" },
                };
                var bool_handled = false;
                inline for (bool_flags) |f| if (std.mem.eql(u8, name, f[0])) {
                    if (inline_value != null) return error.UnexpectedFlagValue;
                    @field(self, f[1]) = true;
                    bool_handled = true;
                };
                if (bool_handled) {
                    if (std.mem.eql(u8, name, "--count-matches")) self.setMode(.count_matches);
                    if (std.mem.eql(u8, name, "--files-without-match")) self.setMode(.files_without);
                    if (std.mem.eql(u8, name, "--smart-case")) self.ignore_case = false;
                    if (std.mem.eql(u8, name, "--line-buffered")) self.block_buffered = false;
                    if (std.mem.eql(u8, name, "--block-buffered")) self.line_buffered = false;
                    continue;
                }
                if (std.mem.eql(u8, name, "--no-hidden")) {
                    self.hidden = false;
                    continue;
                }
                if (std.mem.eql(u8, name, "--no-follow")) {
                    self.follow = false;
                    continue;
                }
                if (std.mem.eql(u8, name, "--require-git")) {
                    self.require_git = true;
                    continue;
                }
                if (std.mem.eql(u8, name, "--max-columns-preview")) {
                    self.max_columns_preview = true;
                    continue;
                }
                if (std.mem.eql(u8, name, "--with-filename")) {
                    self.filename = true;
                    continue;
                }
                if (std.mem.eql(u8, name, "--no-filename")) {
                    self.filename = false;
                    continue;
                }
                if (std.mem.eql(u8, name, "--heading")) {
                    self.heading = true;
                    continue;
                }
                if (std.mem.eql(u8, name, "--no-heading")) {
                    self.heading = false;
                    continue;
                }
                if (std.mem.eql(u8, name, "--no-unicode")) {
                    self.unicode = false;
                    continue;
                }
                if (std.mem.eql(u8, name, "--unicode")) {
                    self.unicode = true;
                    continue;
                }
                if (std.mem.eql(u8, name, "--case-sensitive")) {
                    self.ignore_case = false;
                    self.smart_case = false;
                    continue;
                }
                if (std.mem.eql(u8, name, "--no-refine")) {
                    self.refine = false;
                    continue;
                }
                if (std.mem.eql(u8, name, "--no-rank")) {
                    self.ranked = false;
                    continue;
                }
                if (std.mem.eql(u8, name, "--no-require-git")) {
                    self.require_git = false;
                    continue;
                }
                if (std.mem.eql(u8, name, "--no-context-separator")) {
                    self.context_separator = "";
                    continue;
                }
                if (std.mem.eql(u8, name, "--json-compact")) {
                    if (inline_value != null) return error.UnexpectedFlagValue;
                    self.setMode(.json);
                    self.json_compact = true;
                    continue;
                }
                const toggles = .{ .{ "--require-complete", "require_complete" }, .{ "--allow-incomplete", "allow_incomplete" }, .{ "--fixed-strings", "fixed" }, .{ "--ignore-case", "ignore_case" }, .{ "--word-regexp", "word" }, .{ "--line-regexp", "whole_line" }, .{ "--invert-match", "invert" }, .{ "--line-number", "line_numbers" }, .{ "--files-with-matches", "files_with_matches" }, .{ "--count", "count" }, .{ "--quiet", "quiet" }, .{ "--files", "files" }, .{ "--hidden", "hidden" }, .{ "--no-ignore", "no_ignore" }, .{ "--text", "text" }, .{ "--json", "json" }, .{ "--help", "help" }, .{ "--version", "version" } };
                var handled = false;
                inline for (toggles) |toggle| {
                    if (std.mem.eql(u8, name, toggle[0])) {
                        if (inline_value != null) return error.UnexpectedFlagValue;
                        @field(self, toggle[1]) = true;
                        handled = true;
                    }
                }
                if (handled) {
                    if (std.mem.eql(u8, name, "--count")) self.setMode(.count);
                    if (std.mem.eql(u8, name, "--files-with-matches")) self.setMode(.files_with);
                    if (std.mem.eql(u8, name, "--json")) self.setMode(.json);
                    if (std.mem.eql(u8, name, "--line-number")) self.line_numbers_explicit = true;
                    continue;
                }
                if (std.mem.eql(u8, name, "--no-line-number")) {
                    self.line_numbers = false;
                    self.line_numbers_explicit = true;
                    continue;
                }
                if (std.mem.eql(u8, name, "--unrestricted")) {
                    self.relax();
                    continue;
                }
                const opposites = .{ .{ "--ignore", "no_ignore" }, .{ "--ignore-vcs", "no_ignore_vcs" }, .{ "--ignore-global", "no_ignore_global" }, .{ "--ignore-parent", "no_ignore_parent" }, .{ "--ignore-dot", "no_ignore_dot" }, .{ "--ignore-exclude", "no_ignore_exclude" }, .{ "--ignore-files", "no_ignore_files" }, .{ "--messages", "no_messages" } };
                var negative_handled = false;
                inline for (opposites) |pair| if (std.mem.eql(u8, name, pair[0])) {
                    if (inline_value != null) return error.UnexpectedFlagValue;
                    @field(self, pair[1]) = false;
                    negative_handled = true;
                };
                if (std.mem.eql(u8, name, "--no-ignore-case")) return error.UnknownFlag;
                if (std.mem.startsWith(u8, name, "--no-")) {
                    inline for (bool_flags ++ toggles) |pair| {
                        if (std.mem.startsWith(u8, pair[0], "--") and std.mem.eql(u8, name[5..], pair[0][2..])) {
                            if (inline_value != null) return error.UnexpectedFlagValue;
                            @field(self, pair[1]) = false;
                            negative_handled = true;
                        }
                    }
                }
                if (negative_handled) continue;
                const value = inline_value orelse try next(args, &i);
                if (std.mem.eql(u8, name, "--decider") or std.mem.eql(u8, name, "--generator")) {
                    if (value.len == 0 or value.len > 128) return error.InvalidArguments;
                    const ref = if (std.mem.eql(u8, name, "--decider")) &self.source_decider else &self.source_generator;
                    if (ref.* != null) return error.ConflictingFlags;
                    ref.* = value;
                } else if (std.mem.eql(u8, name, "--search")) {
                    if (self.search != null or value.len == 0 or value.len > 4096) return error.InvalidRankedQuery;
                    self.search = value;
                } else if (std.mem.eql(u8, name, "--dictionary")) {
                    self.dictionary_path = value;
                } else if (std.mem.eql(u8, name, "--dictionary-format")) {
                    self.dictionary_format = std.meta.stringToEnum(@import("antfly_compress").brotli.DictionaryFormat, value) orelse return error.InvalidDictionaryFormat;
                } else if (std.mem.eql(u8, name, "--max-dictionary-size")) {
                    self.dictionary_size_limit = try size(value);
                } else if (std.mem.eql(u8, name, "--max-decompression-window")) {
                    self.decompression_window = try size(value);
                    if (self.decompression_window < 1024) return error.InvalidNumber;
                } else if (std.mem.eql(u8, name, "--workspace-memory-limit")) {
                    self.workspace_memory_limit = try size(value);
                } else if (std.mem.eql(u8, name, "--workspace-max-files")) {
                    self.workspace_max_files = try number(value);
                } else if (std.mem.eql(u8, name, "--workspace-watch-memory-limit")) {
                    self.workspace_watch_memory_limit = try size(value);
                } else if (std.mem.eql(u8, name, "--workspace-watch-limit")) {
                    self.workspace_watch_limit = try number(value);
                    if (self.workspace_watch_limit > 1048576) return error.InvalidNumber;
                } else if (std.mem.eql(u8, name, "--regex-size-limit")) {
                    self.regex_size_limit = try size(value);
                } else if (std.mem.eql(u8, name, "--dfa-size-limit")) {
                    self.dfa_size_limit = try size(value);
                } else if (std.mem.eql(u8, name, "--pcre2-match-limit")) {
                    self.pcre2_match_limit = std.math.cast(u32, try number(value)) orelse return error.InvalidNumber;
                } else if (std.mem.eql(u8, name, "--hostname-bin")) {
                    self.hostname_bin = value;
                } else if (std.mem.eql(u8, name, "--generate")) {
                    self.generate = value;
                } else if (std.mem.eql(u8, name, "--filter")) {
                    try self.filters.append(a, value);
                } else if (std.mem.eql(u8, name, "--file-threshold")) {
                    self.file_threshold = std.fmt.parseFloat(f64, value) catch return error.InvalidNumber;
                } else if (std.mem.eql(u8, name, "--max-files")) {
                    self.max_files = unlimited(try number(value));
                } else if (std.mem.eql(u8, name, "--max-result-files")) {
                    self.max_result_files = unlimited(try number(value));
                } else if (std.mem.eql(u8, name, "--colors")) {
                    try @import("style.zig").validate(value);
                    try self.colors.append(a, value);
                } else if (std.mem.eql(u8, name, "--field-match-separator")) {
                    self.field_match_separator = value;
                } else if (std.mem.eql(u8, name, "--field-context-separator")) {
                    self.field_context_separator = value;
                } else if (std.mem.eql(u8, name, "--hyperlink-format")) {
                    try @import("style.zig").validateHyperlink(value);
                    self.hyperlink_format = value;
                } else if (std.mem.eql(u8, name, "--type-clear")) {
                    try self.type_clear.append(a, value);
                    var k: usize = 0;
                    while (k < self.type_add.items.len) {
                        const add = self.type_add.items[k];
                        const colon = std.mem.indexOfScalar(u8, add, ':') orelse return error.InvalidTypeDefinition;
                        if (std.mem.eql(u8, add[0..colon], value)) {
                            _ = self.type_add.orderedRemove(k);
                        } else k += 1;
                    }
                } else if (std.mem.eql(u8, name, "--encoding")) {
                    self.encoding = value;
                    try @import("antfly_encoding").validate(value);
                } else if (std.mem.eql(u8, name, "--pre")) {
                    self.pre = if (value.len == 0) null else value;
                    self.search_zip = false;
                } else if (std.mem.eql(u8, name, "--pre-glob")) {
                    try self.pre_globs.append(a, value);
                } else if (std.mem.eql(u8, name, "--retries")) {
                    self.retries = try number(value);
                    if (self.retries > 10) return error.InvalidNumber;
                } else if (std.mem.eql(u8, name, "--engine")) {
                    self.engine = std.meta.stringToEnum(@TypeOf(self.engine), value) orelse return error.InvalidEngine;
                } else if (std.mem.eql(u8, name, "--media")) {
                    self.media = std.meta.stringToEnum(@TypeOf(self.media), value) orelse return error.UnsupportedSearchMedia;
                } else if (std.mem.eql(u8, name, "--indexed-media-transport")) {
                    self.indexed_media_transport = std.meta.stringToEnum(@TypeOf(self.indexed_media_transport), value) orelse return error.ConflictingMediaOptions;
                } else if (std.mem.eql(u8, name, "--max-image-bytes")) {
                    self.max_image_bytes = try size(value);
                } else if (std.mem.eql(u8, name, "--max-image-pixels")) {
                    self.max_image_pixels = try number(value);
                } else if (std.mem.eql(u8, name, "--provider")) {
                    const model = self.model;
                    const endpoint = self.endpoint;
                    const transport = self.decision_transport;
                    const context = self.decision_context;
                    try self.selectProvider(value);
                    // Explicit command options override profile defaults,
                    // independently of where --provider occurs in argv.
                    if (provider_overrides.model) self.model = model;
                    if (provider_overrides.endpoint) self.setEndpoint(endpoint);
                    if (provider_overrides.transport) self.decision_transport = transport;
                    if (provider_overrides.context) self.decision_context = context;
                } else if (std.mem.eql(u8, name, "--decision-transport")) {
                    provider_overrides.transport = true;
                    self.decision_transport = if (std.mem.eql(u8, value, "single")) .single else if (std.mem.eql(u8, value, "antfly-batch")) .antfly_batch else return error.InvalidDecisionTransport;
                } else if (std.mem.eql(u8, name, "--decision-context")) {
                    provider_overrides.context = true;
                    self.decision_context = if (std.mem.eql(u8, value, "shared-v1")) .shared_v1 else if (std.mem.eql(u8, value, "legacy")) .legacy else return error.InvalidDecisionContext;
                } else if (std.mem.eql(u8, name, "--backend")) self.backend = if (std.mem.eql(u8, value, "local")) .local else if (std.mem.eql(u8, value, "http") or std.mem.eql(u8, value, "antfly")) .http else return error.UnsupportedBackend else if (std.mem.eql(u8, name, "--models-dir")) self.models_dir = value else if (std.mem.eql(u8, name, "--library")) self.library_path = value else if (std.mem.eql(u8, name, "--replace")) self.replacement = value else if (std.mem.eql(u8, name, "--threads") or std.mem.eql(u8, name, "--concurrency")) {
                    self.jobs = try number(value);
                    self.jobs_auto = false;
                } else if (std.mem.eql(u8, name, "--max-filesize")) {
                    self.max_file_bytes = try size(value);
                    self.skip_oversize = true;
                } else if (std.mem.eql(u8, name, "--artifact")) {
                    try self.artifacts.append(a, value);
                } else if (std.mem.eql(u8, name, "--source")) {
                    try self.sources.append(a, value);
                } else if (std.mem.eql(u8, name, "--url")) {
                    self.source_endpoint = value;
                } else if (std.mem.eql(u8, name, "--catalog-table")) {
                    self.source_table = value;
                } else if (std.mem.eql(u8, name, "--source-principal")) {
                    try self.source_principals.append(a, value);
                } else if (std.mem.eql(u8, name, "--catalog")) {
                    self.source_catalog = value;
                } else if (std.mem.eql(u8, name, "--profile")) {
                    self.source_profile = value;
                } else if (std.mem.eql(u8, name, "--table-config")) self.table_config = value else if (std.mem.eql(u8, name, "--table")) try self.tables.append(a, value) else if (std.mem.eql(u8, name, "--table-filter")) self.table_filter = value else if (std.mem.eql(u8, name, "--max-index-documents")) self.max_index_documents = try number(value) else if (std.mem.eql(u8, name, "--max-spill-bytes")) self.max_spill_bytes = unlimited(try size(value)) else if (std.mem.eql(u8, name, "--max-pending-output")) self.max_pending_output = try number(value) else if (std.mem.eql(u8, name, "--cache-ttl")) self.cache_ttl_seconds = try number(value) else if (std.mem.eql(u8, name, "--max-columns")) self.max_columns = unlimited(try number(value)) else if (std.mem.eql(u8, name, "--max-depth")) self.max_depth = try number(value) else if (std.mem.eql(u8, name, "--max-requests")) {
                    self.max_requests_explicit = true;
                    self.max_requests = if (std.mem.eql(u8, value, "unlimited")) std.math.maxInt(usize) else try number(value);
                } else if (std.mem.eql(u8, name, "--max-source-bytes")) {
                    if (self.jev_mode) self.source_excerpt_bytes = unlimited(try size(value)) else self.max_source_bytes = unlimited(try size(value));
                } else if (std.mem.eql(u8, name, "--model-revision")) self.model_revision = value else if (std.mem.eql(u8, name, "--max-output-bytes")) self.max_output_bytes = unlimited(try size(value)) else if (std.mem.eql(u8, name, "--cache-dir")) self.cache_dir = value else if (std.mem.eql(u8, name, "--base-url")) {
                    provider_overrides.endpoint = true;
                    self.setEndpoint(value);
                } else if (std.mem.eql(u8, name, "--query")) try self.queries.append(a, value) else if (std.mem.eql(u8, name, "--exclude")) try self.exclude.append(a, value) else if (std.mem.eql(u8, name, "--only")) try self.only.append(a, value) else if (std.mem.eql(u8, name, "--not")) try self.not.append(a, value) else if (std.mem.eql(u8, name, "--file")) try self.pattern_files.append(a, value) else if (std.mem.eql(u8, name, "--ignore-file")) try self.ignore_files.append(a, value) else if (std.mem.eql(u8, name, "--type")) try self.types.append(a, value) else if (std.mem.eql(u8, name, "--type-not")) try self.types_not.append(a, value) else if (std.mem.eql(u8, name, "--type-add")) try self.type_add.append(a, value) else if (std.mem.eql(u8, name, "--iglob")) {
                    try self.iglobs.append(a, value);
                    try self.glob_order.append(a, .{ .pattern = value, .insensitive = true });
                } else if (std.mem.eql(u8, name, "--color")) self.color = if (std.mem.eql(u8, value, "ansi")) .always else std.meta.stringToEnum(@TypeOf(self.color), value) orelse return error.InvalidColor else if (std.mem.eql(u8, name, "--sort") or std.mem.eql(u8, name, "--sortr")) {
                    if (!std.mem.eql(u8, value, "path") and !std.mem.eql(u8, value, "none") and !std.mem.eql(u8, value, "modified") and !std.mem.eql(u8, value, "accessed") and !std.mem.eql(u8, value, "created")) return error.UnsupportedSort;
                    self.sort = value;
                    self.reverse_sort = std.mem.eql(u8, name, "--sortr");
                } else if (std.mem.eql(u8, name, "--path-separator")) self.path_separator = value else if (std.mem.eql(u8, name, "--context-separator")) self.context_separator = value else if (std.mem.eql(u8, name, "--regexp")) try self.patterns.append(a, value) else if (std.mem.eql(u8, name, "--glob")) {
                    try self.globs.append(a, value);
                    try self.glob_order.append(a, .{ .pattern = value, .insensitive = false });
                } else if (std.mem.eql(u8, name, "--ask")) {
                    if (self.ask != null or value.len == 0) return error.InvalidQuestion;
                    self.ask = value;
                } else if (std.mem.eql(u8, name, "--endpoint")) {
                    provider_overrides.endpoint = true;
                    self.setEndpoint(value);
                } else if (std.mem.eql(u8, name, "--model")) {
                    provider_overrides.model = true;
                    self.model = value;
                } else if (std.mem.eql(u8, name, "--threshold")) {
                    self.explicit_threshold = true;
                    self.threshold = std.fmt.parseFloat(f64, value) catch return error.InvalidNumber;
                } else if (std.mem.eql(u8, name, "--chunk-lines")) self.chunk_lines = try number(value) else if (std.mem.eql(u8, name, "--context-lines")) self.context_lines = try number(value) else if (std.mem.eql(u8, name, "--decision-concurrency")) self.decision_concurrency = try number(value) else if (std.mem.eql(u8, name, "--decision-batch-wait-ms")) self.decision_batch_wait_ms = try number(value) else if (std.mem.eql(u8, name, "--batch-size")) self.batch_size = try number(value) else if (std.mem.eql(u8, name, "--max-regions")) {
                    if (self.jev_mode) self.max_regions_per_file = try number(value) else self.max_regions = try number(value);
                } else if (std.mem.eql(u8, name, "--max-file-size")) self.max_file_bytes = try number(value) else if (std.mem.eql(u8, name, "--timeout-ms")) self.timeout_ms = try number(value) else if (std.mem.eql(u8, name, "--max-count")) self.max_count = try number(value) else if (std.mem.eql(u8, name, "--before-context")) self.before = try number(value) else if (std.mem.eql(u8, name, "--after-context")) self.after = try number(value) else if (std.mem.eql(u8, name, "--context")) {
                    self.before = try number(value);
                    self.after = self.before;
                } else if (std.mem.eql(u8, name, "--unit")) {
                    if (std.mem.eql(u8, value, "line")) self.chunk_lines = 1 else if (!std.mem.eql(u8, value, "block")) return error.InvalidUnit;
                } else return error.UnknownFlag;
                continue;
            }
            ranked_compatible = false;
            var j: usize = 1;
            while (j < arg.len) : (j += 1) {
                switch (arg[j]) {
                    'E' => {
                        self.encoding = if (j + 1 < arg.len) arg[j + 1 ..] else try next(args, &i);
                        try @import("antfly_encoding").validate(self.encoding);
                        break;
                    },
                    'P' => self.engine = .pcre2,
                    'z' => {
                        self.search_zip = true;
                        self.pre = null;
                    },
                    'F' => self.fixed = true,
                    'i' => {
                        self.ignore_case = true;
                        self.smart_case = false;
                    },
                    'w' => self.word = true,
                    'x' => {
                        if (self.jev_mode) {
                            const v = if (j + 1 < arg.len) arg[j + 1 ..] else try next(args, &i);
                            try self.exclude.append(a, v);
                            break;
                        } else self.whole_line = true;
                    },
                    'v' => self.invert = true,
                    'n' => {
                        if (self.jev_mode) {
                            const value = if (j + 1 < arg.len) arg[j + 1 ..] else try next(args, &i);
                            self.max_result_files = unlimited(try number(value));
                            break;
                        }
                        self.line_numbers = true;
                        self.line_numbers_explicit = true;
                    },
                    'N' => {
                        self.line_numbers = false;
                        self.line_numbers_explicit = true;
                    },
                    'H' => self.filename = true,
                    'I' => self.filename = false,
                    'o' => self.only_matching = true,
                    'b' => {
                        if (self.jev_mode) self.broad = true else self.byte_offset = true;
                    },
                    'S' => {
                        self.smart_case = true;
                        self.ignore_case = false;
                    },
                    's' => {
                        self.ignore_case = false;
                        self.smart_case = false;
                    },
                    'L' => self.follow = true,
                    'U' => self.multiline = true,
                    '0' => self.null_paths = true,
                    'V' => self.version = true,
                    'u' => self.relax(),
                    'l' => {
                        if (self.jev_mode) self.semantic_files_only = true else self.setMode(.files_with);
                    },
                    'c' => self.setMode(.count),
                    'q' => {
                        if (self.jev_mode) self.suppress_progress = true else self.quiet = true;
                    },
                    'a' => self.text = true,
                    'h' => self.help = true,
                    'e', 'g', 'm', 'A', 'B', 'C', 'r', 'j', 'f', 't', 'T', 'M', 'd' => |flag| {
                        const value = if (j + 1 < arg.len) arg[j + 1 ..] else try next(args, &i);
                        switch (flag) {
                            'e' => {
                                if (self.jev_mode) try self.queries.append(a, value) else try self.patterns.append(a, value);
                            },
                            'r' => self.replacement = value,
                            'j' => {
                                self.jobs = try number(value);
                                self.jobs_auto = false;
                            },
                            'f' => {
                                if (self.jev_mode) try self.filters.append(a, value) else try self.pattern_files.append(a, value);
                            },
                            't' => {
                                if (self.jev_mode or decision_mode) self.threshold = std.fmt.parseFloat(f64, value) catch return error.InvalidNumber else try self.types.append(a, value);
                            },
                            'T' => {
                                if (self.jev_mode) self.file_threshold = std.fmt.parseFloat(f64, value) catch return error.InvalidNumber else try self.types_not.append(a, value);
                            },
                            'd' => self.max_depth = try number(value),
                            'M' => self.max_columns = unlimited(try number(value)),
                            'g' => {
                                try self.globs.append(a, value);
                                try self.glob_order.append(a, .{ .pattern = value, .insensitive = false });
                            },
                            'm' => self.max_count = try number(value),
                            'A' => self.after = try number(value),
                            'B' => self.before = try number(value),
                            'C' => {
                                self.before = try number(value);
                                self.after = self.before;
                            },
                            else => unreachable,
                        }
                        break;
                    },
                    else => return error.UnknownFlag,
                }
            }
        }
        if (self.jev_mode and self.ask == null) {
            if (positional.items.len == 0 and !self.help and !self.version and self.generate == null and !self.pcre2_version) return error.InvalidQuestion;
            if (positional.items.len > 0) self.ask = positional.orderedRemove(0);
        }
        if (answer and self.ask == null) return error.AnswerRequiresAsk;
        if (self.source_generator != null and !answer) return error.GeneratorRequiresAnswer;
        if (self.ask != null and (answer or self.allow_live or self.source_decider != null)) {
            if (self.search != null) return error.ConflictingFlags;
            if (self.ask.?.len == 0 or self.ask.?.len > 4096) return error.InvalidQuestion;
            self.source_task = if (answer) "answer" else "ask";
            self.search = self.ask;
            self.ask = null;
        }
        if (self.source_decider != null and self.source_task == null) return error.ConflictingFlags;
        if (self.allow_live and self.search == null) return error.ConflictingFlags;
        if (self.search != null) {
            if (self.sources.items.len == 0) return error.SourceSelectionRequired;
            if (!ranked_compatible or positional.items.len != 0 or self.ask != null or !flags or self.inventory) return error.ConflictingFlags;
            if (self.explicit_threshold and self.source_task == null) return error.ConflictingFlags;
        }
        if (flags and positional.items.len == 1 and self.sources.items.len == 0 and self.patterns.items.len == 0 and self.pattern_files.items.len == 0 and !self.jev_mode and self.ask == null) {
            const command = positional.items[0];
            if (std.mem.eql(u8, command, "sources") or std.mem.eql(u8, command, "doctor")) {
                self.source_list = true;
                self.doctor = std.mem.eql(u8, command, "doctor");
                positional.clearRetainingCapacity();
            }
        }
        if (self.patterns.items.len == 0 and self.pattern_files.items.len == 0 and self.ask == null and self.search == null and !self.files and !self.type_list and !self.source_list and !self.help and !self.version and self.generate == null and !self.pcre2_version) {
            if (positional.items.len == 0) return error.MissingPattern;
            try self.patterns.append(a, positional.orderedRemove(0));
        }
        try self.paths.appendSlice(a, positional.items);
        if (self.help or self.version or self.generate != null or self.pcre2_version) return;
        if (self.ask != null and self.model == null) return error.DecisionModelRequired;
        if (self.indexed_media_transport == .source and (self.media != .images or self.table_config == null or self.backend != .http)) return error.ConflictingMediaOptions;
        if (self.indexed_media_transport == .source and self.max_image_pixels > 64 * 1024 * 1024) return error.InvalidImageLimit;
        if (self.media != .text) {
            if (self.ask == null) return error.MediaRequiresDecision;
            if (self.backend == .local or self.pre != null or self.patterns.items.len > 0 or self.pattern_files.items.len > 0 or self.triage or self.workspace_watch) return error.ConflictingMediaOptions;
            if (self.max_image_bytes == 0 or self.max_image_bytes > 768 * 1024 or self.max_image_pixels == 0) return error.InvalidImageLimit;
        }
        if (!std.math.isFinite(self.threshold) or self.threshold < 0 or self.threshold > 1 or self.chunk_lines == 0 or self.batch_size == 0 or self.batch_size > 128 or self.decision_batch_wait_ms > 1000 or self.timeout_ms == 0 or (self.max_file_bytes == 0 and !self.skip_oversize)) return error.InvalidNumber;
        if (self.doctor and self.source_catalog != null) return error.ConflictingSourceOptions;
        if (self.source_list and (self.files or self.type_list or self.ask != null or self.patterns.items.len != 0 or self.pattern_files.items.len != 0 or self.sources.items.len != 0 or self.all_artifacts or self.artifacts.items.len != 0)) return error.ConflictingFlags;
        self.use_profile = (self.source_list or self.sources.items.len > 0) and self.source_catalog == null and self.source_endpoint == null;
        if (self.source_profile != null and !self.use_profile) return error.SourceSelectionRequired;
        if (self.cached_only and (self.ask == null or self.no_cache or self.cache_ttl_seconds == 0 or self.indexed() or self.pre != null or self.hostname_bin != null)) return error.ConflictingCachedOnlyFlags;
        if (self.files and (self.patterns.items.len > 0 or self.ask != null)) return error.ConflictingFlags;
        if (!self.use_profile and self.source_endpoint == null and (self.source_principals.items.len > 0 or !std.mem.eql(u8, self.source_table, "antfly_sources"))) return error.SourceEndpointRequired;
        if (self.source_catalog != null and self.source_endpoint != null) return error.ConflictingSourceOptions;
        if ((self.source_catalog != null or self.source_endpoint != null) and (self.use_profile or self.table_config != null or self.tables.items.len > 0 or self.paths.items.len > 0)) return error.ConflictingSourceOptions;
        if (self.use_profile and (self.table_config != null or self.table_token != null or self.tables.items.len > 0 or self.paths.items.len > 0)) return error.ConflictingSourceOptions;
        if ((self.tables.items.len > 0 or self.artifacts.items.len > 0 or self.all_artifacts) and !self.indexed()) return error.TableConfigRequired;
        if (self.artifacts.items.len > 0 and self.all_artifacts) return error.ConflictingArtifactOptions;
        if (self.max_index_documents == 0 or self.max_pending_output == 0) return error.InvalidNumber;
        if (self.indexed() and self.inventory) return error.UnsupportedIndexedInventory;
        if (self.jobs > 256 or self.decision_concurrency > 256 or (self.max_requests == 0 and !self.cached_only)) return error.InvalidNumber;

        if (self.column and !self.line_numbers_explicit) self.line_numbers = true;

        if (self.allow_incomplete and self.require_complete) return error.ConflictingFlags;
        if (self.ask != null and self.pattern_files.items.len > 0) return error.ConflictingFlags;
    }
};
fn rankedOption(name: []const u8) bool {
    for ([_][]const u8{ "--search", "--ask", "--answer", "--allow-live", "--source", "--profile", "--decider", "--generator", "--threshold", "--timeout-ms", "--json", "--no-config" }) |flag| {
        if (std.mem.eql(u8, flag, name)) return true;
    }
    return false;
}

fn next(args: []const []const u8, i: *usize) ![]const u8 {
    i.* += 1;
    if (i.* >= args.len) return error.MissingFlagValue;
    return args[i.*];
}
fn number(s: []const u8) !usize {
    return std.fmt.parseInt(usize, s, 10) catch error.InvalidNumber;
}

test "patterns, flag bundles, ask and explicit paths" {
    var o = Options{ .model = "test" };
    defer o.deinit(std.testing.allocator);
    try o.parse(std.testing.allocator, &.{ "-inF", "-e", "Retry", "--ask", "enforces a budget", "--threshold=0.7", "--", "-file" });
    try std.testing.expect(o.ignore_case and o.fixed and o.line_numbers);
    try std.testing.expectEqualStrings("-file", o.paths.items[0]);
    try std.testing.expectEqual(@as(f64, 0.7), o.threshold);
}
test "invalid limits and unknown flags are errors" {
    var o = Options{};
    defer o.deinit(std.testing.allocator);
    try std.testing.expectError(error.InvalidNumber, o.parse(std.testing.allocator, &.{ "--batch-size", "0", "x" }));
}

fn unlimited(n: usize) usize {
    return if (n == 0) std.math.maxInt(usize) else n;
}
fn size(raw: []const u8) !usize {
    if (raw.len == 0) return error.InvalidNumber;
    var text = raw;
    var multiplier: usize = 1;
    switch (raw[raw.len - 1]) {
        'K', 'k' => {
            text = raw[0 .. raw.len - 1];
            multiplier = 1024;
        },
        'M', 'm' => {
            text = raw[0 .. raw.len - 1];
            multiplier = 1024 * 1024;
        },
        'G', 'g' => {
            text = raw[0 .. raw.len - 1];
            multiplier = 1024 * 1024 * 1024;
        },
        else => {},
    }
    return std.math.mul(usize, try number(text), multiplier) catch error.InvalidNumber;
}

test "preprocessor and compression flags override in command order" {
    const a = std.testing.allocator;
    var first = Options{};
    defer first.deinit(a);
    try first.parse(a, &.{ "--pre", "cat", "-z", "needle" });
    try std.testing.expect(first.search_zip);
    try std.testing.expect(first.pre == null);
    var second = Options{};
    defer second.deinit(a);
    try second.parse(a, &.{ "-z", "--pre", "cat", "needle" });
    try std.testing.expect(!second.search_zip);
    try std.testing.expectEqualStrings("cat", second.pre.?);
    var third = Options{};
    defer third.deinit(a);
    try third.parse(a, &.{ "--pre", "cat", "--no-pre", "needle" });
    try std.testing.expect(third.pre == null);
}

test "provider finalization scopes credentials and selects single transport" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var options: Options = .{ .ask = "question", .openai_api_key = "openai-key", .antfly_api_key = "antfly-key" };
    try options.selectProvider("openai");
    try options.finalizeProvider(arena.allocator());
    try std.testing.expectEqualStrings("openai-key", options.token.?);
    try std.testing.expectEqual(@as(usize, 1), options.decisionBatchSize());
    options.setEndpoint("http://localhost:8090/");
    try options.finalizeProvider(arena.allocator());
    try std.testing.expectEqualStrings("http://localhost:8090/decisions", options.endpoint);
    try std.testing.expect(options.token == null);
    try std.testing.expectError(error.JevRequiresAntflyGateway, options.selectProvider("typesafe"));
}
