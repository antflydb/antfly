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
const record_reader = @import("antfly-json").records;
const antfly_client = @import("antfly-client");
const httpx = antfly_client.httpx;
const cli = @import("mod.zig");
const index_readiness = @import("index_readiness.zig");

fn shouldRunSemanticReadinessAdvisory(
    semantic_search: ?[]const u8,
    indexes: ?[]const []const u8,
) bool {
    // With implicit selection only the server knows which index actually ran;
    // warning about every table index creates false positives. The query
    // response remains authoritative in that case.
    return !cli.isAgent() and semantic_search != null and indexes != null;
}

const SemanticReadinessAdvisory = struct {
    group: std.Io.Group = .init,
    active: bool = false,

    fn start(
        self: *@This(),
        io: std.Io,
        client: *antfly_client.AntflyClient,
        table_name: []const u8,
        indexes: []const []const u8,
    ) !void {
        const Task = struct {
            fn run(
                _: std.Io,
                task_client: *antfly_client.AntflyClient,
                task_table_name: []const u8,
                task_indexes: []const []const u8,
            ) std.Io.Cancelable!void {
                index_readiness.warnIfSemanticIndexesAreNotReady(task_client, task_table_name, task_indexes);
            }
        };
        try self.group.concurrent(io, Task.run, .{ io, client, table_name, indexes });
        self.active = true;
    }

    fn cancel(self: *@This(), io: std.Io) void {
        if (!self.active) return;
        self.group.cancel(io);
        self.active = false;
    }

    fn awaitOnQueryFailure(self: *@This(), io: std.Io) bool {
        if (!self.active) return false;
        self.group.await(io) catch {};
        self.active = false;
        return true;
    }
};

const QueryOptions = struct {
    table_name: ?[]const u8 = null,
    full_text_search: ?[]const u8 = null,
    full_text_search_json: ?[]const u8 = null,
    semantic_search: ?[]const u8 = null,
    fields_str: ?[]const u8 = null,
    limit: ?i64 = null,
    offset: ?i64 = null,
    indexes_str: ?[]const u8 = null,
    filter_query: ?[]const u8 = null,
    exclusion_query: ?[]const u8 = null,
    aggregations_json: ?[]const u8 = null,
    reranker_json: ?[]const u8 = null,
    pruner_json: ?[]const u8 = null,
    wait_ready_ms: ?u64 = null,
    explain: bool = false,
    analyze: bool = false,
    // Stage-shaped flags; the older ones above stay accepted through v0.4.
    text: ?[]const u8 = null,
    text_json: ?[]const u8 = null,
    semantic: ?[]const u8 = null,
    query_json: ?[]const u8 = null,
    fusion_json: ?[]const u8 = null,
    rerank_json: ?[]const u8 = null,
    graph_json: ?[]const u8 = null,
    computed_json: ?[]const u8 = null,
    post_filter_json: ?[]const u8 = null,

    fn usesStageShape(self: QueryOptions) bool {
        return self.text != null or self.text_json != null or self.semantic != null or self.query_json != null or
            self.fusion_json != null or self.rerank_json != null or self.graph_json != null or
            self.computed_json != null or self.post_filter_json != null;
    }

    fn usesLegacyShape(self: QueryOptions) bool {
        return self.full_text_search != null or self.full_text_search_json != null or self.semantic_search != null or
            self.filter_query != null or self.exclusion_query != null or self.reranker_json != null;
    }
};

const QueryParseIssue = union(enum) {
    missing_value: []const u8,
    duplicate: []const u8,
    unknown: []const u8,
    invalid_integer: struct { flag: []const u8, value: []const u8 },
    non_positive: struct { flag: []const u8, value: []const u8 },
    negative: struct { flag: []const u8, value: []const u8 },
    too_large: struct { flag: []const u8, value: []const u8 },
    conflicting_search: void,
    semantic_offset: void,
    missing_table: void,
    mixed_shapes: void,
    semantic_without_indexes: void,
    incomplete_explain: void,
};

const QueryParseResult = union(enum) { value: QueryOptions, issue: QueryParseIssue };

fn parseQueryOptions(iterator: std.process.Args.Iterator) QueryParseResult {
    var args = iterator;
    var options: QueryOptions = .{};
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--table") or std.mem.eql(u8, arg, "-t")) {
            if (options.table_name != null) return .{ .issue = .{ .duplicate = arg } };
            options.table_name = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
        } else if (std.mem.eql(u8, arg, "--full-text-search")) {
            if (options.full_text_search != null) return .{ .issue = .{ .duplicate = arg } };
            options.full_text_search = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
        } else if (std.mem.eql(u8, arg, "--full-text-search-json")) {
            if (options.full_text_search_json != null) return .{ .issue = .{ .duplicate = arg } };
            options.full_text_search_json = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
        } else if (std.mem.eql(u8, arg, "--semantic-search")) {
            if (options.semantic_search != null) return .{ .issue = .{ .duplicate = arg } };
            options.semantic_search = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
        } else if (std.mem.eql(u8, arg, "--fields")) {
            if (options.fields_str != null) return .{ .issue = .{ .duplicate = arg } };
            options.fields_str = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
        } else if (std.mem.eql(u8, arg, "--explain")) {
            if (options.explain) return .{ .issue = .{ .duplicate = arg } };
            options.explain = true;
        } else if (std.mem.eql(u8, arg, "--analyze")) {
            if (options.analyze) return .{ .issue = .{ .duplicate = arg } };
            options.analyze = true;
        } else if (std.mem.eql(u8, arg, "--limit")) {
            if (options.limit != null) return .{ .issue = .{ .duplicate = arg } };
            const raw = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
            const value = std.fmt.parseInt(i64, raw, 10) catch return .{ .issue = .{ .invalid_integer = .{ .flag = arg, .value = raw } } };
            if (value < 0) return .{ .issue = .{ .non_positive = .{ .flag = arg, .value = raw } } };
            if (value > std.math.maxInt(u32)) return .{ .issue = .{ .too_large = .{ .flag = arg, .value = raw } } };
            options.limit = value;
        } else if (std.mem.eql(u8, arg, "--wait-ready-ms")) {
            if (options.wait_ready_ms != null) return .{ .issue = .{ .duplicate = arg } };
            const raw = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
            const value = std.fmt.parseInt(i64, raw, 10) catch return .{ .issue = .{ .invalid_integer = .{ .flag = arg, .value = raw } } };
            if (value <= 0) return .{ .issue = .{ .non_positive = .{ .flag = arg, .value = raw } } };
            if (value > std.math.maxInt(u32)) return .{ .issue = .{ .too_large = .{ .flag = arg, .value = raw } } };
            options.wait_ready_ms = @intCast(value);
        } else if (std.mem.eql(u8, arg, "--offset")) {
            if (options.offset != null) return .{ .issue = .{ .duplicate = arg } };
            const raw = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
            const value = std.fmt.parseInt(i64, raw, 10) catch return .{ .issue = .{ .invalid_integer = .{ .flag = arg, .value = raw } } };
            if (value < 0) return .{ .issue = .{ .negative = .{ .flag = arg, .value = raw } } };
            if (value > std.math.maxInt(u32)) return .{ .issue = .{ .too_large = .{ .flag = arg, .value = raw } } };
            options.offset = value;
        } else if (std.mem.eql(u8, arg, "--indexes") or std.mem.eql(u8, arg, "-i")) {
            if (options.indexes_str != null) return .{ .issue = .{ .duplicate = arg } };
            options.indexes_str = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
        } else if (std.mem.eql(u8, arg, "--filter-query")) {
            if (options.filter_query != null) return .{ .issue = .{ .duplicate = arg } };
            options.filter_query = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
        } else if (std.mem.eql(u8, arg, "--exclusion-query")) {
            if (options.exclusion_query != null) return .{ .issue = .{ .duplicate = arg } };
            options.exclusion_query = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
        } else if (std.mem.eql(u8, arg, "--aggregations")) {
            if (options.aggregations_json != null) return .{ .issue = .{ .duplicate = arg } };
            options.aggregations_json = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
        } else if (std.mem.eql(u8, arg, "--reranker")) {
            if (options.reranker_json != null) return .{ .issue = .{ .duplicate = arg } };
            options.reranker_json = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
        } else if (std.mem.eql(u8, arg, "--pruner")) {
            if (options.pruner_json != null) return .{ .issue = .{ .duplicate = arg } };
            options.pruner_json = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
        } else if (stageFlag(arg, &options)) |slot| {
            if (slot.* != null) return .{ .issue = .{ .duplicate = arg } };
            slot.* = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
        } else {
            return .{ .issue = .{ .unknown = arg } };
        }
    }
    if ((options.full_text_search != null and options.full_text_search_json != null) or
        (options.text != null and options.text_json != null))
    {
        return .{ .issue = .{ .conflicting_search = {} } };
    }
    if (options.usesStageShape() and options.usesLegacyShape()) return .{ .issue = .{ .mixed_shapes = {} } };
    if (options.semantic != null and options.indexes_str == null) return .{ .issue = .{ .semantic_without_indexes = {} } };
    if ((options.semantic_search != null or options.semantic != null) and (options.offset orelse 0) != 0) {
        return .{ .issue = .{ .semantic_offset = {} } };
    }
    if ((options.semantic_search != null or options.semantic != null or options.wait_ready_ms != null) and options.table_name == null) {
        return .{ .issue = .{ .missing_table = {} } };
    }
    // Aggregation-only statements intentionally suppress all hits.
    if (options.limit == 0 and options.aggregations_json == null)
        return .{ .issue = .{ .non_positive = .{ .flag = "--limit", .value = "0" } } };
    // A plan-only request must never silently execute a query.
    if (options.explain != options.analyze) return .{ .issue = .{ .incomplete_explain = {} } };
    return .{ .value = options };
}

/// The option slot a stage-shaped flag fills, or null for any other flag.
fn stageFlag(arg: []const u8, options: *QueryOptions) ?*?[]const u8 {
    const flags = .{
        .{ "--text", "text" },
        .{ "--text-json", "text_json" },
        .{ "--semantic", "semantic" },
        .{ "--query", "query_json" },
        .{ "--fusion", "fusion_json" },
        .{ "--rerank", "rerank_json" },
        .{ "--graph", "graph_json" },
        .{ "--computed", "computed_json" },
        .{ "--post-filter", "post_filter_json" },
    };
    inline for (flags) |flag| {
        if (std.mem.eql(u8, arg, flag[0])) return &@field(options, flag[1]);
    }
    return null;
}

fn fatalQueryParseIssue(issue: QueryParseIssue) noreturn {
    switch (issue) {
        .missing_value => |flag| cli.argumentError("{s} requires a value", .{flag}),
        .duplicate => |flag| cli.argumentError("{s} may only be provided once", .{flag}),
        .unknown => |flag| cli.argumentError("unknown query flag: {s}", .{flag}),
        .invalid_integer => |value| cli.argumentError("invalid integer for {s}: {s}", .{ value.flag, value.value }),
        .non_positive => |value| cli.argumentError("{s} must be greater than zero: {s}", .{ value.flag, value.value }),
        .negative => |value| cli.argumentError("{s} must not be negative: {s}", .{ value.flag, value.value }),
        .too_large => |value| cli.argumentError("{s} exceeds the supported maximum: {s}", .{ value.flag, value.value }),
        .conflicting_search => cli.argumentError("only one of --text or --text-json (--full-text-search or --full-text-search-json) may be provided", .{}),
        .semantic_offset => cli.argumentError("--offset is not supported with --semantic", .{}),
        .missing_table => cli.argumentError("--table is required", .{}),
        .mixed_shapes => cli.argumentError("--text, --semantic, --query, --fusion, --rerank, --graph, --computed and --post-filter replace --full-text-search, --semantic-search, --filter-query, --exclusion-query and --reranker; use one set", .{}),
        .incomplete_explain => cli.argumentError("Use --explain --analyze together to execute the query and include its profile", .{}),
        .semantic_without_indexes => cli.argumentError("--semantic requires --indexes", .{}),
    }
}

pub fn run(allocator: std.mem.Allocator, io: std.Io, client: *antfly_client.AntflyClient, args: *std.process.Args.Iterator) !void {
    const options = switch (parseQueryOptions(args.*)) {
        .value => |value| value,
        .issue => |issue| fatalQueryParseIssue(issue),
    };
    const table_name = options.table_name;
    const full_text_search = options.full_text_search;
    const full_text_search_json = options.full_text_search_json;
    const semantic_search = options.semantic_search;
    const fields_str = options.fields_str;
    const limit = options.limit;
    const offset = options.offset;
    const indexes_str = options.indexes_str;
    const filter_query = options.filter_query;
    const exclusion_query = options.exclusion_query;
    const aggregations_json = options.aggregations_json;
    const reranker_json = options.reranker_json;
    const pruner_json = options.pruner_json;

    var full_text_value: ?std.json.Parsed(antfly_client.types.RawQuery) = null;
    defer if (full_text_value) |*parsed| parsed.deinit();
    if (full_text_search) |q| {
        full_text_value = buildFullTextSearchValue(allocator, q);
    } else if (full_text_search_json) |q| {
        full_text_value = parseJsonArg(antfly_client.types.RawQuery, allocator, "--full-text-search-json", q);
    }

    var filter_value: ?std.json.Parsed(antfly_client.types.RawQuery) = null;
    defer if (filter_value) |*parsed| parsed.deinit();
    if (filter_query) |raw| filter_value = parseJsonArg(antfly_client.types.RawQuery, allocator, "--filter-query", raw);

    var exclusion_value: ?std.json.Parsed(antfly_client.types.RawQuery) = null;
    defer if (exclusion_value) |*parsed| parsed.deinit();
    if (exclusion_query) |raw| exclusion_value = parseJsonArg(antfly_client.types.RawQuery, allocator, "--exclusion-query", raw);

    var aggregations_value: ?std.json.Parsed(std.json.ArrayHashMap(antfly_client.types.AggregationRequest)) = null;
    defer if (aggregations_value) |*parsed| parsed.deinit();
    if (aggregations_json) |raw| {
        aggregations_value = parseJsonArg(std.json.ArrayHashMap(antfly_client.types.AggregationRequest), allocator, "--aggregations", raw);
    }

    var reranker_value: ?std.json.Parsed(antfly_client.types.RerankerConfig) = null;
    defer if (reranker_value) |*parsed| parsed.deinit();
    if (reranker_json) |raw| reranker_value = parseJsonArg(antfly_client.types.RerankerConfig, allocator, "--reranker", raw);

    var pruner_value: ?std.json.Parsed(antfly_client.types.Pruner) = null;
    defer if (pruner_value) |*parsed| parsed.deinit();
    if (pruner_json) |raw| pruner_value = parseJsonArg(antfly_client.types.Pruner, allocator, "--pruner", raw);

    var fields: ?[]const []const u8 = null;
    defer if (fields) |slice| allocator.free(slice);
    if (fields_str) |raw| fields = try cli.splitCommaListAlloc(allocator, raw);

    var indexes: ?[]const []const u8 = null;
    defer if (indexes) |slice| allocator.free(slice);
    if (indexes_str) |raw| indexes = try cli.splitCommaListAlloc(allocator, raw);

    var stages = try StageFields.parse(allocator, options, indexes);
    defer stages.deinit();

    const body = antfly_client.types.QueryRequest{
        .query = stages.query,
        .retrievers = stages.retrievers,
        .fusion = stages.fusion,
        .rerank = stages.rerank,
        .graph = stages.graph,
        .computed = stages.computed,
        .post_filter = stages.post_filter,
        .full_text_search = if (full_text_value) |*parsed| parsed.value else null,
        .semantic_search = semantic_search,
        .indexes = if (options.semantic != null) null else indexes,
        .fields = fields,
        .limit = limit,
        .offset = offset,
        .filter_query = if (filter_value) |*parsed| parsed.value else null,
        .exclusion_query = if (exclusion_value) |*parsed| parsed.value else null,
        .aggregations = if (aggregations_value) |*parsed| parsed.value else null,
        .reranker = if (reranker_value) |*parsed| parsed.value else null,
        .pruner = if (pruner_value) |*parsed| parsed.value else null,
        .profile = if (options.analyze or (cli.isAgent() and cli.output.progress_enabled)) true else null,
    };

    if (table_name) |tbl| {
        if (options.wait_ready_ms) |timeout_ms| {
            var response = try @import("query_wait.zig").wait(io, client, tbl, body, timeout_ms);
            defer response.deinit();
            try writeQueryResult(allocator, io, response.data.?.value);
            return;
        }
        // Readiness is diagnostic, so overlap it with the data-plane request
        // and cancel it as soon as a successful query returns. On query
        // failure, allow the bounded advisory to finish so users retain useful
        // diagnostics for missing or incompatible explicitly selected indexes.
        var advisory: SemanticReadinessAdvisory = .{};
        defer advisory.cancel(io);
        if (shouldRunSemanticReadinessAdvisory(semantic_search orelse options.semantic, indexes)) {
            // Never fail a real query because its best-effort diagnostic could
            // not be scheduled on this I/O backend.
            advisory.start(io, client, tbl, indexes.?) catch {};
        }
        var resp = client.queryTable(tbl, body) catch |err| {
            // Explicit selection overlaps the bounded readiness lookup with
            // the query. With implicit selection, defer the lookup until the
            // query actually fails: successful requests keep the fast path,
            // while failures still explain an empty table index catalog.
            if (!cli.isAgent() and !advisory.awaitOnQueryFailure(io) and (semantic_search != null or options.semantic != null)) {
                index_readiness.warnIfSemanticIndexesAreNotReady(client, tbl, indexes);
            }
            return err;
        };
        advisory.cancel(io);
        defer resp.deinit();
        if (resp.data) |data| {
            try writeQueryResult(allocator, io, data.value);
        }
    } else {
        var resp = try client.query(body);
        defer resp.deinit();
        if (resp.data) |data| {
            try writeQueryResult(allocator, io, data.value);
        }
    }
}

test "query parser fails closed for missing malformed duplicate and incompatible options" {
    var aggregation_args = [_][*:0]const u8{ "--limit", "0", "--aggregations", "{}" };
    try std.testing.expect(parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = aggregation_args[0..] })).value.limit == 0);
    try std.testing.expect(parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = aggregation_args[0..2] })).issue == .non_positive);

    var profile_args = [_][*:0]const u8{ "--table", "docs", "--explain", "--analyze" };
    const plan = parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = profile_args[0..] }));
    try std.testing.expect(plan.value.analyze and plan.value.explain);
    const incomplete = parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = profile_args[0..3] }));
    try std.testing.expect(incomplete.issue == .incomplete_explain);

    var valid_argv = [_][*:0]const u8{ "--table", "docs", "--semantic-search", "alpha", "--limit", "5", "--indexes", "dense" };
    const valid = parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = valid_argv[0..] }));
    try std.testing.expectEqualStrings("alpha", valid.value.semantic_search.?);
    try std.testing.expectEqual(@as(?i64, 5), valid.value.limit);

    var missing_argv = [_][*:0]const u8{"--semantic-search"};
    const missing = parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = missing_argv[0..] }));
    try std.testing.expectEqualStrings("--semantic-search", missing.issue.missing_value);

    var malformed_argv = [_][*:0]const u8{ "--limit", "many" };
    const malformed = parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = malformed_argv[0..] }));
    try std.testing.expectEqualStrings("many", malformed.issue.invalid_integer.value);

    var duplicate_argv = [_][*:0]const u8{ "--table", "docs", "-t", "other" };
    const duplicate = parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = duplicate_argv[0..] }));
    try std.testing.expectEqualStrings("-t", duplicate.issue.duplicate);

    var offset_argv = [_][*:0]const u8{ "--semantic-search", "alpha", "--offset", "1" };
    const offset = parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = offset_argv[0..] }));
    try std.testing.expect(offset.issue == .semantic_offset);

    var typo_argv = [_][*:0]const u8{ "--semantic-serach", "alpha" };
    const typo = parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = typo_argv[0..] }));
    try std.testing.expectEqualStrings("--semantic-serach", typo.issue.unknown);

    var tableless_argv = [_][*:0]const u8{ "--semantic-search", "alpha" };
    const tableless = parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = tableless_argv[0..] }));
    try std.testing.expect(tableless.issue == .missing_table);

    var global_full_text_argv = [_][*:0]const u8{ "--full-text-search", "alpha" };
    const global_full_text = parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = global_full_text_argv[0..] }));
    try std.testing.expect(global_full_text == .value);
    try std.testing.expect(global_full_text.value.table_name == null);
}

test "semantic readiness advisory only observes explicitly selected indexes" {
    const selected = [_][]const u8{"dense"};
    try std.testing.expect(shouldRunSemanticReadinessAdvisory("alpha", &selected));
    try std.testing.expect(!shouldRunSemanticReadinessAdvisory("alpha", null));
    try std.testing.expect(!shouldRunSemanticReadinessAdvisory(null, &selected));
}

test "successful semantic query cancels a slow readiness advisory" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const State = struct {
        var test_io: std.Io = undefined;
        var status_entered = std.atomic.Value(bool).init(false);
        var release_status = std.atomic.Value(bool).init(false);

        fn statusRequest(_: httpx.testing_mod.RequestInfo) !void {
            status_entered.store(true, .release);
            while (!release_status.load(.acquire)) {
                try test_io.sleep(std.Io.Duration.fromMilliseconds(1), .awake);
            }
        }

        fn queryRequest(_: httpx.testing_mod.RequestInfo) !void {
            // Ensure the advisory owns a live, deliberately stalled request
            // before the data-plane response is allowed to complete.
            while (!status_entered.load(.acquire)) {
                try test_io.sleep(std.Io.Duration.fromMilliseconds(1), .awake);
            }
        }
    };
    State.test_io = io;
    State.status_entered.store(false, .release);
    State.release_status.store(false, .release);

    var server = try httpx.TestServer.start(alloc, io, &.{
        .{
            .method = .GET,
            .path = "/db/v1/tables/docs/indexes",
            .respond = .{ .body = "[]" },
            .assert_request = State.statusRequest,
        },
        .{
            .method = .POST,
            .path = "/db/v1/tables/docs/query",
            .respond = .{ .body = "{\"responses\":[]}" },
            .assert_request = State.queryRequest,
        },
    });
    defer server.deinit();

    var http = httpx.Client.initWithConfig(alloc, io, .{
        .keep_alive = false,
        .retry_policy = .{ .max_retries = 0 },
    });
    defer http.deinit();
    var client = try antfly_client.AntflyClient.init(alloc, &http, server.baseUrl());
    defer client.deinit();

    const ServerTask = struct {
        fn runServer(test_server: *httpx.TestServer) std.Io.Cancelable!void {
            test_server.handleOne() catch return;
        }
    };
    var server_group: std.Io.Group = .init;
    try server_group.concurrent(io, ServerTask.runServer, .{&server});
    try server_group.concurrent(io, ServerTask.runServer, .{&server});
    var server_group_active = true;
    defer if (server_group_active) server_group.cancel(io);

    var query_succeeded = std.atomic.Value(bool).init(false);
    var query_failed = std.atomic.Value(bool).init(false);
    const QueryTask = struct {
        fn runQuery(
            test_io: std.Io,
            test_client: *antfly_client.AntflyClient,
            succeeded: *std.atomic.Value(bool),
            failed: *std.atomic.Value(bool),
        ) std.Io.Cancelable!void {
            var argv = [_][*:0]const u8{
                "--table",
                "docs",
                "--semantic-search",
                "alpha",
                "--indexes",
                "dense",
            };
            var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
            run(std.testing.allocator, test_io, test_client, &args) catch {
                failed.store(true, .release);
                return;
            };
            succeeded.store(true, .release);
        }
    };
    var query_group: std.Io.Group = .init;
    try query_group.concurrent(io, QueryTask.runQuery, .{ io, &client, &query_succeeded, &query_failed });
    var query_group_active = true;
    defer if (query_group_active) query_group.cancel(io);

    // The status handler remains blocked until after this loop. Completion
    // therefore proves that a successful query canceled instead of awaiting
    // the advisory request.
    for (0..500) |_| {
        if (query_succeeded.load(.acquire) or query_failed.load(.acquire)) break;
        try io.sleep(std.Io.Duration.fromMilliseconds(1), .awake);
    }
    const completed_before_status = query_succeeded.load(.acquire);
    State.release_status.store(true, .release);
    try query_group.await(io);
    query_group_active = false;
    server_group.await(io) catch {};
    server_group_active = false;
    try std.testing.expect(!query_failed.load(.acquire));
    try std.testing.expect(completed_before_status);
}

test "semantic readiness requires compatible policy-aware coverage" {
    try std.testing.expect(!index_readiness.embeddingIndexReady(.{
        .index_type = .embeddings,
        .backfill_state = "ready",
        .rebuilding = false,
    }));
    try std.testing.expect(!index_readiness.embeddingIndexReady(.{
        .index_type = .embeddings,
        .backfill_state = "running",
        .rebuilding = true,
    }));

    try std.testing.expect(index_readiness.embeddingIndexReady(.{
        .index_type = .embeddings,
        .backfill_state = "ready",
        .rebuilding = false,
        .coverage = .{
            .policy = .strict,
            .observation_complete = true,
            .observation_incomplete_reasons = &.{},
            .config_fingerprint = "0123456789abcdef",
            .summary_ready = true,
            .config_mismatch_group_count = 0,
            .source_total = 1,
            .produced = 1,
            .skipped = 0,
            .terminal_failed = 0,
            .covered = 1,
            .settled = 1,
            .uncovered = 0,
            .pending = 0,
            .complete = true,
            .healthy = true,
            .degraded = false,
        },
    }));

    try std.testing.expect(!index_readiness.embeddingIndexReady(.{
        .index_type = .embeddings,
        .backfill_state = "ready",
        .rebuilding = false,
        .coverage = .{
            .policy = .strict,
            .observation_complete = true,
            .observation_incomplete_reasons = &.{.config_mismatch},
            .config_fingerprint = "0123456789abcdef",
            .summary_ready = true,
            .config_mismatch_group_count = 1,
            .source_total = 1,
            .produced = 1,
            .skipped = 0,
            .terminal_failed = 0,
            .covered = 1,
            .settled = 1,
            .uncovered = 0,
            .pending = 0,
            .complete = true,
            .healthy = false,
            .degraded = true,
        },
    }));
}

const LookupOptions = struct {
    table_name: ?[]const u8 = null,
    key: ?[]const u8 = null,
    read_consistency: ?[]const u8 = null,
    fields: ?[]const u8 = null,
    filter_query: ?[]const u8 = null,
    decrypt: bool = false,
};

const LookupParseIssue = union(enum) {
    missing_value: []const u8,
    duplicate: []const u8,
    unknown: []const u8,
    invalid_fields,
    invalid_read_consistency: []const u8,
};

const LookupParseResult = union(enum) { value: LookupOptions, issue: LookupParseIssue };

fn parseLookupOptions(iterator: std.process.Args.Iterator) LookupParseResult {
    var args = iterator;
    var options: LookupOptions = .{};
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--table") or std.mem.eql(u8, arg, "-t")) {
            if (options.table_name != null) return .{ .issue = .{ .duplicate = arg } };
            options.table_name = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
        } else if (std.mem.eql(u8, arg, "--key") or std.mem.eql(u8, arg, "-k")) {
            if (options.key != null) return .{ .issue = .{ .duplicate = arg } };
            options.key = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
        } else if (std.mem.eql(u8, arg, "--read-consistency")) {
            if (options.read_consistency != null) return .{ .issue = .{ .duplicate = arg } };
            const value = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
            if (!std.mem.eql(u8, value, "read_index") and !std.mem.eql(u8, value, "stale")) {
                return .{ .issue = .{ .invalid_read_consistency = value } };
            }
            options.read_consistency = value;
        } else if (std.mem.eql(u8, arg, "--fields")) {
            if (options.fields != null) return .{ .issue = .{ .duplicate = arg } };
            const fields = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
            var paths = std.mem.splitScalar(u8, fields, ',');
            while (paths.next()) |path| {
                if (std.mem.trim(u8, path, " \t\r\n").len != path.len or path.len == 0 or
                    std.mem.eql(u8, path, "-") or std.mem.startsWith(u8, path, "--"))
                    return .{ .issue = .invalid_fields };
            }
            options.fields = fields;
        } else if (std.mem.eql(u8, arg, "--filter-query")) {
            if (options.filter_query != null) return .{ .issue = .{ .duplicate = arg } };
            options.filter_query = args.next() orelse return .{ .issue = .{ .missing_value = arg } };
        } else if (std.mem.eql(u8, arg, "--decrypt")) {
            if (options.decrypt) return .{ .issue = .{ .duplicate = arg } };
            options.decrypt = true;
        } else {
            return .{ .issue = .{ .unknown = arg } };
        }
    }
    return .{ .value = options };
}

fn fatalLookupParseIssue(issue: LookupParseIssue) noreturn {
    switch (issue) {
        .missing_value => |flag| cli.argumentError("{s} requires a value", .{flag}),
        .duplicate => |flag| cli.argumentError("{s} may only be provided once", .{flag}),
        .unknown => |flag| cli.argumentError("unknown lookup option: {s}", .{flag}),
        .invalid_fields => cli.argumentError("--fields requires comma-separated paths without surrounding spaces", .{}),
        .invalid_read_consistency => |value| cli.argumentError("invalid --read-consistency {s}; expected read_index or stale", .{value}),
    }
}

pub fn lookup(allocator: std.mem.Allocator, io: std.Io, client: *antfly_client.AntflyClient, args: *std.process.Args.Iterator) !void {
    const options = switch (parseLookupOptions(args.*)) {
        .value => |value| value,
        .issue => |issue| fatalLookupParseIssue(issue),
    };

    const tbl = options.table_name orelse cli.argumentError("--table is required", .{});
    const k = options.key orelse cli.argumentError("--key is required", .{});

    if (options.filter_query) |raw| {
        const contract = @import("antfly_public_limits").managed_document;
        contract.validateFilter(allocator, raw) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => cli.argumentError("--filter-query requires a managed document term or a conjunction of public terms", .{}),
        };
    }
    var resp = try client.lookupKey(tbl, k, .{
        .fields = options.fields,
        .filter_query = options.filter_query,
        .consistency = options.read_consistency,
        .decrypt = if (options.decrypt) "true" else null,
    });
    defer resp.deinit();
    cli.expectHttpSuccess(resp);
    cli.output.context = .{ .scope = .lookup, .execution = .complete };
    if (resp.data) |data| {
        try cli.writeJson(allocator, io, data.value);
    } else return error.InvalidApiResponse;
}

fn writeQueryResult(allocator: std.mem.Allocator, io: std.Io, value: antfly_client.types.QueryResponses) !void {
    var failed = false;
    if (value.responses) |responses| for (responses) |response| {
        if (response.status < 200 or response.status >= 300 or response.@"error" != null) failed = true;
        if (response.profile) |profile| {
            cli.output.progressStats(io, .{ .took_ms = response.took, .profile = profile });
            if (profile == .object) if (profile.object.get("shards")) |shards| {
                if (shards == .object) if (shards.object.get("failed")) |count| {
                    if (count == .integer and count.integer > 0) failed = true;
                    if (count == .number_string and (std.fmt.parseInt(u64, count.number_string, 10) catch 0) > 0) failed = true;
                };
            };
        }
    };
    cli.output.context = .{ .scope = .search, .execution = if (failed) .partial else if (value.responses != null) .complete else .unknown };
    try cli.writeJson(allocator, io, value);
    if (failed) return error.PartialQueryExecution;
}

test "lookup parser accepts read consistency and decryption and rejects invalid options" {
    var valid_argv = [_][*:0]const u8{ "--table", "docs", "--key", "doc:a", "--read-consistency", "stale", "--decrypt", "--fields", "patient.*,-patient.notes" };
    const valid = parseLookupOptions(std.process.Args.Iterator.init(.{ .vector = valid_argv[0..] }));
    try std.testing.expectEqualStrings("doc:a", valid.value.key.?);
    try std.testing.expect(valid.value.filter_query == null);
    const term = "{\"term\":{\"visits\":7}}";
    var filtered = [_][*:0]const u8{ "--filter-query", term, "--decrypt" };
    const parsed = parseLookupOptions(std.process.Args.Iterator.init(.{ .vector = filtered[0..] }));
    try std.testing.expectEqualStrings(term, parsed.value.filter_query.?);
    try std.testing.expect(parsed.value.decrypt);
    var conflicting = [_][*:0]const u8{ "--filter-query", term, "--filter-query", term };
    try std.testing.expectEqualStrings("--filter-query", parseLookupOptions(std.process.Args.Iterator.init(.{ .vector = conflicting[0..] })).issue.duplicate);
    try std.testing.expectEqualStrings("stale", valid.value.read_consistency.?);
    try std.testing.expect(valid.value.decrypt);
    try std.testing.expectEqualStrings("patient.*,-patient.notes", valid.value.fields.?);
    for ([_][*:0]const u8{ "", "title,", "title, -notes", "--decrypt", "-" }) |bad| {
        var argv = [_][*:0]const u8{ "--fields", bad };
        try std.testing.expect(parseLookupOptions(std.process.Args.Iterator.init(.{ .vector = argv[0..] })).issue == .invalid_fields);
    }
    var repeated = [_][*:0]const u8{ "--fields", "title", "--fields", "notes" };
    try std.testing.expectEqualStrings("--fields", parseLookupOptions(std.process.Args.Iterator.init(.{ .vector = repeated[0..] })).issue.duplicate);

    var unknown_argv = [_][*:0]const u8{ "--table", "docs", "--key", "doc:a", "--typo" };
    const unknown = parseLookupOptions(std.process.Args.Iterator.init(.{ .vector = unknown_argv[0..] }));
    try std.testing.expectEqualStrings("--typo", unknown.issue.unknown);

    var duplicate_argv = [_][*:0]const u8{ "--key", "a", "-k", "b" };
    const duplicate = parseLookupOptions(std.process.Args.Iterator.init(.{ .vector = duplicate_argv[0..] }));
    try std.testing.expectEqualStrings("-k", duplicate.issue.duplicate);

    var missing_argv = [_][*:0]const u8{"--key"};
    const missing = parseLookupOptions(std.process.Args.Iterator.init(.{ .vector = missing_argv[0..] }));
    try std.testing.expectEqualStrings("--key", missing.issue.missing_value);

    var invalid_consistency_argv = [_][*:0]const u8{ "--read-consistency", "eventual" };
    const invalid_consistency = parseLookupOptions(std.process.Args.Iterator.init(.{ .vector = invalid_consistency_argv[0..] }));
    try std.testing.expectEqualStrings("eventual", invalid_consistency.issue.invalid_read_consistency);
}

/// The stage-shaped request members the CLI flags build. `--text` and
/// `--text-json` make one `text` retriever; `--semantic` makes one semantic
/// retriever per index in `--indexes`, named by the index.
const StageFields = struct {
    arena: std.heap.ArenaAllocator,
    query: ?std.json.Value = null,
    retrievers: ?std.json.ArrayHashMap(antfly_client.types.QueryRetriever) = null,
    fusion: ?antfly_client.types.QueryFusion = null,
    rerank: ?[]const antfly_client.types.QueryRerankStage = null,
    graph: ?antfly_client.types.GraphQueries = null,
    computed: ?std.json.Value = null,
    post_filter: ?std.json.Value = null,

    fn parse(allocator: std.mem.Allocator, options: QueryOptions, indexes: ?[]const []const u8) !StageFields {
        var fields: StageFields = .{ .arena = std.heap.ArenaAllocator.init(allocator) };
        errdefer fields.arena.deinit();
        const a = fields.arena.allocator();
        if (options.query_json) |raw| fields.query = parseJsonLeaky(std.json.Value, a, "--query", raw);
        if (options.fusion_json) |raw| fields.fusion = parseJsonLeaky(antfly_client.types.QueryFusion, a, "--fusion", raw);
        if (options.rerank_json) |raw| fields.rerank = parseJsonLeaky([]const antfly_client.types.QueryRerankStage, a, "--rerank", raw);
        if (options.graph_json) |raw| fields.graph = parseJsonLeaky(antfly_client.types.GraphQueries, a, "--graph", raw);
        if (options.computed_json) |raw| fields.computed = parseJsonLeaky(std.json.Value, a, "--computed", raw);
        if (options.post_filter_json) |raw| fields.post_filter = parseJsonLeaky(std.json.Value, a, "--post-filter", raw);
        if (options.text == null and options.text_json == null and options.semantic == null) return fields;

        var retrievers = std.json.ObjectMap.empty;
        if (options.text != null or options.text_json != null) {
            const tree: std.json.Value = if (options.text) |text| blk: {
                var query_string = std.json.ObjectMap.empty;
                try query_string.put(a, "query", .{ .string = text });
                break :blk .{ .object = query_string };
            } else parseJsonLeaky(std.json.Value, a, "--text-json", options.text_json.?);
            var text_retriever = std.json.ObjectMap.empty;
            try text_retriever.put(a, "query", tree);
            var retriever = std.json.ObjectMap.empty;
            try retriever.put(a, "text", .{ .object = text_retriever });
            try retrievers.put(a, "text", .{ .object = retriever });
        }
        if (options.semantic != null and indexes.?.len == 0) cli.argumentError("--semantic requires a nonempty index name", .{});
        if (options.semantic) |text| for (indexes.?) |index| {
            var semantic = std.json.ObjectMap.empty;
            try semantic.put(a, "index", .{ .string = index });
            try semantic.put(a, "text", .{ .string = text });
            var retriever = std.json.ObjectMap.empty;
            try retriever.put(a, "semantic", .{ .object = semantic });
            if (retrievers.contains(index)) cli.argumentError("--indexes names {s} twice", .{index});
            try retrievers.put(a, index, .{ .object = retriever });
        };
        const encoded = try std.json.Stringify.valueAlloc(a, std.json.Value{ .object = retrievers }, .{});
        fields.retrievers = parseJsonLeaky(std.json.ArrayHashMap(antfly_client.types.QueryRetriever), a, "--text/--semantic", encoded);
        return fields;
    }

    fn deinit(self: *StageFields) void {
        self.arena.deinit();
    }
};

fn parseJsonLeaky(comptime T: type, a: std.mem.Allocator, flag: []const u8, raw: []const u8) T {
    return record_reader.parseFromSliceLeaky(T, a, raw, .{ .allocate = .alloc_always, .ignore_unknown_fields = false }) catch |err| {
        cli.argumentError("invalid JSON for {s}: {}", .{ flag, err });
    };
}

fn buildFullTextSearchValue(allocator: std.mem.Allocator, query: []const u8) std.json.Parsed(antfly_client.types.RawQuery) {
    const escaped = std.json.Stringify.valueAlloc(allocator, query, .{}) catch |err| {
        cli.fatal("failed to encode --full-text-search: {}", .{err});
    };
    defer allocator.free(escaped);

    const json_body = std.fmt.allocPrint(allocator, "{{\"query\":{s}}}", .{escaped}) catch |err| {
        cli.fatal("failed to build --full-text-search value: {}", .{err});
    };
    defer allocator.free(json_body);

    return parseJsonArg(antfly_client.types.RawQuery, allocator, "--full-text-search", json_body);
}

fn parseJsonArg(comptime T: type, allocator: std.mem.Allocator, flag: []const u8, raw: []const u8) std.json.Parsed(T) {
    return record_reader.parseFromSlice(T, allocator, raw, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = false,
    }) catch |err| {
        cli.argumentError("invalid JSON for {s}: {}", .{ flag, err });
    };
}

test "query parser accepts the stage-shaped flags and rejects mixing them with the older ones" {
    const stage_argv = [_][*:0]const u8{ "--table", "wiki", "--text", "body:Einstein", "--semantic", "relativity", "--indexes", "title_body", "--fusion", "{\"method\":\"rsf\"}", "--rerank", "[{\"model\":{\"provider\":\"antfly\",\"field\":\"body\"}}]" };
    const parsed = parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = &stage_argv }));
    try std.testing.expectEqualStrings("body:Einstein", parsed.value.text.?);
    var fields = try StageFields.parse(std.testing.allocator, parsed.value, &.{"title_body"});
    defer fields.deinit();
    try std.testing.expectEqual(@as(usize, 2), fields.retrievers.?.map.count());
    try std.testing.expect(fields.retrievers.?.map.get("title_body") != null);
    try std.testing.expectEqual(@as(usize, 1), fields.rerank.?.len);

    const mixed_argv = [_][*:0]const u8{ "--text", "a", "--filter-query", "{}" };
    try std.testing.expect(parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = &mixed_argv })).issue == .mixed_shapes);
    const no_index_argv = [_][*:0]const u8{ "--table", "wiki", "--semantic", "a" };
    try std.testing.expect(parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = &no_index_argv })).issue == .semantic_without_indexes);
    const both_text_argv = [_][*:0]const u8{ "--text", "a", "--text-json", "{}" };
    try std.testing.expect(parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = &both_text_argv })).issue == .conflicting_search);
}

test "query wake parser requires a table and a bounded positive deadline" {
    const valid_argv = [_][*:0]const u8{ "--table", "wiki", "--wait-ready-ms", "20000" };
    const valid = parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = &valid_argv }));
    try std.testing.expectEqual(@as(?u64, 20000), valid.value.wait_ready_ms);
    const tableless_argv = [_][*:0]const u8{ "--wait-ready-ms", "20000" };
    try std.testing.expect(parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = &tableless_argv })).issue == .missing_table);
    const missing_argv = [_][*:0]const u8{"--wait-ready-ms"};
    try std.testing.expect(parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = &missing_argv })).issue == .missing_value);
    const zero_argv = [_][*:0]const u8{ "--wait-ready-ms", "0" };
    try std.testing.expect(parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = &zero_argv })).issue == .non_positive);
    const large_argv = [_][*:0]const u8{ "--wait-ready-ms", "4294967296" };
    try std.testing.expect(parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = &large_argv })).issue == .too_large);
    const duplicate_argv = [_][*:0]const u8{ "--wait-ready-ms", "1", "--wait-ready-ms", "2" };
    try std.testing.expect(parseQueryOptions(std.process.Args.Iterator.init(.{ .vector = &duplicate_argv })).issue == .duplicate);
}
