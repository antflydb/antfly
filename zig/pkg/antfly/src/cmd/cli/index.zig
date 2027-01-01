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
const antfly = @import("../../cli_root.zig");
const antfly_client = @import("antfly-client");
const cli = @import("mod.zig");
const maintenance = @import("maintenance.zig");
const index_readiness = @import("index_readiness.zig");
const platform_time = antfly.platform_time;

const default_wait_timeout_ms: u64 = 10 * 60 * 1000;
const default_wait_poll_ms: u64 = 1000;
// Preserve the HTTP client's normal per-attempt ceiling even when the overall
// wait budget is much larger, so stalled requests cannot suppress retries and
// progress reporting for minutes.
const max_wait_request_timeout_ms: u64 = 30_000;
const max_wait_retry_delay_ms: u64 = 5000;
// The explicit server readiness contract covers scheduler/publication
// handoffs. Retain one confirmation for mixed-version deployments where an
// older server can still return the legacy derived status shape.
const ready_confirmation_observations: u8 = 2;
const ready_confirmation_delay_ms: u64 = 100;
const wait_progress_report_interval_ns: u64 = 10 * std.time.ns_per_s;

pub fn run(allocator: std.mem.Allocator, io: std.Io, client: *antfly_client.AntflyClient, args: *std.process.Args.Iterator) !void {
    var command_args = args.*;
    const route = parseRoute(args.*);
    if (route.subcommand) |command| {
        if (std.mem.eql(u8, command, "maintenance")) return maintenance.run(allocator, io, client, .index, args);
    }
    if (route.missing_value_arg) |arg| cli.argumentError("{s} requires a value", .{arg});
    if (route.duplicate_arg) |arg| cli.argumentError("{s} may only be provided once", .{arg});
    if (route.unknown_arg) |arg| cli.argumentError("unknown index option or subcommand: {s}", .{arg});
    const tbl = route.table_name orelse cli.argumentError("--table is required for index commands", .{});

    if (route.subcommand) |cmd| {
        if (std.mem.eql(u8, cmd, "create")) return createIndex(allocator, client, tbl, &command_args);
        if (std.mem.eql(u8, cmd, "drop")) return dropIndex(client, tbl, null, &command_args);
        if (std.mem.eql(u8, cmd, "list")) return listIndexes(allocator, io, client, tbl, &command_args);
        if (std.mem.eql(u8, cmd, "get")) return getIndex(allocator, io, client, tbl, null, &command_args);
        if (std.mem.eql(u8, cmd, "wait")) return waitForIndex(allocator, io, client, tbl, null, &command_args);
        cli.argumentError("unknown index subcommand: {s}", .{cmd});
    }

    if (route.index_name) |idx| {
        _ = idx;
        return getIndex(allocator, io, client, tbl, null, &command_args);
    }
    return listIndexes(allocator, io, client, tbl, &command_args);
}

const Route = struct {
    table_name: ?[]const u8 = null,
    index_name: ?[]const u8 = null,
    subcommand: ?[]const u8 = null,
    unknown_arg: ?[]const u8 = null,
    duplicate_arg: ?[]const u8 = null,
    missing_value_arg: ?[]const u8 = null,
};

fn nextRouteValue(
    args: *std.process.Args.Iterator,
    flag: []const u8,
    missing_value_arg: *?[]const u8,
) ?[]const u8 {
    const value = args.next() orelse {
        missing_value_arg.* = missing_value_arg.* orelse flag;
        return null;
    };
    if (std.mem.startsWith(u8, value, "-")) {
        missing_value_arg.* = missing_value_arg.* orelse flag;
        return null;
    }
    return value;
}

fn parseRoute(iterator: std.process.Args.Iterator) Route {
    var args = iterator;
    var route: Route = .{};
    var create_only_arg: ?[]const u8 = null;
    var list_only_arg: ?[]const u8 = null;
    var wait_only_arg: ?[]const u8 = null;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--table") or std.mem.eql(u8, arg, "-t")) {
            if (route.table_name != null and route.duplicate_arg == null) route.duplicate_arg = arg;
            route.table_name = nextRouteValue(&args, arg, &route.missing_value_arg);
        } else if (std.mem.eql(u8, arg, "--index") or std.mem.eql(u8, arg, "-i")) {
            if (route.index_name != null and route.duplicate_arg == null) route.duplicate_arg = arg;
            route.index_name = nextRouteValue(&args, arg, &route.missing_value_arg);
        } else if (std.mem.eql(u8, arg, "--type") or std.mem.eql(u8, arg, "--field") or
            std.mem.eql(u8, arg, "--template") or std.mem.eql(u8, arg, "--embedder") or
            std.mem.eql(u8, arg, "--chunker") or std.mem.eql(u8, arg, "--dimension") or
            std.mem.eql(u8, arg, "--coverage-policy") or std.mem.eql(u8, arg, "--publication-policy") or
            std.mem.eql(u8, arg, "--distance-metric"))
        {
            if (create_only_arg == null) create_only_arg = arg;
            _ = nextRouteValue(&args, arg, &route.missing_value_arg);
        } else if (std.mem.eql(u8, arg, "--external")) {
            if (create_only_arg == null) create_only_arg = arg;
        } else if (std.mem.eql(u8, arg, "--output") or std.mem.eql(u8, arg, "-o")) {
            if (list_only_arg == null) list_only_arg = arg;
            _ = nextRouteValue(&args, arg, &route.missing_value_arg);
        } else if (std.mem.eql(u8, arg, "--timeout") or std.mem.eql(u8, arg, "--poll-interval") or
            std.mem.eql(u8, arg, "--until"))
        {
            if (wait_only_arg == null) wait_only_arg = arg;
            _ = nextRouteValue(&args, arg, &route.missing_value_arg);
        } else if (std.mem.eql(u8, arg, "maintenance")) {
            route.subcommand = "maintenance";
            return route;
        } else if (std.mem.eql(u8, arg, "create") or std.mem.eql(u8, arg, "drop") or
            std.mem.eql(u8, arg, "list") or std.mem.eql(u8, arg, "get") or std.mem.eql(u8, arg, "wait"))
        {
            if (route.subcommand == null) {
                route.subcommand = arg;
            } else if (route.duplicate_arg == null) {
                route.duplicate_arg = arg;
            }
        } else if (std.mem.eql(u8, arg, "--verbose")) {
            if (list_only_arg == null) list_only_arg = arg;
        } else {
            if (route.unknown_arg == null) route.unknown_arg = arg;
        }
    }

    const action = route.subcommand orelse if (route.index_name != null) "get" else "list";
    if (std.mem.eql(u8, action, "create")) {
        route.unknown_arg = route.unknown_arg orelse list_only_arg orelse wait_only_arg;
    } else if (std.mem.eql(u8, action, "list")) {
        route.unknown_arg = route.unknown_arg orelse create_only_arg orelse wait_only_arg;
    } else if (std.mem.eql(u8, action, "wait")) {
        route.unknown_arg = route.unknown_arg orelse create_only_arg orelse list_only_arg;
    } else {
        route.unknown_arg = route.unknown_arg orelse create_only_arg orelse list_only_arg orelse wait_only_arg;
    }
    return route;
}

test "index route accepts flags before and after the action" {
    var documented_argv = [_][*:0]const u8{ "list", "--table", "wikipedia" };
    const documented = parseRoute(std.process.Args.Iterator.init(.{ .vector = documented_argv[0..] }));
    try std.testing.expectEqualStrings("list", documented.subcommand.?);
    try std.testing.expectEqualStrings("wikipedia", documented.table_name.?);

    var legacy_argv = [_][*:0]const u8{ "--table", "wikipedia", "list" };
    const legacy = parseRoute(std.process.Args.Iterator.init(.{ .vector = legacy_argv[0..] }));
    try std.testing.expectEqualStrings("list", legacy.subcommand.?);
    try std.testing.expectEqualStrings("wikipedia", legacy.table_name.?);

    var value_argv = [_][*:0]const u8{ "create", "--table", "docs", "--type", "list" };
    const value = parseRoute(std.process.Args.Iterator.init(.{ .vector = value_argv[0..] }));
    try std.testing.expectEqualStrings("create", value.subcommand.?);

    var flags_first_argv = [_][*:0]const u8{ "--table", "docs", "--type", "list", "create" };
    const flags_first = parseRoute(std.process.Args.Iterator.init(.{ .vector = flags_first_argv[0..] }));
    try std.testing.expectEqualStrings("create", flags_first.subcommand.?);

    var policy_argv = [_][*:0]const u8{ "create", "--table", "docs", "--coverage-policy", "partial" };
    const policy = parseRoute(std.process.Args.Iterator.init(.{ .vector = policy_argv[0..] }));
    try std.testing.expectEqualStrings("create", policy.subcommand.?);
    try std.testing.expect(policy.unknown_arg == null);

    var vector_options_argv = [_][*:0]const u8{ "create", "--table", "docs", "--external", "--distance-metric", "cosine" };
    const vector_options = parseRoute(std.process.Args.Iterator.init(.{ .vector = vector_options_argv[0..] }));
    try std.testing.expectEqualStrings("create", vector_options.subcommand.?);
    try std.testing.expect(vector_options.unknown_arg == null);

    var wait_argv = [_][*:0]const u8{ "wait", "--table", "docs", "--index", "dense", "--until", "searchable-artifacts=1" };
    const wait = parseRoute(std.process.Args.Iterator.init(.{ .vector = wait_argv[0..] }));
    try std.testing.expectEqualStrings("wait", wait.subcommand.?);
    try std.testing.expect(wait.unknown_arg == null);

    var wait_prefix_argv = [_][*:0]const u8{ "--until", "complete", "--index", "dense", "wait", "--table", "docs" };
    const wait_prefix = parseRoute(std.process.Args.Iterator.init(.{ .vector = wait_prefix_argv[0..] }));
    try std.testing.expectEqualStrings("wait", wait_prefix.subcommand.?);
    try std.testing.expect(wait_prefix.unknown_arg == null);

    var missing_until_argv = [_][*:0]const u8{ "wait", "--table", "docs", "--index", "dense", "--until" };
    const missing_until = parseRoute(std.process.Args.Iterator.init(.{ .vector = missing_until_argv[0..] }));
    try std.testing.expectEqualStrings("--until", missing_until.missing_value_arg.?);

    var legacy_wait_argv = [_][*:0]const u8{ "wait", "--table", "docs", "--index", "dense", "--queryable" };
    const legacy_wait = parseRoute(std.process.Args.Iterator.init(.{ .vector = legacy_wait_argv[0..] }));
    try std.testing.expectEqualStrings("--queryable", legacy_wait.unknown_arg.?);

    var legacy_complete_argv = [_][*:0]const u8{ "wait", "--table", "docs", "--index", "dense", "--complete" };
    const legacy_complete = parseRoute(std.process.Args.Iterator.init(.{ .vector = legacy_complete_argv[0..] }));
    try std.testing.expectEqualStrings("--complete", legacy_complete.unknown_arg.?);

    var shorthand_json_argv = [_][*:0]const u8{ "--table", "docs", "--output", "json" };
    const shorthand_json = parseRoute(std.process.Args.Iterator.init(.{ .vector = shorthand_json_argv[0..] }));
    try std.testing.expect(shorthand_json.subcommand == null);
    try std.testing.expect(shorthand_json.index_name == null);
    try std.testing.expect(shorthand_json.unknown_arg == null);

    var shorthand_invalid_argv = [_][*:0]const u8{ "--table", "docs", "--dimension", "3" };
    const shorthand_invalid = parseRoute(std.process.Args.Iterator.init(.{ .vector = shorthand_invalid_argv[0..] }));
    try std.testing.expectEqualStrings("--dimension", shorthand_invalid.unknown_arg.?);

    var duplicate_table_argv = [_][*:0]const u8{ "list", "--table", "docs", "-t", "other" };
    const duplicate_table = parseRoute(std.process.Args.Iterator.init(.{ .vector = duplicate_table_argv[0..] }));
    try std.testing.expectEqualStrings("-t", duplicate_table.duplicate_arg.?);

    var missing_index_argv = [_][*:0]const u8{ "--table", "docs", "--index" };
    const missing_index = parseRoute(std.process.Args.Iterator.init(.{ .vector = missing_index_argv[0..] }));
    try std.testing.expectEqualStrings("--index", missing_index.missing_value_arg.?);

    var swallowed_dimension_argv = [_][*:0]const u8{ "create", "--table", "docs", "--coverage-policy", "--dimension", "3" };
    const swallowed_dimension = parseRoute(std.process.Args.Iterator.init(.{ .vector = swallowed_dimension_argv[0..] }));
    try std.testing.expectEqualStrings("--coverage-policy", swallowed_dimension.missing_value_arg.?);

    var typo_argv = [_][*:0]const u8{ "create", "--table", "docs", "--dimensoin", "512" };
    const typo = parseRoute(std.process.Args.Iterator.init(.{ .vector = typo_argv[0..] }));
    try std.testing.expectEqualStrings("--dimensoin", typo.unknown_arg.?);
}

const IndexCreateConfigInput = struct {
    index_type: []const u8,
    field: ?[]const u8 = null,
    template: ?[]const u8 = null,
    embedder_json: ?[]const u8 = null,
    chunker_json: ?[]const u8 = null,
    dimension: ?i64 = null,
    coverage_policy: ?[]const u8 = null,
    publication_policy: ?[]const u8 = null,
    distance_metric: ?[]const u8 = null,
    external: bool = false,
};

fn isValidJsonObject(allocator: std.mem.Allocator, raw: []const u8) !bool {
    var parsed = std.json.parseFromSlice(std.json.Value, allocator, raw, .{}) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return false,
    };
    defer parsed.deinit();
    return parsed.value == .object;
}

fn buildIndexCreateConfig(
    allocator: std.mem.Allocator,
    input: IndexCreateConfigInput,
) !std.json.Parsed(antfly_client.types.CreateIndexRequest) {
    if (!std.mem.eql(u8, input.index_type, "full_text") and
        !std.mem.eql(u8, input.index_type, "embeddings") and
        !std.mem.eql(u8, input.index_type, "graph") and
        !std.mem.eql(u8, input.index_type, "algebraic"))
    {
        return error.InvalidIndexType;
    }
    if (input.coverage_policy != null and !std.mem.eql(u8, input.index_type, "embeddings")) {
        return error.CoveragePolicyRequiresEmbeddingsIndex;
    }
    if (input.publication_policy != null and !std.mem.eql(u8, input.index_type, "embeddings")) {
        return error.PublicationPolicyRequiresEmbeddingsIndex;
    }
    if ((input.distance_metric != null or input.external) and !std.mem.eql(u8, input.index_type, "embeddings")) {
        return error.VectorOptionRequiresEmbeddingsIndex;
    }
    if (input.external and input.dimension == null) return error.ExternalIndexRequiresDimension;
    if (input.external and
        (input.field != null or input.template != null or input.embedder_json != null or input.chunker_json != null))
    {
        return error.ExternalIndexHasManagedOptions;
    }
    if (input.embedder_json) |raw| {
        if (!try isValidJsonObject(allocator, raw)) return error.InvalidEmbedderJson;
    }
    if (input.chunker_json) |raw| {
        if (!try isValidJsonObject(allocator, raw)) return error.InvalidChunkerJson;
    }
    var out: std.Io.Writer.Allocating = .init(allocator);
    defer out.deinit();
    const writer = &out.writer;

    try writer.writeAll("{");
    try writer.print("\"type\":{f}", .{std.json.fmt(input.index_type, .{})});
    if (input.field) |field| try writer.print(",\"field\":{f}", .{std.json.fmt(field, .{})});
    if (input.template) |template| try writer.print(",\"template\":{f}", .{std.json.fmt(template, .{})});
    if (input.embedder_json) |embedder| try writer.print(",\"embedder\":{s}", .{embedder});
    if (input.chunker_json) |chunker| try writer.print(",\"chunker\":{s}", .{chunker});
    if (input.dimension) |dimension| try writer.print(",\"dimension\":{d}", .{dimension});
    if (input.coverage_policy) |policy| try writer.print(",\"coverage_policy\":{f}", .{std.json.fmt(policy, .{})});
    if (input.publication_policy) |policy| try writer.print(",\"publication_policy\":{f}", .{std.json.fmt(policy, .{})});
    if (input.distance_metric) |metric| try writer.print(",\"distance_metric\":{f}", .{std.json.fmt(metric, .{})});
    if (input.external) try writer.writeAll(",\"external\":true");
    try writer.writeAll("}");

    return record_reader.parseFromSlice(antfly_client.types.CreateIndexRequest, allocator, out.written(), .{
        .allocate = .alloc_always,
    });
}

pub fn createIndex(allocator: std.mem.Allocator, client: *antfly_client.AntflyClient, table_name: []const u8, args: *std.process.Args.Iterator) !void {
    var idx_name: ?[]const u8 = null;
    var idx_type: ?[]const u8 = null;
    var field: ?[]const u8 = null;
    var template: ?[]const u8 = null;
    var embedder_json: ?[]const u8 = null;
    var chunker_json: ?[]const u8 = null;
    var dimension: ?i64 = null;
    var coverage_policy: ?[]const u8 = null;
    var publication_policy: ?[]const u8 = null;
    var distance_metric: ?[]const u8 = null;
    var external = false;
    var external_set = false;

    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "create")) continue;
        if (std.mem.eql(u8, arg, "--index") or std.mem.eql(u8, arg, "-i")) {
            if (idx_name != null) cli.argumentError("--index may only be provided once", .{});
            idx_name = args.next() orelse cli.argumentError("{s} requires a value", .{arg});
        } else if (std.mem.eql(u8, arg, "--type")) {
            if (idx_type != null) cli.argumentError("--type may only be provided once", .{});
            idx_type = args.next() orelse cli.argumentError("--type requires a value", .{});
        } else if (std.mem.eql(u8, arg, "--field")) {
            if (field != null) cli.argumentError("--field may only be provided once", .{});
            field = args.next() orelse cli.argumentError("--field requires a value", .{});
        } else if (std.mem.eql(u8, arg, "--template")) {
            if (template != null) cli.argumentError("--template may only be provided once", .{});
            template = args.next() orelse cli.argumentError("--template requires a value", .{});
        } else if (std.mem.eql(u8, arg, "--embedder")) {
            if (embedder_json != null) cli.argumentError("--embedder may only be provided once", .{});
            embedder_json = args.next() orelse cli.argumentError("--embedder requires a JSON value", .{});
        } else if (std.mem.eql(u8, arg, "--chunker")) {
            if (chunker_json != null) cli.argumentError("--chunker may only be provided once", .{});
            chunker_json = args.next() orelse cli.argumentError("--chunker requires a JSON value", .{});
        } else if (std.mem.eql(u8, arg, "--dimension")) {
            if (dimension != null) cli.argumentError("--dimension may only be provided once", .{});
            const raw = args.next() orelse cli.argumentError("--dimension requires a value", .{});
            dimension = std.fmt.parseInt(i64, raw, 10) catch cli.argumentError("invalid --dimension value: {s}", .{raw});
            if (dimension.? <= 0) cli.argumentError("--dimension must be greater than zero", .{});
        } else if (std.mem.eql(u8, arg, "--coverage-policy")) {
            if (coverage_policy != null) cli.argumentError("--coverage-policy may only be provided once", .{});
            const raw = args.next() orelse cli.argumentError("--coverage-policy requires a value", .{});
            if (!std.mem.eql(u8, raw, "strict") and
                !std.mem.eql(u8, raw, "partial") and
                !std.mem.eql(u8, raw, "best_effort"))
            {
                cli.argumentError("invalid --coverage-policy value: {s}; expected strict, partial, or best_effort", .{raw});
            }
            coverage_policy = raw;
        } else if (std.mem.eql(u8, arg, "--publication-policy")) {
            if (publication_policy != null) cli.argumentError("--publication-policy may only be provided once", .{});
            const raw = args.next() orelse cli.argumentError("--publication-policy requires a value", .{});
            if (!std.mem.eql(u8, raw, "progressive") and !std.mem.eql(u8, raw, "atomic")) {
                cli.argumentError("invalid --publication-policy value: {s}; expected progressive or atomic", .{raw});
            }
            publication_policy = raw;
        } else if (std.mem.eql(u8, arg, "--distance-metric")) {
            if (distance_metric != null) cli.argumentError("--distance-metric may only be provided once", .{});
            const raw = args.next() orelse cli.argumentError("--distance-metric requires a value", .{});
            if (!std.mem.eql(u8, raw, "l2_squared") and
                !std.mem.eql(u8, raw, "inner_product") and
                !std.mem.eql(u8, raw, "cosine"))
            {
                cli.argumentError("invalid --distance-metric value: {s}; expected l2_squared, inner_product, or cosine", .{raw});
            }
            distance_metric = raw;
        } else if (std.mem.eql(u8, arg, "--external")) {
            if (external_set) cli.argumentError("--external may only be provided once", .{});
            external = true;
            external_set = true;
        } else if (std.mem.eql(u8, arg, "--table") or std.mem.eql(u8, arg, "-t")) {
            _ = args.next() orelse cli.argumentError("{s} requires a value", .{arg}); // already parsed
        } else {
            cli.argumentError("unknown index create option: {s}", .{arg});
        }
    }

    const name = idx_name orelse cli.argumentError("--index is required", .{});
    const index_type = idx_type orelse cli.argumentError("--type is required", .{});
    if (coverage_policy != null and !std.mem.eql(u8, index_type, "embeddings")) {
        cli.argumentError("--coverage-policy is only valid for embeddings indexes", .{});
    }
    if (publication_policy != null and !std.mem.eql(u8, index_type, "embeddings")) {
        cli.argumentError("--publication-policy is only valid for embeddings indexes", .{});
    }
    if ((distance_metric != null or external) and !std.mem.eql(u8, index_type, "embeddings")) {
        cli.argumentError("--distance-metric and --external are only valid for embeddings indexes", .{});
    }
    if (external and dimension == null) cli.argumentError("--external requires --dimension", .{});
    if (external and (field != null or template != null or embedder_json != null or chunker_json != null)) {
        cli.argumentError("--external cannot be combined with --field, --template, --embedder, or --chunker", .{});
    }

    var parsed = buildIndexCreateConfig(allocator, .{
        .index_type = index_type,
        .field = field,
        .template = template,
        .embedder_json = embedder_json,
        .chunker_json = chunker_json,
        .dimension = dimension,
        .coverage_policy = coverage_policy,
        .publication_policy = publication_policy,
        .distance_metric = distance_metric,
        .external = external,
    }) catch |err| switch (err) {
        error.InvalidIndexType => cli.argumentError("unsupported --type: {s}; expected full_text, embeddings, graph, or algebraic", .{index_type}),
        error.InvalidEmbedderJson => cli.argumentError("--embedder must be a valid JSON object", .{}),
        error.InvalidChunkerJson => cli.argumentError("--chunker must be a valid JSON object", .{}),
        else => cli.fatal("failed to build index config: {}", .{err}),
    };
    defer parsed.deinit();

    var response = try client.createIndex(table_name, name, parsed.value);
    defer response.deinit();
    try cli.output.mutationResponse(response);
    if (!cli.isAgent()) cli.output.notice("Create index command successful.\n", .{});
}

pub fn dropIndex(client: *antfly_client.AntflyClient, table_name: []const u8, pre_index: ?[]const u8, args: *std.process.Args.Iterator) !void {
    var idx_name = pre_index;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "drop")) continue;
        if (std.mem.eql(u8, arg, "--index") or std.mem.eql(u8, arg, "-i")) {
            const value = args.next() orelse cli.argumentError("{s} requires a value", .{arg});
            if (idx_name != null) cli.argumentError("--index may only be provided once", .{});
            idx_name = value;
        } else if (std.mem.eql(u8, arg, "--table") or std.mem.eql(u8, arg, "-t")) {
            _ = args.next() orelse cli.argumentError("{s} requires a value", .{arg});
        } else {
            cli.argumentError("unknown index drop option: {s}", .{arg});
        }
    }
    const name = idx_name orelse cli.argumentError("--index is required", .{});
    try client.dropIndex(table_name, name);
    try cli.output.acknowledge("index");
    if (!cli.isAgent()) cli.output.notice("Drop index command successful.\n", .{});
}

const ListOutput = enum { summary, json };

pub fn listIndexes(
    allocator: std.mem.Allocator,
    io: std.Io,
    client: *antfly_client.AntflyClient,
    table_name: []const u8,
    args: *std.process.Args.Iterator,
) !void {
    var output: ListOutput = .summary;
    var explicitly_selected = false;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "list")) continue;
        if (std.mem.eql(u8, arg, "--table") or std.mem.eql(u8, arg, "-t")) {
            _ = args.next() orelse cli.argumentError("{s} requires a value", .{arg});
        } else if (std.mem.eql(u8, arg, "--verbose")) {
            if (explicitly_selected) cli.argumentError("use only one of --verbose or --output json", .{});
            output = .json;
            try cli.output.selectFormat(.json);
            explicitly_selected = true;
        } else if (std.mem.eql(u8, arg, "--output") or std.mem.eql(u8, arg, "-o")) {
            if (explicitly_selected) cli.argumentError("use only one of --verbose or --output json", .{});
            const value = args.next() orelse cli.argumentError("--output requires json", .{});
            if (!std.mem.eql(u8, value, "json")) cli.argumentError("only JSON output is supported for index list", .{});
            output = .json;
            try cli.output.selectFormat(.json);
            explicitly_selected = true;
        } else {
            cli.argumentError("unknown index list option: {s}", .{arg});
        }
    }
    return listIndexesMode(allocator, io, client, table_name, output);
}

fn listIndexesMode(allocator: std.mem.Allocator, io: std.Io, client: *antfly_client.AntflyClient, table_name: []const u8, output: ListOutput) !void {
    cli.output.context = .{ .scope = .discovery, .execution = .complete };
    var resp = try client.listIndexes(table_name);
    defer resp.deinit();
    cli.expectHttpSuccess(resp);
    if (resp.data) |parsed| {
        if (output == .json or (cli.useJson() and !cli.output.policy.enveloped())) return cli.writeJson(allocator, io, parsed.value);
        const Summary = struct { name: []const u8, type: []const u8, state: []const u8, covered: ?u64, total: ?u64, searchable: ?u64, queryable: bool };
        const summaries = try allocator.alloc(Summary, parsed.value.len);
        defer allocator.free(summaries);
        for (parsed.value, summaries) |index, *result| {
            const summary = summarizeIndex(index);
            result.* = .{ .name = index_readiness.createdIndexName(index.config), .type = summary.index_type, .state = summary.state, .covered = summary.source_covered, .total = summary.source_total, .searchable = summary.visible, .queryable = summary.queryable };
        }
        try cli.writeJson(allocator, io, summaries);
    }
}

pub fn getIndex(allocator: std.mem.Allocator, io: std.Io, client: *antfly_client.AntflyClient, table_name: []const u8, pre_index: ?[]const u8, args: *std.process.Args.Iterator) !void {
    cli.output.context = .{ .scope = .discovery, .execution = .complete };
    var idx_name = pre_index;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "get")) continue;
        if (std.mem.eql(u8, arg, "--index") or std.mem.eql(u8, arg, "-i")) {
            const value = args.next() orelse cli.argumentError("{s} requires a value", .{arg});
            if (idx_name != null) cli.argumentError("--index may only be provided once", .{});
            idx_name = value;
        } else if (std.mem.eql(u8, arg, "--table") or std.mem.eql(u8, arg, "-t")) {
            _ = args.next() orelse cli.argumentError("{s} requires a value", .{arg});
        } else {
            cli.argumentError("unknown index get option: {s}", .{arg});
        }
    }
    const name = idx_name orelse cli.argumentError("--index is required", .{});
    return getIndexByName(allocator, io, client, table_name, name);
}

fn getIndexByName(allocator: std.mem.Allocator, io: std.Io, client: *antfly_client.AntflyClient, table_name: []const u8, index_name: []const u8) !void {
    var resp = try client.getIndex(table_name, index_name);
    defer resp.deinit();
    cli.expectHttpSuccess(resp);
    if (resp.data) |parsed| {
        try cli.writeJson(allocator, io, parsed.value);
    }
}

const IndexSummary = struct {
    index_type: []const u8 = "unknown",
    state: []const u8,
    progress: ?f64 = null,
    source_covered: ?u64 = null,
    source_total: ?u64 = null,
    source_pending: ?u64 = null,
    source_skipped: ?u64 = null,
    source_failed: ?u64 = null,
    source_observation_complete: bool = false,
    indexed: ?u64 = null,
    visible: ?u64 = null,
    publication_target: ?u64 = null,
    publication_visible: ?u64 = null,
    publication_complete: ?bool = null,
    complete: bool = false,
    queryable: bool = false,
    failed: bool = false,
    milestones_known: bool = false,
    pending_reasons: []const antfly_client.types.IndexReadinessReason = &.{},
    queryable_blockers: []const []const u8 = &.{},
    complete_blockers: []const []const u8 = &.{},
    incarnation: ?[]const u8 = null,
    activity_epoch: ?[]const u8 = null,
    activity_phase: ?[]const u8 = null,
    chunks_created: ?u64 = null,
    embeddings_computed: ?u64 = null,
    active_batch_size: ?u64 = null,
    error_text: ?[]const u8 = null,
    repair_state: ?[]const u8 = null,
    repair_action_required: ?bool = null,
    repair_blocks_queryable: ?bool = null,
    repair_blocks_complete: ?bool = null,
    repair_reason: ?[]const u8 = null,
};

fn summarizeIndex(index: antfly_client.types.IndexStatus) IndexSummary {
    return switch (index.status) {
        inline else => |stats| summarizeStats(stats),
    };
}

fn containsBlocker(blockers: []const []const u8, expected: []const u8) bool {
    for (blockers) |blocker| if (std.mem.eql(u8, blocker, expected)) return true;
    return false;
}

fn summarizeStats(stats: anytype) IndexSummary {
    const Stats = @TypeOf(stats);
    const error_text: ?[]const u8 = if (@hasField(Stats, "error")) stats.@"error" else null;
    const rebuilding: ?bool = if (@hasField(Stats, "rebuilding")) stats.rebuilding else null;
    const reported_state: ?[]const u8 = if (@hasField(Stats, "backfill_state")) stats.backfill_state else null;
    const config_mismatch = if (@hasField(Stats, "coverage")) blk: {
        const coverage = stats.coverage orelse break :blk false;
        break :blk coverage.config_mismatch_group_count > 0;
    } else false;
    const coverage_missing = if (@hasField(Stats, "coverage")) stats.coverage == null else false;
    const coverage_incomplete = if (@hasField(Stats, "coverage")) blk: {
        const coverage = stats.coverage orelse break :blk true;
        break :blk !index_readiness.coverageReady(coverage);
    } else false;
    // Prefer explicit lifecycle facts over a stale/coarsely-derived state
    // label. This also keeps mixed-version responses safe when they contain a
    // nominally ready label beside authoritative replay/publication debt.
    const readiness_pending = (rebuilding orelse false) or
        (if (@hasField(Stats, "backfill_active")) stats.backfill_active orelse false else false) or
        (if (@hasField(Stats, "dense_publish_pending")) stats.dense_publish_pending orelse false else false) or
        (if (@hasField(Stats, "replay_catch_up_required")) stats.replay_catch_up_required orelse false else false) or
        (if (@hasField(Stats, "catch_up_active")) stats.catch_up_active orelse false else false);
    const legacy_state = if (error_text != null)
        "failed"
    else if (config_mismatch)
        "config_mismatch"
    else if (readiness_pending and
        (reported_state == null or std.mem.eql(u8, reported_state.?, "ready")))
        "running"
    else if (coverage_incomplete and ((reported_state != null and std.mem.eql(u8, reported_state.?, "ready")) or
        (reported_state == null and rebuilding == false)))
        if (coverage_missing) "coverage_unavailable" else "coverage_incomplete"
    else if (reported_state) |value|
        value
    else if (rebuilding) |value|
        if (value) "running" else "ready"
    else
        "unknown";
    const source_coverage = if (@hasField(Stats, "source_coverage")) stats.source_coverage else null;
    const legacy_coverage = if (@hasField(Stats, "coverage")) stats.coverage else null;
    const source_pending: ?u64 = if (source_coverage) |coverage| coverage.pending else null;
    const source_total: ?u64 = if (source_coverage) |coverage|
        coverage.total
    else if (legacy_coverage) |coverage|
        coverage.source_total
    else
        null;
    const progress: ?f64 = if (source_total) |total|
        if (source_pending) |pending|
            if (total == 0) 1.0 else @as(f64, @floatFromInt(total -| pending)) / @as(f64, @floatFromInt(total))
        else if (@hasField(Stats, "backfill_progress")) stats.backfill_progress else null
    else if (@hasField(Stats, "backfill_progress"))
        stats.backfill_progress
    else
        null;
    const source_covered: ?u64 = if (source_coverage) |coverage|
        coverage.covered
    else if (@hasField(Stats, "coverage")) blk: {
        const coverage = stats.coverage orelse break :blk null;
        break :blk coverage.produced;
    } else null;
    const indexed: ?u64 = if (@hasField(Stats, "total_indexed"))
        stats.total_indexed
    else if (@hasField(Stats, "doc_count"))
        stats.doc_count
    else
        null;
    const visible: ?u64 = if (@hasField(Stats, "searchable_vectors"))
        if (stats.searchable_vectors != null) stats.searchable_vectors else if (@hasField(Stats, "query_visible_doc_count")) stats.query_visible_doc_count else stats.doc_count
    else if (@hasField(Stats, "query_visible_doc_count"))
        stats.query_visible_doc_count
    else if (@hasField(Stats, "doc_count"))
        stats.doc_count
    else
        indexed;
    const readiness_state: ?antfly_client.types.IndexReadinessState = if (@hasField(Stats, "readiness_state")) stats.readiness_state else null;
    const milestones: ?antfly_client.types.IndexMilestones = if (@hasField(Stats, "milestones")) stats.milestones else null;
    const activity = if (@hasField(Stats, "activity")) stats.activity.valueOrNull() else null;
    const publication = if (@hasField(Stats, "publication")) stats.publication else null;
    const repair = if (@hasField(Stats, "repair")) stats.repair else null;
    const state = if (readiness_state) |value| @tagName(value) else legacy_state;
    const complete = if (milestones) |value|
        value.complete.reached
    else
        !readiness_pending and !coverage_incomplete and (std.mem.eql(u8, state, "ready") or
            (reported_state == null and rebuilding == false and error_text == null and !config_mismatch));
    const queryable = if (milestones) |value| value.queryable.reached else complete;
    const failed = readiness_state == .failed or (if (@hasField(Stats, "relational_index")) stats.relational_index.state == .failed else false) or if (milestones) |value|
        containsBlocker(value.queryable.blockers, "failure") or containsBlocker(value.complete.blockers, "failure")
    else
        error_text != null or std.mem.eql(u8, state, "failed") or std.mem.eql(u8, state, "degraded");
    return .{
        .index_type = @tagName(stats.index_type),
        .state = if (milestones != null)
            if (failed)
                "failed"
            else if (complete)
                "ready"
            else if (queryable)
                "queryable_partial"
            else
                "pending"
        else
            state,
        .progress = progress,
        .source_covered = source_covered,
        .source_total = source_total,
        .source_pending = source_pending,
        .source_skipped = if (source_coverage) |coverage| coverage.skipped else null,
        .source_failed = if (source_coverage) |coverage| coverage.failed else null,
        .source_observation_complete = if (source_coverage) |coverage| coverage.observation_complete else false,
        .indexed = indexed,
        .visible = visible,
        .publication_target = if (publication) |value| value.target_vectors else null,
        .publication_visible = if (publication) |value| value.searchable_vectors else null,
        .publication_complete = if (publication) |value| value.complete else null,
        .complete = complete,
        .queryable = queryable,
        .failed = failed,
        .milestones_known = milestones != null,
        .pending_reasons = if (@hasField(Stats, "pending_reasons")) stats.pending_reasons orelse &.{} else &.{},
        .queryable_blockers = if (milestones) |value| value.queryable.blockers else &.{},
        .complete_blockers = if (milestones) |value| value.complete.blockers else &.{},
        .incarnation = if (@hasField(Stats, "incarnation")) stats.incarnation else null,
        .activity_epoch = if (activity) |value| value.epoch else null,
        .activity_phase = if (activity) |value| @tagName(value.phase) else null,
        .chunks_created = if (activity) |value| value.chunks_created else null,
        .embeddings_computed = if (activity) |value| value.embeddings_computed else null,
        .active_batch_size = if (activity) |value| value.active_batch_size else null,
        .error_text = error_text,
        .repair_state = if (repair) |value| value.state else null,
        .repair_action_required = if (repair) |value| value.action_required else null,
        .repair_blocks_queryable = if (repair) |value| if (@hasField(@TypeOf(value), "blocks_queryable")) value.blocks_queryable else null else null,
        .repair_blocks_complete = if (repair) |value| if (@hasField(@TypeOf(value), "blocks_complete")) value.blocks_complete else null else null,
        .repair_reason = if (repair) |value| if (@hasField(@TypeOf(value), "reason")) value.reason else null else null,
    };
}

const WaitProgressReporter = struct {
    last_state: ?[]const u8 = null,
    last_report_ns: ?u64 = null,
    activity_epoch_hash: ?u64 = null,
    embeddings_computed: u64 = 0,
    baseline_embeddings_computed: u64 = 0,
    activity_sample_ns: ?u64 = null,

    fn shouldReport(self: *@This(), state: []const u8, now_ns: u64) bool {
        const stable_state = canonicalWaitState(state);
        const state_changed = self.last_state == null or !std.mem.eql(u8, self.last_state.?, stable_state);
        const interval_elapsed = if (self.last_report_ns) |last| now_ns -| last >= wait_progress_report_interval_ns else true;
        if (!state_changed and !interval_elapsed) return false;
        self.last_state = stable_state;
        self.last_report_ns = now_ns;
        return true;
    }

    fn observeEmbeddingRate(self: *@This(), summary: IndexSummary, now_ns: u64) ?f64 {
        const epoch = summary.activity_epoch orelse return null;
        const computed = summary.embeddings_computed orelse return null;
        const epoch_hash = std.hash.Wyhash.hash(0, epoch);
        defer {
            self.activity_epoch_hash = epoch_hash;
            self.embeddings_computed = computed;
        }
        // Worker counters arrive in batches. Average over this observation
        // epoch rather than reporting zero whenever two adjacent polls happen
        // to see the same checkpoint. A restart or counter reset starts a new
        // baseline so work from different owners is never combined.
        if (self.activity_epoch_hash != epoch_hash or self.activity_sample_ns == null or computed < self.embeddings_computed) {
            self.activity_sample_ns = now_ns;
            self.baseline_embeddings_computed = computed;
            return null;
        }
        const elapsed_ns = now_ns -| self.activity_sample_ns.?;
        if (elapsed_ns == 0) return null;
        return @as(f64, @floatFromInt(computed - self.baseline_embeddings_computed)) *
            @as(f64, std.time.ns_per_s) / @as(f64, @floatFromInt(elapsed_ns));
    }
};

fn writePendingReasons(
    writer: anytype,
    pending_reasons: []const antfly_client.types.IndexReadinessReason,
) !void {
    try writer.writeAll(" pending_reasons=[");
    for (pending_reasons, 0..) |reason, index| {
        if (index > 0) try writer.writeAll(",");
        try writer.writeAll(@tagName(reason));
    }
    try writer.writeAll("]");
}

fn writeSourceCoverage(writer: anytype, summary: IndexSummary) !void {
    if (summary.source_pending != null or summary.source_skipped != null or summary.source_failed != null) {
        // Keep the public label aligned with the structured API field even
        // when the CLI can render the richer per-outcome breakdown.
        try writer.writeAll(" source_coverage=");
        if (summary.source_covered) |covered| try writer.print("{d} covered", .{covered}) else try writer.writeAll("? covered");
        if (summary.source_pending) |pending| try writer.print(", {d} pending", .{pending});
        if (summary.source_skipped) |skipped| try writer.print(", {d} skipped", .{skipped});
        if (summary.source_failed) |failed| try writer.print(", {d} failed", .{failed});
        if (summary.source_total) |total| try writer.print(" / {d}", .{total});
        return;
    }
    try writer.writeAll(" source_coverage=");
    if (summary.source_covered) |covered| {
        if (summary.source_total) |total| {
            try writer.print("{d}/{d}", .{ covered, total });
        } else {
            try writer.print("{d}/?", .{covered});
        }
    } else {
        try writer.writeAll("-");
    }
}

fn writePublication(writer: anytype, summary: IndexSummary) !void {
    if (summary.publication_target == null) return;
    try writer.writeAll(" publication=");
    if (summary.publication_visible) |visible| try writer.print("{d}", .{visible}) else try writer.writeAll("?");
    try writer.writeByte('/');
    if (summary.publication_target) |target| try writer.print("{d}", .{target}) else try writer.writeAll("?");
    try writer.writeAll(" vectors");
}

test "index wait source coverage keeps its stable public label" {
    var buffer: [128]u8 = undefined;
    var writer = std.Io.Writer.fixed(&buffer);
    try writeSourceCoverage(&writer, .{
        .state = "queryable_partial",
        .progress = 1,
        .source_covered = 2,
        .source_total = 2,
        .source_pending = 0,
        .source_skipped = 0,
        .source_failed = 0,
        .indexed = 1,
        .visible = 1,
        .complete = false,
        .queryable = true,
        .failed = false,
    });
    try std.testing.expectEqualStrings(
        " source_coverage=2 covered, 0 pending, 0 skipped, 0 failed / 2",
        writer.buffered(),
    );
}

fn blockersForTarget(summary: IndexSummary, target: WaitTarget) []const []const u8 {
    return switch (target) {
        .complete => summary.complete_blockers,
        .source_covered, .searchable_artifacts => summary.queryable_blockers,
    };
}

fn writeBlockers(writer: anytype, label: []const u8, blockers: []const []const u8) !void {
    try writer.print(" {s}_blockers=[", .{label});
    for (blockers, 0..) |blocker, index| {
        if (index > 0) try writer.writeAll(",");
        try writer.writeAll(blocker);
    }
    try writer.writeAll("]");
}

fn writeIndexFailureDiagnostic(
    writer: anytype,
    index_name: []const u8,
    target: WaitTarget,
    summary: IndexSummary,
) !void {
    try writer.print("{s} index {s} failed while waiting until ", .{ summary.index_type, index_name });
    try writeWaitTarget(writer, target);
    try writer.print(": state={s}", .{summary.state});
    try writeSourceCoverage(writer, summary);
    try writePublication(writer, summary);
    if (summary.incarnation) |incarnation| try writer.print(" incarnation={s}", .{incarnation});
    if (summary.error_text) |error_text| try writer.print(" error={s}", .{error_text});
    if (summary.repair_state) |repair_state| try writer.print(" repair_state={s}", .{repair_state});
    if (summary.repair_action_required) |action_required| {
        try writer.print(" action_required={any}", .{action_required});
    }
    if (summary.repair_blocks_queryable) |blocks| try writer.print(" blocks_queryable={any}", .{blocks});
    if (summary.repair_blocks_complete) |blocks| try writer.print(" blocks_complete={any}", .{blocks});
    if (summary.repair_reason) |reason| try writer.print(" repair_reason={s}", .{reason});
    try writePendingReasons(writer, summary.pending_reasons);
    try writeBlockers(writer, waitTargetBlockerLabel(target), blockersForTarget(summary, target));
    try writer.writeAll("; run index list --output json for full diagnostics");
}

fn fatalIndexFailure(
    allocator: std.mem.Allocator,
    index_name: []const u8,
    target: WaitTarget,
    summary: IndexSummary,
) noreturn {
    var out: std.Io.Writer.Allocating = .init(allocator);
    defer out.deinit();
    writeIndexFailureDiagnostic(&out.writer, index_name, target, summary) catch {
        cli.fatal("index {s} entered terminal state {s}; run index list --output json for diagnostics", .{
            index_name,
            summary.state,
        });
    };
    cli.fatal("{s}", .{out.written()});
}

fn printWaitProgress(index_name: []const u8, target: WaitTarget, summary: IndexSummary, embeddings_per_second: ?f64) void {
    var buffer: [2048]u8 = undefined;
    var writer = std.Io.Writer.fixed(&buffer);
    writer.print("Waiting for {s} index {s} until ", .{ summary.index_type, index_name }) catch return;
    writeWaitTarget(&writer, target) catch return;
    writer.print(": {s}", .{summary.state}) catch return;
    writeSourceCoverage(&writer, summary) catch return;
    writePublication(&writer, summary) catch return;
    if (std.mem.eql(u8, summary.index_type, "embeddings")) {
        if (summary.visible) |visible| writer.print(" searchable_vectors={d}", .{visible}) catch return;
        if (summary.activity_phase) |phase|
            writer.print(" activity={s}", .{phase}) catch return
        else
            writer.writeAll(" activity=unavailable") catch return;
        if (summary.chunks_created) |chunks| writer.print(" chunks_created={d}", .{chunks}) catch return;
        if (summary.embeddings_computed) |computed| writer.print(" embeddings_computed={d}", .{computed}) catch return;
        if (embeddings_per_second) |rate| writer.print(" avg_embeddings={d:.1}/s", .{rate}) catch return;
        if (summary.active_batch_size) |batch| writer.print(" active_batch_size={d}", .{batch}) catch return;
    } else {
        if (summary.indexed) |indexed| writer.print(" indexed={d}", .{indexed}) catch return;
        if (summary.visible) |visible| writer.print(" searchable={d}", .{visible}) catch return;
    }
    writePendingReasons(&writer, summary.pending_reasons) catch return;
    writeBlockers(&writer, waitTargetBlockerLabel(target), blockersForTarget(summary, target)) catch return;
    writer.writeByte('\n') catch return;
    cli.output.notice("{s}", .{writer.buffered()});
}

const WaitThreshold = union(enum) {
    count: u64,
    percent_basis_points: u32,

    fn reached(self: @This(), value: ?u64, total: ?u64) bool {
        const observed = value orelse return false;
        return switch (self) {
            .count => |minimum| observed >= minimum,
            .percent_basis_points => |minimum| blk: {
                const denominator = total orelse break :blk false;
                if (denominator <= 0) break :blk false;
                const lhs = @as(u128, @intCast(observed)) * 10_000;
                const rhs = @as(u128, @intCast(denominator)) * @as(u128, minimum);
                break :blk lhs >= rhs;
            },
        };
    }
};

const WaitTarget = union(enum) {
    complete,
    source_covered: WaitThreshold,
    searchable_artifacts: u64,
};
const WaitDisposition = enum { ready, waiting, failed };

fn waitDisposition(summary: IndexSummary, target: WaitTarget) WaitDisposition {
    const reached = switch (target) {
        .complete => summary.complete,
        .source_covered => |threshold| summary.queryable and
            threshold.reached(summary.source_covered, sourceCoverageDenominator(summary)) and
            // Dense coverage can advance ahead of the query-visible HBC
            // checkpoint. When an exact publication proof is available, do
            // not claim the covered-source outcome until that snapshot has
            // caught up. Sparse/direct projections omit this optional proof.
            (summary.publication_complete orelse true),
        .searchable_artifacts => |minimum| summary.queryable and summary.visible != null and
            summary.visible.? >= 0 and @as(u64, @intCast(summary.visible.?)) >= minimum,
    };
    if (reached) return .ready;
    if (waitFailureBlocksTarget(summary, target)) return .failed;
    return .waiting;
}

// Unexamined sources may still be intentional skips. Never advertise the
// upper bound as an exact denominator or turn an incomplete observation into
// a readiness proof. Failures remain eligible: they are not successful skips.
fn sourceCoverageDenominator(summary: IndexSummary) ?u64 {
    if (!summary.source_observation_complete) return null;
    const total = summary.source_total orelse return null;
    const covered = summary.source_covered orelse return null;
    const skipped = summary.source_skipped orelse return null;
    const failed = summary.source_failed orelse return null;
    const pending = summary.source_pending orelse return null;
    const sum = @as(u128, covered) + skipped + failed + pending;
    if (sum != total) return null;
    return total - skipped;
}

fn waitTargetUnreachable(summary: IndexSummary, target: WaitTarget) bool {
    const denominator = sourceCoverageDenominator(summary) orelse return false;
    const possible = summary.source_covered.? + summary.source_pending.?;
    return switch (target) {
        .source_covered => |threshold| !threshold.reached(possible, denominator),
        .complete, .searchable_artifacts => false,
    };
}

fn waitFailureBlocksTarget(summary: IndexSummary, target: WaitTarget) bool {
    if (!summary.failed) return false;
    if (!summary.milestones_known) return true;
    switch (target) {
        .complete => return true,
        else => {},
    }
    if (containsBlocker(summary.queryable_blockers, "failure")) return true;

    // A typed complete-only failure can describe one terminal source while
    // later sources are still able to satisfy a query-availability threshold.
    // Do not turn that durable diagnostic into a false early failure. Once no
    // potentially useful source remains, the same exact failure is terminal.
    const pending = summary.source_pending orelse return true;
    if (pending <= 0) return true;
    return switch (target) {
        .complete => unreachable,
        .searchable_artifacts => false,
        .source_covered => |threshold| blk: {
            const covered = summary.source_covered orelse break :blk true;
            const possible = covered +| pending;
            const denominator = sourceCoverageDenominator(summary);
            if (denominator == null and threshold == .percent_basis_points) break :blk false;
            break :blk !threshold.reached(possible, denominator);
        },
    };
}

fn waitTargetBlockerLabel(target: WaitTarget) []const u8 {
    return switch (target) {
        .complete => "complete",
        .source_covered, .searchable_artifacts => "queryable",
    };
}

fn writeWaitThreshold(writer: anytype, threshold: WaitThreshold) !void {
    switch (threshold) {
        .count => |count| try writer.print("{d}", .{count}),
        .percent_basis_points => |basis_points| {
            const whole = basis_points / 100;
            const fractional = basis_points % 100;
            if (fractional == 0)
                try writer.print("{d}%", .{whole})
            else if (fractional % 10 == 0)
                try writer.print("{d}.{d}%", .{ whole, fractional / 10 })
            else
                try writer.print("{d}.{d:0>2}%", .{ whole, fractional });
        },
    }
}

fn writeWaitTarget(writer: anytype, target: WaitTarget) !void {
    switch (target) {
        .complete => try writer.writeAll("complete"),
        .source_covered => |threshold| {
            try writer.writeAll("source-covered=");
            try writeWaitThreshold(writer, threshold);
        },
        .searchable_artifacts => |minimum| try writer.print("searchable-artifacts={d}", .{minimum}),
    }
}

fn writeIndexSummary(allocator: std.mem.Allocator, io: std.Io, index: antfly_client.types.IndexStatus) !void {
    if (cli.useJson()) return cli.writeJson(allocator, io, index);
    const summary = summarizeIndex(index);
    const index_name = index_readiness.createdIndexName(index.config);
    const index_type = index_readiness.createdIndexType(index.config);
    var out: std.Io.Writer.Allocating = .init(allocator);
    defer out.deinit();
    const writer = &out.writer;
    try writer.print("{s}\t{s}\t{s}\t", .{ index_name, @tagName(index_type), summary.state });
    if (summary.progress) |progress| {
        try writer.print("{d:.1}%", .{@max(0.0, @min(1.0, progress)) * 100.0});
    } else {
        try writer.writeAll("-");
    }
    try writer.writeAll("\t");
    if (summary.source_covered) |covered| {
        if (summary.source_total) |total| {
            try writer.print("{d}/{d}", .{ covered, total });
        } else {
            try writer.print("{d}/?", .{covered});
        }
    } else {
        try writer.writeAll("-");
    }
    try writer.writeAll("\t");
    if (summary.indexed) |indexed| try writer.print("{d}", .{indexed}) else try writer.writeAll("-");
    try writer.writeAll("\t");
    if (summary.visible) |visible| try writer.print("{d}", .{visible}) else try writer.writeAll("-");
    try writer.writeAll("\n");
    cli.writeStdout(io, out.written());
}

fn writeWaitSuccess(
    allocator: std.mem.Allocator,
    io: std.Io,
    index: antfly_client.types.IndexStatus,
    target: WaitTarget,
    embeddings_per_second: ?f64,
) !void {
    if (cli.useJson()) {
        cli.output.context = .{ .scope = .discovery, .execution = .complete };
        return cli.writeJson(allocator, io, .{ .target = target, .index = index, .embeddings_per_second = embeddings_per_second });
    }
    const summary = summarizeIndex(index);
    var out: std.Io.Writer.Allocating = .init(allocator);
    defer out.deinit();
    const writer = &out.writer;
    try writer.print("Index {s} ({s}) reached ", .{
        index_readiness.createdIndexName(index.config),
        summary.index_type,
    });
    try writeWaitTarget(writer, target);
    try writer.print(": state={s}", .{summary.state});
    try writeSourceCoverage(writer, summary);
    try writePublication(writer, summary);
    if (std.mem.eql(u8, summary.index_type, "embeddings")) {
        if (summary.visible) |visible| try writer.print(" searchable_vectors={d}", .{visible});
        if (summary.activity_phase) |phase|
            try writer.print(" activity={s}", .{phase})
        else
            try writer.writeAll(" activity=unavailable");
        if (summary.chunks_created) |chunks| try writer.print(" chunks_created={d}", .{chunks});
        if (summary.embeddings_computed) |computed| try writer.print(" embeddings_computed={d}", .{computed});
        if (embeddings_per_second) |rate| try writer.print(" avg_embeddings={d:.1}/s", .{rate});
    } else {
        if (summary.indexed) |indexed| try writer.print(" indexed={d}", .{indexed});
        if (summary.visible) |visible| try writer.print(" searchable={d}", .{visible});
    }
    try writePendingReasons(writer, summary.pending_reasons);
    // Threshold waits always prove query admission as part of their success.
    // Show the remaining completion debt so the user can decide whether to
    // keep indexing in the background or wait for a fixed corpus.
    switch (target) {
        .complete => try writeBlockers(writer, "complete", summary.complete_blockers),
        .source_covered, .searchable_artifacts => try writeBlockers(writer, "complete", summary.complete_blockers),
    }
    if (summary.repair_action_required orelse false) {
        try writer.writeAll(" warning=repair_action_required");
        if (summary.repair_state) |state| try writer.print(" repair_state={s}", .{state});
        if (summary.repair_blocks_queryable) |blocks| try writer.print(" blocks_queryable={any}", .{blocks});
        if (summary.repair_blocks_complete) |blocks| try writer.print(" blocks_complete={any}", .{blocks});
        if (summary.repair_reason) |reason| try writer.print(" repair_reason={s}", .{reason});
    }
    try writer.writeAll("\n");
    cli.writeStdout(io, out.written());
}

fn parsePercentBasisPoints(raw: []const u8) !u32 {
    if (raw.len == 0 or raw[raw.len - 1] != '%') return error.InvalidWaitTarget;
    const number = raw[0 .. raw.len - 1];
    if (number.len == 0) return error.InvalidWaitTarget;
    const dot = std.mem.indexOfScalar(u8, number, '.');
    const whole_raw = if (dot) |index| number[0..index] else number;
    const fractional_raw = if (dot) |index| number[index + 1 ..] else "";
    if (whole_raw.len == 0 or fractional_raw.len > 2) return error.InvalidWaitTarget;
    const whole = std.fmt.parseInt(u32, whole_raw, 10) catch return error.InvalidWaitTarget;
    var fractional: u32 = 0;
    if (fractional_raw.len > 0) {
        fractional = std.fmt.parseInt(u32, fractional_raw, 10) catch return error.InvalidWaitTarget;
        if (fractional_raw.len == 1) fractional *= 10;
    }
    const basis_points = std.math.mul(u32, whole, 100) catch return error.InvalidWaitTarget;
    const total = std.math.add(u32, basis_points, fractional) catch return error.InvalidWaitTarget;
    if (total == 0 or total > 10_000) return error.InvalidWaitTarget;
    return total;
}

fn parseWaitThreshold(raw: []const u8) !WaitThreshold {
    if (std.mem.endsWith(u8, raw, "%")) return .{ .percent_basis_points = try parsePercentBasisPoints(raw) };
    const count = std.fmt.parseInt(u64, raw, 10) catch return error.InvalidWaitTarget;
    if (count == 0) return error.InvalidWaitTarget;
    return .{ .count = count };
}

fn parseWaitTarget(raw: []const u8) !WaitTarget {
    if (std.mem.eql(u8, raw, "complete")) return .complete;
    const source_prefix = "source-covered=";
    if (std.mem.startsWith(u8, raw, source_prefix)) {
        return .{ .source_covered = try parseWaitThreshold(raw[source_prefix.len..]) };
    }
    const artifacts_prefix = "searchable-artifacts=";
    if (std.mem.startsWith(u8, raw, artifacts_prefix)) {
        const count = std.fmt.parseInt(u64, raw[artifacts_prefix.len..], 10) catch return error.InvalidWaitTarget;
        if (count == 0) return error.InvalidWaitTarget;
        return .{ .searchable_artifacts = count };
    }
    return error.InvalidWaitTarget;
}

fn waitTargetSupportsIndex(target: WaitTarget, summary: IndexSummary) bool {
    return switch (target) {
        .complete => true,
        .source_covered => std.mem.eql(u8, summary.index_type, "embeddings"),
        .searchable_artifacts => summary.visible != null,
    };
}

fn waitTargetRequiresIncarnation(target: WaitTarget) bool {
    return switch (target) {
        .complete => false,
        .source_covered, .searchable_artifacts => true,
    };
}

test "source coverage excludes skips but retains pending and failed sources" {
    var summary = IndexSummary{
        .index_type = "embeddings",
        .state = "queryable_partial",
        .queryable = true,
        .source_total = 10000,
        .source_covered = 285,
        .source_skipped = 1240,
        .source_failed = 0,
        .source_pending = 8475,
        .source_observation_complete = true,
        .publication_complete = true,
    };
    const target = try parseWaitTarget("source-covered=10%");
    try std.testing.expectEqual(@as(?u64, 8760), sourceCoverageDenominator(summary));
    // The actual eligible count might be 2,446, but the pending corpus has
    // not established that fact yet. Do not turn it into a false exact ratio.
    try std.testing.expectEqual(WaitDisposition.waiting, waitDisposition(summary, target));
    summary.source_skipped = 7554;
    summary.source_pending = 2161;
    try std.testing.expectEqual(@as(?u64, 2446), sourceCoverageDenominator(summary));
    try std.testing.expectEqual(WaitDisposition.ready, waitDisposition(summary, target));
    try std.testing.expectEqual(WaitDisposition.waiting, waitDisposition(summary, try parseWaitTarget("source-covered=286")));
    summary.queryable = false;
    try std.testing.expectEqual(WaitDisposition.waiting, waitDisposition(summary, target));
    summary.queryable = true;
    summary.publication_complete = false;
    try std.testing.expectEqual(WaitDisposition.waiting, waitDisposition(summary, target));
    try std.testing.expect(waitTargetUnreachable(summary, try parseWaitTarget("source-covered=2447")));
    try std.testing.expect(!waitTargetUnreachable(summary, try parseWaitTarget("source-covered=10%")));
    summary.source_observation_complete = false;
    try std.testing.expectEqual(@as(?u64, null), sourceCoverageDenominator(summary));
    try std.testing.expect(!waitTargetUnreachable(summary, try parseWaitTarget("source-covered=2447")));
    try std.testing.expectEqual(WaitDisposition.waiting, waitDisposition(summary, target));
    summary.source_observation_complete = true;
    summary.source_pending = null;
    try std.testing.expectEqual(@as(?u64, null), sourceCoverageDenominator(summary));
    summary.source_pending = 0;
    summary.source_covered = 0;
    summary.source_skipped = 10000;
    summary.publication_complete = true;
    try std.testing.expect(waitTargetUnreachable(summary, target));
    try std.testing.expectEqual(WaitDisposition.waiting, waitDisposition(summary, target));
    summary.source_skipped = 9990;
    summary.source_failed = 10;
    try std.testing.expectEqual(@as(?u64, 10), sourceCoverageDenominator(summary));
    try std.testing.expect(waitTargetUnreachable(summary, target));
    summary.source_covered = 1;
    summary.source_failed = 9;
    try std.testing.expectEqual(WaitDisposition.ready, waitDisposition(summary, target));
    try std.testing.expectEqual(WaitDisposition.waiting, waitDisposition(summary, try parseWaitTarget("source-covered=100%")));
    summary.source_failed = 0;
    try std.testing.expectEqual(@as(?u64, null), sourceCoverageDenominator(summary));
    summary.source_skipped = 9999;
    try std.testing.expectEqual(WaitDisposition.ready, waitDisposition(summary, try parseWaitTarget("source-covered=100%")));
}

test "index wait parses generic artifact and embedding coverage outcomes" {
    try std.testing.expectEqualDeep(
        WaitTarget{ .searchable_artifacts = 3 },
        try parseWaitTarget("searchable-artifacts=3"),
    );
    try std.testing.expectEqualDeep(
        WaitTarget{ .source_covered = .{ .count = 25 } },
        try parseWaitTarget("source-covered=25"),
    );
    try std.testing.expectEqualDeep(
        WaitTarget{ .source_covered = .{ .percent_basis_points = 125 } },
        try parseWaitTarget("source-covered=1.25%"),
    );
    try std.testing.expectError(error.InvalidWaitTarget, parseWaitTarget("searchable-artifacts=0"));
    try std.testing.expectError(error.InvalidWaitTarget, parseWaitTarget("source-covered=101%"));
    try std.testing.expectError(error.InvalidWaitTarget, parseWaitTarget("eligible-source-covered=10%"));

    const text = IndexSummary{
        .index_type = "full_text",
        .state = "queryable_partial",
        .queryable = true,
        .visible = 3,
        .incarnation = "g-text",
    };
    try std.testing.expect(waitTargetSupportsIndex(.{ .searchable_artifacts = 1 }, text));
    try std.testing.expectEqual(
        WaitDisposition.ready,
        waitDisposition(text, .{ .searchable_artifacts = 3 }),
    );
    try std.testing.expectEqual(
        WaitDisposition.waiting,
        waitDisposition(text, .{ .searchable_artifacts = 4 }),
    );
    try std.testing.expect(!waitTargetSupportsIndex(.{ .source_covered = .{ .count = 1 } }, text));

    const embeddings = IndexSummary{
        .index_type = "embeddings",
        .state = "queryable_partial",
        .queryable = true,
        .source_total = 10_000,
        .source_covered = 100,
        .source_skipped = 0,
        .source_pending = 9_900,
        .source_failed = 0,
        .source_observation_complete = true,
        .publication_complete = true,
        .incarnation = "g-embeddings",
    };
    try std.testing.expectEqual(
        WaitDisposition.ready,
        waitDisposition(embeddings, .{ .source_covered = .{ .percent_basis_points = 100 } }),
    );
    try std.testing.expectEqual(
        WaitDisposition.waiting,
        waitDisposition(embeddings, .{ .source_covered = .{ .percent_basis_points = 101 } }),
    );
    var unpublished_coverage = embeddings;
    unpublished_coverage.publication_complete = false;
    try std.testing.expectEqual(
        WaitDisposition.waiting,
        waitDisposition(unpublished_coverage, .{ .source_covered = .{ .percent_basis_points = 100 } }),
    );
}

fn waitForIndex(
    allocator: std.mem.Allocator,
    io: std.Io,
    client: *antfly_client.AntflyClient,
    table_name: []const u8,
    pre_index: ?[]const u8,
    args: *std.process.Args.Iterator,
) !void {
    var index_name = pre_index;
    var timeout_ms = default_wait_timeout_ms;
    var poll_ms = default_wait_poll_ms;
    var timeout_set = false;
    var poll_set = false;
    var target: ?WaitTarget = null;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "wait")) continue;
        if (std.mem.eql(u8, arg, "--table") or std.mem.eql(u8, arg, "-t")) {
            _ = args.next() orelse cli.argumentError("{s} requires a value", .{arg});
        } else if (std.mem.eql(u8, arg, "--index") or std.mem.eql(u8, arg, "-i")) {
            const value = args.next() orelse cli.argumentError("{s} requires a value", .{arg});
            if (index_name != null) cli.argumentError("--index may only be provided once", .{});
            index_name = value;
        } else if (std.mem.eql(u8, arg, "--timeout")) {
            if (timeout_set) cli.argumentError("--timeout may only be provided once", .{});
            const raw = args.next() orelse cli.argumentError("--timeout requires a duration", .{});
            timeout_ms = parseDurationMs(raw) catch cli.argumentError("invalid --timeout duration: {s}", .{raw});
            timeout_set = true;
        } else if (std.mem.eql(u8, arg, "--poll-interval")) {
            if (poll_set) cli.argumentError("--poll-interval may only be provided once", .{});
            const raw = args.next() orelse cli.argumentError("--poll-interval requires a duration", .{});
            poll_ms = parseDurationMs(raw) catch cli.argumentError("invalid --poll-interval duration: {s}", .{raw});
            poll_set = true;
        } else if (std.mem.eql(u8, arg, "--until")) {
            if (target != null) cli.argumentError("--until may only be provided once", .{});
            const value = args.next() orelse cli.argumentError("--until requires complete, source-covered=<count|percent>, or searchable-artifacts=<count>", .{});
            target = parseWaitTarget(value) catch
                cli.argumentError("invalid --until condition: {s}; expected complete, source-covered=<count|percent>, or searchable-artifacts=<count>", .{value});
        } else {
            cli.argumentError("unknown index wait option: {s}", .{arg});
        }
    }

    const name = index_name orelse cli.argumentError("--index is required", .{});
    const wait_target = target orelse cli.argumentError("--until is required; expected complete, source-covered=<count|percent>, or searchable-artifacts=<count>", .{});
    const outcome = try waitForIndexWithFetcher(
        allocator,
        io,
        .fromClient(client),
        .system(),
        table_name,
        name,
        timeout_ms,
        poll_ms,
        wait_target,
    );
    switch (outcome) {
        .ready => {},
        .timed_out => |last_state| fatalWaitTimeout(timeout_ms, name, wait_target, last_state),
    }
}

const IndexStatusResponse = antfly_client.openapi.ApiResponse(antfly_client.types.IndexStatus);

const IndexStatusFetcher = struct {
    ptr: *anyopaque,
    fetch_fn: *const fn (ptr: *anyopaque, table_name: []const u8, index_name: []const u8, timeout_ms: u64) anyerror!IndexStatusResponse,

    fn fromClient(client: *antfly_client.AntflyClient) IndexStatusFetcher {
        return .{ .ptr = client, .fetch_fn = fetchFromClient };
    }

    fn fetch(self: IndexStatusFetcher, table_name: []const u8, index_name: []const u8, timeout_ms: u64) !IndexStatusResponse {
        return self.fetch_fn(self.ptr, table_name, index_name, timeout_ms);
    }

    fn fetchFromClient(ptr: *anyopaque, table_name: []const u8, index_name: []const u8, timeout_ms: u64) anyerror!IndexStatusResponse {
        const client: *antfly_client.AntflyClient = @ptrCast(@alignCast(ptr));
        return client.getIndexResponseWithTimeout(table_name, index_name, timeout_ms);
    }
};

const WaitClock = struct {
    ptr: ?*anyopaque = null,
    now_fn: *const fn (ptr: ?*anyopaque) u64 = systemNow,

    fn system() WaitClock {
        return .{};
    }

    fn now(self: WaitClock) u64 {
        return self.now_fn(self.ptr);
    }

    fn systemNow(_: ?*anyopaque) u64 {
        return platform_time.monotonicNs();
    }
};

const WaitOutcome = union(enum) {
    ready: void,
    timed_out: []const u8,
};

fn timedOut(last_state: ?[]const u8) WaitOutcome {
    return .{ .timed_out = last_state orelse "unknown" };
}

fn waitForIndexWithFetcher(
    allocator: std.mem.Allocator,
    io: std.Io,
    fetcher: IndexStatusFetcher,
    clock: WaitClock,
    table_name: []const u8,
    name: []const u8,
    timeout_ms: u64,
    poll_ms: u64,
    target: WaitTarget,
) !WaitOutcome {
    const started_ns = clock.now();
    const timeout_ns = std.math.mul(u64, timeout_ms, std.time.ns_per_ms) catch std.math.maxInt(u64);
    var progress_reporter = WaitProgressReporter{};
    var consecutive_failures: u32 = 0;
    var consecutive_ready: u8 = 0;
    var ready_incarnation_hash: ?u64 = null;
    var unreachable_confirmations: u8 = 0;
    var unreachable_incarnation_hash: ?u64 = null;
    while (true) {
        const request_timeout_ms = requestWaitTimeoutMs(started_ns, timeout_ns, clock.now()) orelse
            return timedOut(progress_reporter.last_state);
        var resp = fetcher.fetch(table_name, name, request_timeout_ms) catch |err| {
            const now_ns = clock.now();
            if (remainingWaitNs(started_ns, timeout_ns, now_ns) == null) {
                return timedOut(progress_reporter.last_state);
            }
            if (!retryableWaitTransportError(err)) return err;
            consecutive_ready = 0;
            ready_incarnation_hash = null;
            unreachable_confirmations = 0;
            unreachable_incarnation_hash = null;
            consecutive_failures +|= 1;
            if (progress_reporter.shouldReport("unavailable", now_ns)) {
                cli.output.notice("Waiting for index {s}: unavailable ({s}); retrying\n", .{ name, @errorName(err) });
            }
            sleepForNextWaitAttempt(io, clock, started_ns, timeout_ns, retryDelayMs(poll_ms, consecutive_failures, now_ns), name);
            continue;
        };
        const response_ns = clock.now();
        if (remainingWaitNs(started_ns, timeout_ns, response_ns) == null) {
            resp.deinit();
            return timedOut(progress_reporter.last_state);
        }
        if (resp.status_code >= 300) {
            if (!retryableWaitHttpStatus(resp.status_code)) {
                cli.expectHttpSuccess(resp);
                cli.fatal("index {s} returned HTTP {d}", .{ name, resp.status_code });
            }
            consecutive_ready = 0;
            ready_incarnation_hash = null;
            unreachable_confirmations = 0;
            unreachable_incarnation_hash = null;
            consecutive_failures +|= 1;
            if (progress_reporter.shouldReport("unavailable", response_ns)) {
                cli.output.notice("Waiting for index {s}: unavailable (HTTP {d}); retrying\n", .{ name, resp.status_code });
            }
            resp.deinit();
            sleepForNextWaitAttempt(io, clock, started_ns, timeout_ns, retryDelayMs(poll_ms, consecutive_failures, response_ns), name);
            continue;
        }

        consecutive_failures = 0;
        if (resp.data) |parsed| {
            const summary = summarizeIndex(parsed.value);
            if (!waitTargetSupportsIndex(target, summary)) {
                var target_buffer: [128]u8 = undefined;
                var target_writer = std.Io.Writer.fixed(&target_buffer);
                writeWaitTarget(&target_writer, target) catch cli.argumentError("invalid wait condition for {s} index", .{summary.index_type});
                cli.argumentError("wait condition {s} is not supported for {s} indexes", .{ target_writer.buffered(), summary.index_type });
            }
            const embeddings_per_second = progress_reporter.observeEmbeddingRate(summary, response_ns);
            if (summary.incarnation != null and waitTargetUnreachable(summary, target)) {
                const identity = std.hash.Wyhash.hash(0, summary.incarnation.?);
                unreachable_confirmations = if (unreachable_incarnation_hash == identity) unreachable_confirmations +| 1 else 1;
                unreachable_incarnation_hash = identity;
                if (unreachable_confirmations >= ready_confirmation_observations) {
                    cli.fatal("index {s}: requested source coverage is unreachable for the current corpus (covered={d}, pending={d}, skipped={d}, failed={d}, total={d}). Use a lower threshold or searchable-artifacts.", .{
                        name, summary.source_covered.?, summary.source_pending.?, summary.source_skipped.?, summary.source_failed.?, summary.source_total.?,
                    });
                }
            } else {
                unreachable_confirmations = 0;
                unreachable_incarnation_hash = null;
            }
            switch (waitDisposition(summary, target)) {
                .ready => {
                    if (waitTargetRequiresIncarnation(target) and summary.incarnation == null) {
                        consecutive_ready = 0;
                        ready_incarnation_hash = null;
                        if (progress_reporter.shouldReport(summary.state, response_ns)) {
                            printWaitProgress(name, target, summary, embeddings_per_second);
                        }
                        resp.deinit();
                        sleepForNextWaitAttempt(io, clock, started_ns, timeout_ns, poll_ms, name);
                        continue;
                    }
                    const incarnation_hash = if (summary.incarnation) |incarnation|
                        std.hash.Wyhash.hash(0, incarnation)
                    else
                        0;
                    if (ready_incarnation_hash == incarnation_hash) {
                        consecutive_ready +|= 1;
                    } else {
                        ready_incarnation_hash = incarnation_hash;
                        consecutive_ready = 1;
                    }
                    if (consecutive_ready >= ready_confirmation_observations) {
                        try writeWaitSuccess(allocator, io, parsed.value, target, embeddings_per_second);
                        resp.deinit();
                        return .{ .ready = {} };
                    }
                },
                .failed => fatalIndexFailure(allocator, name, target, summary),
                .waiting => {
                    consecutive_ready = 0;
                    ready_incarnation_hash = null;
                },
            }
            if (progress_reporter.shouldReport(summary.state, response_ns)) {
                printWaitProgress(name, target, summary, embeddings_per_second);
            }
        } else {
            cli.fatal("index {s} returned an unreadable HTTP {d} response", .{ name, resp.status_code });
        }
        resp.deinit();
        const delay_ms = if (consecutive_ready > 0) ready_confirmation_delay_ms else poll_ms;
        sleepForNextWaitAttempt(io, clock, started_ns, timeout_ns, delay_ms, name);
    }
}

fn retryableWaitHttpStatus(status: u16) bool {
    return status == 404 or status == 408 or status == 425 or status == 429 or
        status == 500 or status == 502 or status == 503 or status == 504;
}

fn retryableWaitTransportError(err: anyerror) bool {
    const name = @errorName(err);
    // Fail closed: only errors known to represent transient transport or pool
    // availability are retried. New parser, TLS, configuration, and resource
    // errors must surface immediately instead of silently consuming the full
    // user-visible wait budget.
    const transient = [_][]const u8{
        "Timeout",
        "ConnectionFailed",
        "ConnectionReset",
        "ConnectionResetByPeer",
        "ConnectionTimeout",
        "ConnectionTimedOut",
        "ConnectionRefused",
        "ConnectionAborted",
        "ConnectionClosed",
        "BrokenPipe",
        "HostUnreachable",
        "NetworkUnreachable",
        "NetworkDown",
        "NetworkSubsystemFailed",
        "DnsResolutionFailed",
        "TemporaryNameServerFailure",
        "PoolExhausted",
        "PoolExhaustedForHost",
        "EndOfStream",
        "UnexpectedEndOfStream",
        "ReadFailed",
        "WriteFailed",
        "StreamError",
        "FlowControlError",
        "FrameError",
        "Http2Error",
        "Http3Error",
        "QuicError",
    };
    for (transient) |value| if (std.mem.eql(u8, name, value)) return true;
    return false;
}

fn retryDelayMs(base_ms: u64, consecutive_failures: u32, entropy: u64) u64 {
    const exponent: u6 = @intCast(@min(consecutive_failures -| 1, 3));
    const scaled = base_ms *| (@as(u64, 1) << exponent);
    const bounded = @min(scaled, @max(base_ms, max_wait_retry_delay_ms));
    const jitter_span = bounded / 5;
    if (jitter_span == 0) return bounded;
    return bounded - jitter_span / 2 + entropy % (jitter_span + 1);
}

fn remainingWaitNs(started_ns: u64, timeout_ns: u64, now_ns: u64) ?u64 {
    const elapsed_ns = now_ns -| started_ns;
    if (elapsed_ns >= timeout_ns) return null;
    return timeout_ns - elapsed_ns;
}

fn requestWaitTimeoutMs(started_ns: u64, timeout_ns: u64, now_ns: u64) ?u64 {
    const remaining_ns = remainingWaitNs(started_ns, timeout_ns, now_ns) orelse return null;
    return @min(@max(remaining_ns / std.time.ns_per_ms, 1), max_wait_request_timeout_ms);
}

fn sleepForNextWaitAttempt(
    io: std.Io,
    clock: WaitClock,
    started_ns: u64,
    timeout_ns: u64,
    requested_delay_ms: u64,
    index_name: []const u8,
) void {
    const remaining_ns = remainingWaitNs(started_ns, timeout_ns, clock.now()) orelse return;
    const delay_ns = @min(requested_delay_ms *| std.time.ns_per_ms, remaining_ns);
    io.sleep(std.Io.Duration.fromNanoseconds(@intCast(delay_ns)), .awake) catch {
        cli.fatal("interrupted while waiting for index {s}", .{index_name});
    };
}

fn fatalWaitTimeout(timeout_ms: u64, index_name: []const u8, target: WaitTarget, last_state: []const u8) noreturn {
    var target_buffer: [128]u8 = undefined;
    var target_writer = std.Io.Writer.fixed(&target_buffer);
    writeWaitTarget(&target_writer, target) catch cli.fatal("timed out after {d}ms waiting for index {s}", .{ timeout_ms, index_name });
    cli.fatal("timed out after {d}ms waiting for index {s} until {s} (last state: {s}); run index list --output json for diagnostics", .{
        timeout_ms,
        index_name,
        target_writer.buffered(),
        last_state,
    });
}

fn canonicalWaitState(state: []const u8) []const u8 {
    const known = [_][]const u8{
        "pending",
        "queryable_partial",
        "ready",
        "running",
        "retrying",
        "degraded",
        "failed",
        "config_mismatch",
        "coverage_incomplete",
        "coverage_unavailable",
        "unavailable",
        "unknown",
    };
    for (known) |value| if (std.mem.eql(u8, state, value)) return value;
    return "other";
}

test "index wait preserves public readiness states in diagnostics" {
    try std.testing.expectEqualStrings("pending", canonicalWaitState("pending"));
    try std.testing.expectEqualStrings("queryable_partial", canonicalWaitState("queryable_partial"));
    try std.testing.expectEqualStrings("other", canonicalWaitState("future_state"));
}

fn parseDurationMs(raw: []const u8) !u64 {
    if (raw.len == 0) return error.InvalidDuration;
    const suffix_len: usize = if (std.mem.endsWith(u8, raw, "ms")) 2 else 1;
    if (raw.len <= suffix_len) return error.InvalidDuration;
    const suffix = raw[raw.len - suffix_len ..];
    const multiplier: u64 = if (std.mem.eql(u8, suffix, "ms"))
        1
    else if (std.mem.eql(u8, suffix, "s"))
        1000
    else if (std.mem.eql(u8, suffix, "m"))
        60 * 1000
    else if (std.mem.eql(u8, suffix, "h"))
        60 * 60 * 1000
    else
        return error.InvalidDuration;
    const amount = try std.fmt.parseUnsigned(u64, raw[0 .. raw.len - suffix_len], 10);
    if (amount == 0) return error.InvalidDuration;
    return try std.math.mul(u64, amount, multiplier);
}

test "index wait parses bounded human durations" {
    try std.testing.expectEqual(@as(u64, 250), try parseDurationMs("250ms"));
    try std.testing.expectEqual(@as(u64, 30_000), try parseDurationMs("30s"));
    try std.testing.expectEqual(@as(u64, 600_000), try parseDurationMs("10m"));
    try std.testing.expectError(error.InvalidDuration, parseDurationMs("0s"));
    try std.testing.expectError(error.InvalidDuration, parseDurationMs("10"));
}

test "index create config preserves dimension and escaping" {
    var parsed = try buildIndexCreateConfig(std.testing.allocator, .{
        .index_type = "embeddings",
        .field = "body\"quoted",
        .template = "{{title}}\n{{body}}",
        .dimension = 512,
        .embedder_json = "{\"provider\":\"openai\",\"model\":\"embed\"}",
        .coverage_policy = "partial",
        .publication_policy = "atomic",
        .distance_metric = "cosine",
    });
    defer parsed.deinit();

    const config = switch (parsed.value) {
        .create_embeddings_index_request => |value| value,
        else => return error.TestUnexpectedResult,
    };
    try std.testing.expectEqual(@as(?i64, 512), config.dimension);
    try std.testing.expectEqualStrings("body\"quoted", config.field.?);
    try std.testing.expectEqualStrings("{{title}}\n{{body}}", config.template.?);
    try std.testing.expectEqual(antfly_client.types.DerivedCoveragePolicy.partial, config.coverage_policy.?);
    try std.testing.expectEqual(antfly_client.types.IndexPublicationPolicy.atomic, config.publication_policy.?);
    try std.testing.expectEqual(antfly_client.types.DistanceMetric.cosine, config.distance_metric.?);
}

test "index create config preserves external vector ownership" {
    var parsed = try buildIndexCreateConfig(std.testing.allocator, .{
        .index_type = "embeddings",
        .dimension = 768,
        .distance_metric = "cosine",
        .external = true,
    });
    defer parsed.deinit();

    const config = switch (parsed.value) {
        .create_embeddings_index_request => |value| value,
        else => return error.TestUnexpectedResult,
    };
    try std.testing.expectEqual(true, config.external.?);
    try std.testing.expect(config.embedder == null);
}

test "index create config rejects malformed nested JSON and unknown types" {
    try std.testing.expectError(error.CoveragePolicyRequiresEmbeddingsIndex, buildIndexCreateConfig(std.testing.allocator, .{
        .index_type = "full_text",
        .coverage_policy = "partial",
    }));

    try std.testing.expectError(error.InvalidEmbedderJson, buildIndexCreateConfig(std.testing.allocator, .{
        .index_type = "embeddings",
        .embedder_json = "{",
    }));
    try std.testing.expectError(error.InvalidChunkerJson, buildIndexCreateConfig(std.testing.allocator, .{
        .index_type = "embeddings",
        .chunker_json = "null",
    }));
    try std.testing.expectError(error.InvalidIndexType, buildIndexCreateConfig(std.testing.allocator, .{
        .index_type = "typo",
    }));
    try std.testing.expectError(error.VectorOptionRequiresEmbeddingsIndex, buildIndexCreateConfig(std.testing.allocator, .{
        .index_type = "graph",
        .distance_metric = "cosine",
    }));
    try std.testing.expectError(error.ExternalIndexRequiresDimension, buildIndexCreateConfig(std.testing.allocator, .{
        .index_type = "embeddings",
        .external = true,
    }));
    try std.testing.expectError(error.ExternalIndexHasManagedOptions, buildIndexCreateConfig(std.testing.allocator, .{
        .index_type = "embeddings",
        .dimension = 3,
        .external = true,
        .embedder_json = "{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"}",
    }));
}

test "index wait requires complete compatible coverage" {
    var coverage = antfly_client.types.DerivedCoverageStatus{
        .policy = .strict,
        .observation_complete = true,
        .observation_incomplete_reasons = &.{},
        .config_fingerprint = "0123456789abcdef",
        .summary_ready = true,
        .config_mismatch_group_count = 0,
        .source_total = 10,
        .produced = 10,
        .skipped = 0,
        .terminal_failed = 0,
        .covered = 10,
        .settled = 10,
        .uncovered = 0,
        .pending = 0,
        .complete = true,
        .healthy = true,
        .degraded = false,
    };
    var summary = summarizeStats(antfly_client.types.EmbeddingsIndexStats{
        .index_type = .embeddings,
        .rebuilding = false,
        .backfill_state = "ready",
    });
    try std.testing.expectEqualStrings("coverage_unavailable", summary.state);
    try std.testing.expect(!summary.complete);
    try std.testing.expect(!summary.failed);

    summary = summarizeStats(antfly_client.types.EmbeddingsIndexStats{
        .index_type = .embeddings,
        .rebuilding = false,
    });
    try std.testing.expectEqualStrings("coverage_unavailable", summary.state);
    try std.testing.expect(!summary.complete);

    summary = summarizeStats(antfly_client.types.EmbeddingsIndexStats{
        .index_type = .embeddings,
        .rebuilding = false,
        .backfill_state = "ready",
        .coverage = coverage,
    });
    try std.testing.expect(summary.complete);
    try std.testing.expect(!summary.failed);

    coverage.observation_complete = false;
    coverage.complete = false;
    summary = summarizeStats(antfly_client.types.EmbeddingsIndexStats{
        .index_type = .embeddings,
        .rebuilding = false,
        .backfill_state = "ready",
        .coverage = coverage,
    });
    try std.testing.expectEqualStrings("coverage_incomplete", summary.state);
    try std.testing.expect(!summary.complete);
    try std.testing.expect(!summary.failed);

    coverage.config_mismatch_group_count = 1;
    summary = summarizeStats(antfly_client.types.EmbeddingsIndexStats{
        .index_type = .embeddings,
        .rebuilding = true,
        .backfill_state = "running",
        .coverage = coverage,
    });
    try std.testing.expectEqualStrings("config_mismatch", summary.state);
    try std.testing.expect(!summary.failed);

    coverage.policy = .external;
    coverage.observation_complete = true;
    coverage.config_mismatch_group_count = 0;
    coverage.complete = false;
    coverage.healthy = false;
    summary = summarizeStats(antfly_client.types.EmbeddingsIndexStats{
        .index_type = .embeddings,
        .rebuilding = false,
        .backfill_state = "ready",
        .coverage = coverage,
    });
    try std.testing.expectEqualStrings("ready", summary.state);
    try std.testing.expect(summary.complete);

    summary = summarizeStats(antfly_client.types.EmbeddingsIndexStats{
        .index_type = .embeddings,
        .rebuilding = false,
        .backfill_state = "ready",
        .backfill_active = false,
        .dense_publish_pending = true,
        .replay_catch_up_required = true,
        .coverage = coverage,
    });
    try std.testing.expectEqualStrings("running", summary.state);
    try std.testing.expect(!summary.complete);
}

test "index wait prefers authoritative readiness contract" {
    var summary = summarizeStats(antfly_client.types.EmbeddingsIndexStats{
        .index_type = .embeddings,
        .rebuilding = false,
        .backfill_state = "ready",
        .readiness_state = .pending,
        .milestones = .{
            .queryable = .{ .reached = false, .blockers = &.{"publication"} },
            .complete = .{ .reached = false, .blockers = &.{"publication"} },
        },
        .incarnation = "g-000000000000002a",
        .pending_reasons = &.{.publication},
    });
    try std.testing.expectEqualStrings("pending", summary.state);
    try std.testing.expect(!summary.complete);
    try std.testing.expect(!summary.failed);

    summary = summarizeStats(antfly_client.types.EmbeddingsIndexStats{
        .index_type = .embeddings,
        .rebuilding = true,
        .backfill_state = "running",
        .searchable_vectors = 1,
        .readiness_state = .queryable_partial,
        .milestones = .{
            .queryable = .{ .reached = true, .blockers = &.{} },
            .complete = .{ .reached = false, .blockers = &.{"publication"} },
        },
        .incarnation = "g-000000000000002a",
        .pending_reasons = &.{ .coverage, .publication },
    });
    try std.testing.expectEqualStrings("queryable_partial", summary.state);
    try std.testing.expect(summary.queryable);
    try std.testing.expect(!summary.complete);
    try std.testing.expectEqual(WaitDisposition.waiting, waitDisposition(summary, .complete));
    try std.testing.expectEqual(WaitDisposition.ready, waitDisposition(summary, .{ .searchable_artifacts = 1 }));

    // The explicit booleans are the wait contract. Do not let a stale or
    // mixed-version state label make --until complete return before the server's
    // complete-generation proof succeeds.
    summary = summarizeStats(antfly_client.types.EmbeddingsIndexStats{
        .index_type = .embeddings,
        .rebuilding = false,
        .backfill_state = "ready",
        .searchable_vectors = 1,
        .readiness_state = .ready,
        .milestones = .{
            .queryable = .{ .reached = true, .blockers = &.{} },
            .complete = .{ .reached = false, .blockers = &.{"publication"} },
        },
        .incarnation = "g-000000000000002a",
        .pending_reasons = &.{.coverage},
    });
    try std.testing.expectEqualStrings("queryable_partial", summary.state);
    try std.testing.expect(summary.queryable);
    try std.testing.expect(!summary.complete);
    try std.testing.expectEqual(WaitDisposition.waiting, waitDisposition(summary, .complete));
    try std.testing.expectEqual(WaitDisposition.ready, waitDisposition(summary, .{ .searchable_artifacts = 1 }));

    summary = summarizeStats(antfly_client.types.EmbeddingsIndexStats{
        .index_type = .embeddings,
        .rebuilding = true,
        .backfill_state = "running",
        .dense_publish_pending = true,
        .readiness_state = .ready,
        .milestones = .{
            .queryable = .{ .reached = true, .blockers = &.{} },
            .complete = .{ .reached = true, .blockers = &.{} },
        },
        .incarnation = "g-000000000000002a",
        .pending_reasons = &.{},
    });
    try std.testing.expectEqualStrings("ready", summary.state);
    try std.testing.expect(summary.complete);

    summary = summarizeStats(antfly_client.types.EmbeddingsIndexStats{
        .index_type = .embeddings,
        .rebuilding = false,
        .backfill_state = "degraded",
        .@"error" = "load failed",
        .repair = .{
            .state = "failed",
            .action_required = true,
            .blocks_queryable = true,
            .blocks_complete = true,
            .reason = "activation_manifest_missing",
        },
        .readiness_state = .failed,
        .milestones = .{
            .queryable = .{ .reached = false, .blockers = &.{"failure"} },
            .complete = .{ .reached = false, .blockers = &.{"failure"} },
        },
        .incarnation = "g-000000000000002a",
        .target_revision = 11,
        .published_revision = 11,
        .pending_reasons = &.{.repair},
    });
    try std.testing.expectEqualStrings("failed", summary.state);
    try std.testing.expect(!summary.complete);
    try std.testing.expect(summary.failed);
    try std.testing.expectEqual(WaitDisposition.failed, waitDisposition(summary, .complete));
    try std.testing.expectEqualStrings("g-000000000000002a", summary.incarnation.?);
    try std.testing.expectEqualStrings("load failed", summary.error_text.?);
    try std.testing.expectEqualStrings("failed", summary.repair_state.?);
    try std.testing.expect(summary.repair_action_required.?);
    try std.testing.expect(summary.repair_blocks_queryable.?);
    try std.testing.expect(summary.repair_blocks_complete.?);
    try std.testing.expectEqualStrings("activation_manifest_missing", summary.repair_reason.?);
    try std.testing.expectEqual(antfly_client.types.IndexReadinessReason.repair, summary.pending_reasons[0]);

    var failure_buffer: [512]u8 = undefined;
    var failure_writer = std.Io.Writer.fixed(&failure_buffer);
    try writeIndexFailureDiagnostic(&failure_writer, "dense", .{ .searchable_artifacts = 1 }, summary);
    try std.testing.expectEqualStrings(
        "embeddings index dense failed while waiting until searchable-artifacts=1: state=failed source_coverage=- incarnation=g-000000000000002a error=load failed repair_state=failed action_required=true blocks_queryable=true blocks_complete=true repair_reason=activation_manifest_missing pending_reasons=[repair] queryable_blockers=[failure]; run index list --output json for full diagnostics",
        failure_writer.buffered(),
    );

    const retained_failure = summarizeStats(antfly_client.types.EmbeddingsIndexStats{
        .index_type = .embeddings,
        .rebuilding = false,
        .backfill_state = "failed",
        .searchable_vectors = 1,
        .repair = .{
            .state = "failed",
            .action_required = true,
            .blocks_queryable = false,
            .blocks_complete = true,
            .reason = "activation_manifest_missing",
        },
        .readiness_state = .failed,
        .milestones = .{
            .queryable = .{ .reached = true, .blockers = &.{} },
            .complete = .{ .reached = false, .blockers = &.{"failure"} },
        },
        .incarnation = "g-000000000000002a",
        .target_revision = 11,
        .published_revision = 11,
        .pending_reasons = &.{.repair},
    });
    try std.testing.expect(retained_failure.failed);
    try std.testing.expect(retained_failure.queryable);
    try std.testing.expectEqual(WaitDisposition.ready, waitDisposition(retained_failure, .{ .searchable_artifacts = 1 }));
    try std.testing.expectEqual(WaitDisposition.failed, waitDisposition(retained_failure, .complete));

    var advancing_source_failure = retained_failure;
    advancing_source_failure.milestones_known = true;
    advancing_source_failure.source_total = 4;
    advancing_source_failure.source_covered = 1;
    advancing_source_failure.source_pending = 1;
    try std.testing.expectEqual(
        WaitDisposition.waiting,
        waitDisposition(advancing_source_failure, .{ .searchable_artifacts = 2 }),
    );
    try std.testing.expectEqual(
        WaitDisposition.waiting,
        waitDisposition(advancing_source_failure, .{ .source_covered = .{ .count = 2 } }),
    );
    try std.testing.expectEqual(
        WaitDisposition.failed,
        waitDisposition(advancing_source_failure, .{ .source_covered = .{ .count = 3 } }),
    );
    advancing_source_failure.source_pending = 0;
    try std.testing.expectEqual(
        WaitDisposition.failed,
        waitDisposition(advancing_source_failure, .{ .searchable_artifacts = 2 }),
    );

    var empty_reasons_buffer: [64]u8 = undefined;
    var empty_reasons_writer = std.Io.Writer.fixed(&empty_reasons_buffer);
    try writePendingReasons(&empty_reasons_writer, &.{});
    try std.testing.expectEqualStrings(" pending_reasons=[]", empty_reasons_writer.buffered());
}

test "index wait progress reporting is immediate periodic and state sensitive" {
    var reporter = WaitProgressReporter{};
    try std.testing.expect(reporter.shouldReport("running", 0));
    try std.testing.expect(!reporter.shouldReport("running", wait_progress_report_interval_ns - 1));
    try std.testing.expect(reporter.shouldReport("retrying", wait_progress_report_interval_ns - 1));
    try std.testing.expect(!reporter.shouldReport("retrying", wait_progress_report_interval_ns));
    try std.testing.expect(reporter.shouldReport("retrying", 2 * wait_progress_report_interval_ns));
}

test "index summary prefers typed embedding milestones coverage and activity" {
    const summary = summarizeStats(antfly_client.types.EmbeddingsIndexStats{
        .index_type = .embeddings,
        .incarnation = "g-current",
        .milestones = .{
            .queryable = .{ .reached = true, .blockers = &.{} },
            .complete = .{ .reached = false, .blockers = &.{"source_coverage"} },
        },
        .source_coverage = .{
            .policy = .partial,
            .observation_complete = true,
            .observation_incomplete_reasons = &.{},
            .config_fingerprint = "0123456789abcdef",
            .total = 100,
            .pending = 75,
            .covered = 20,
            .skipped = 5,
            .failed = 0,
            .complete = false,
            .healthy = false,
            .degraded = false,
        },
        .searchable_vectors = 44,
        .publication = .{
            .target_vectors = 50,
            .searchable_vectors = 44,
            .complete = false,
        },
        .activity = .{ .value = .{
            .epoch = "a-current",
            .phase = .embedding,
            .chunks_created = 80,
            .embedding_batches_completed = 4,
            .embeddings_computed = 32,
            .active_batch_size = 8,
            .last_progress_at = "2026-08-29T12:00:00Z",
        } },
    });
    try std.testing.expectEqualStrings("queryable_partial", summary.state);
    try std.testing.expect(summary.queryable);
    try std.testing.expect(!summary.complete);
    try std.testing.expectApproxEqAbs(@as(f64, 0.25), summary.progress.?, 0.0001);
    try std.testing.expectEqual(@as(?u64, 20), summary.source_covered);
    try std.testing.expectEqual(@as(?u64, 75), summary.source_pending);
    try std.testing.expectEqual(@as(?u64, 44), summary.visible);
    try std.testing.expectEqual(@as(?u64, 50), summary.publication_target);
    try std.testing.expectEqual(@as(?u64, 44), summary.publication_visible);
    try std.testing.expectEqual(@as(?bool, false), summary.publication_complete);
    var publication_buffer: [64]u8 = undefined;
    var publication_writer = std.Io.Writer.fixed(&publication_buffer);
    try writePublication(&publication_writer, summary);
    try std.testing.expectEqualStrings(" publication=44/50 vectors", publication_writer.buffered());
    try std.testing.expectEqualStrings("source_coverage", summary.complete_blockers[0]);
    try std.testing.expectEqualStrings("embedding", summary.activity_phase.?);

    var reporter = WaitProgressReporter{};
    try std.testing.expect(reporter.observeEmbeddingRate(summary, 0) == null);
    var advanced = summary;
    advanced.embeddings_computed = 42;
    try std.testing.expectApproxEqAbs(@as(f64, 10.0), reporter.observeEmbeddingRate(advanced, std.time.ns_per_s).?, 0.0001);
    // An unchanged checkpoint must retain an honest average, rather than
    // suggesting that an active worker has stopped between publications.
    try std.testing.expectApproxEqAbs(@as(f64, 5.0), reporter.observeEmbeddingRate(advanced, 2 * std.time.ns_per_s).?, 0.0001);
    advanced.embeddings_computed = 62;
    try std.testing.expectApproxEqAbs(@as(f64, 10.0), reporter.observeEmbeddingRate(advanced, 3 * std.time.ns_per_s).?, 0.0001);
    advanced.activity_epoch = "a-restarted";
    try std.testing.expect(reporter.observeEmbeddingRate(advanced, 4 * std.time.ns_per_s) == null);
    advanced.embeddings_computed = 2;
    try std.testing.expect(reporter.observeEmbeddingRate(advanced, 5 * std.time.ns_per_s) == null);
    advanced.embeddings_computed = 12;
    try std.testing.expectApproxEqAbs(@as(f64, 10.0), reporter.observeEmbeddingRate(advanced, 6 * std.time.ns_per_s).?, 0.0001);
}

test "index summary uses relational milestones for ready pending and failed indexes" {
    var stats: antfly_client.types.RelationalIndexStats = .{
        .index_type = .relational,
        .milestones = .{
            .queryable = .{ .reached = false, .blockers = &.{"index_build_coverage"} },
            .complete = .{ .reached = false, .blockers = &.{"index_build_coverage"} },
        },
        .relational_index = .{ .table_id = "1", .schema_version = 1, .index_name = "by_tenant", .state = .building, .ranges = &.{} },
    };
    try std.testing.expectEqualStrings("pending", summarizeStats(stats).state);
    stats.milestones.queryable = .{ .reached = true, .blockers = &.{} };
    stats.milestones.complete = .{ .reached = true, .blockers = &.{} };
    stats.relational_index.state = .ready;
    try std.testing.expectEqualStrings("ready", summarizeStats(stats).state);
    stats.milestones.queryable = .{ .reached = false, .blockers = &.{"index_build_failed"} };
    stats.milestones.complete = .{ .reached = false, .blockers = &.{"index_build_failed"} };
    stats.relational_index.state = .failed;
    try std.testing.expectEqualStrings("failed", summarizeStats(stats).state);
}

test "index status distinguishes absent and explicitly unavailable embedding activity" {
    const legacy_body =
        \\{"shard_status":{},"config":{"name":"external_idx","type":"embeddings","external":true,"dimension":3},"status":{"index_type":"embeddings"}}
    ;
    const unavailable_body =
        \\{"shard_status":{},"config":{"name":"external_idx","type":"embeddings","external":true,"dimension":3},"status":{"index_type":"embeddings","activity":null}}
    ;
    const active_body =
        \\{"shard_status":{},"config":{"name":"external_idx","type":"embeddings","external":true,"dimension":3},"status":{"index_type":"embeddings","activity":{"epoch":"a-current","phase":"preparing","chunks_created":1,"embedding_batches_completed":0,"embeddings_computed":0,"active_batch_size":0,"last_progress_at":null}}}
    ;

    inline for (.{ legacy_body, unavailable_body, active_body }, 0..) |body, expected_state| {
        var parsed = try std.json.parseFromSlice(antfly_client.types.IndexStatus, std.testing.allocator, body, .{});
        defer parsed.deinit();
        const stats = parsed.value.status.embeddings_index_stats;
        switch (expected_state) {
            0 => try std.testing.expect(stats.activity == .absent),
            1 => try std.testing.expect(stats.activity == .null_value),
            2 => {
                try std.testing.expect(stats.activity == .value);
                try std.testing.expectEqualStrings("a-current", stats.activity.value.epoch);
            },
            else => unreachable,
        }
    }
}

test "index wait disposition retries mismatch and fails only terminal states" {
    try std.testing.expectEqual(WaitDisposition.waiting, waitDisposition(.{
        .state = "config_mismatch",
        .progress = 0,
        .indexed = 0,
        .visible = 0,
        .complete = false,
        .failed = false,
    }, .complete));
    try std.testing.expectEqual(WaitDisposition.failed, waitDisposition(.{
        .state = "degraded",
        .progress = 1,
        .indexed = 10,
        .visible = 10,
        .complete = false,
        .failed = true,
    }, .complete));
    try std.testing.expectEqual(WaitDisposition.ready, waitDisposition(.{
        .state = "ready",
        .progress = 1,
        .indexed = 10,
        .visible = 10,
        .complete = true,
        .failed = false,
    }, .complete));
}

fn fakeExternalIndexStatusResponse(
    allocator: std.mem.Allocator,
    status_code: u16,
    state: []const u8,
    rebuilding: bool,
) !IndexStatusResponse {
    const body = try std.fmt.allocPrint(allocator,
        \\{{"shard_status":{{}},"config":{{"name":"external_idx","type":"embeddings","external":true,"dimension":3}},"status":{{"index_type":"embeddings","rebuilding":{s},"backfill_state":"{s}","total_indexed":1,"query_visible_doc_count":1,"coverage":{{"policy":"external","observation_complete":true,"observation_incomplete_reasons":[],"config_fingerprint":"0123456789abcdef","summary_ready":true,"config_mismatch_group_count":0,"source_total":10,"produced":1,"skipped":0,"terminal_failed":0,"covered":1,"settled":1,"uncovered":9,"pending":9,"complete":false,"healthy":false,"degraded":false}}}}}}
    , .{ if (rebuilding) "true" else "false", state });
    defer allocator.free(body);
    const parsed = try record_reader.parseFromSlice(antfly_client.types.IndexStatus, allocator, body, .{ .allocate = .alloc_always });
    return .{ .status_code = status_code, .data = parsed, .allocator = allocator };
}

test "index wait retries bounded HTTP and transport failures" {
    try std.testing.expect(retryableWaitHttpStatus(404));
    try std.testing.expect(retryableWaitHttpStatus(429));
    try std.testing.expect(retryableWaitHttpStatus(502));
    try std.testing.expect(!retryableWaitHttpStatus(400));
    try std.testing.expect(!retryableWaitHttpStatus(401));
    try std.testing.expect(retryableWaitTransportError(error.ConnectionResetByPeer));
    try std.testing.expect(retryableWaitTransportError(error.Timeout));
    try std.testing.expect(!retryableWaitTransportError(error.InvalidUri));
    try std.testing.expect(!retryableWaitTransportError(error.CertificateVerificationFailed));
    try std.testing.expect(!retryableWaitTransportError(error.InvalidHeader));
    try std.testing.expect(!retryableWaitTransportError(error.InvalidChunkSize));
    try std.testing.expect(!retryableWaitTransportError(error.CompressionError));
    try std.testing.expect(!retryableWaitTransportError(error.TlsHandshakeFailed));
    try std.testing.expect(retryDelayMs(1000, 4, 0) <= max_wait_retry_delay_ms);

    const Fake = struct {
        allocator: std.mem.Allocator,
        calls: usize = 0,
        smallest_timeout_ms: u64 = std.math.maxInt(u64),

        fn fetch(ptr: *anyopaque, table_name: []const u8, index_name: []const u8, timeout_ms: u64) anyerror!IndexStatusResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("docs", table_name);
            try std.testing.expectEqualStrings("external_idx", index_name);
            try std.testing.expect(timeout_ms > 0);
            try std.testing.expect(timeout_ms <= 1000);
            self.smallest_timeout_ms = @min(self.smallest_timeout_ms, timeout_ms);
            const call = self.calls;
            self.calls += 1;
            if (call == 0) return error.ConnectionResetByPeer;
            const state = if (call == 2) "running" else "ready";
            // A retryable HTTP status is authoritative even if an intermediary
            // supplies a stale but otherwise parseable success-shaped body.
            return fakeExternalIndexStatusResponse(self.allocator, if (call == 1) 503 else 200, state, call == 2);
        }
    };

    var fake = Fake{ .allocator = std.testing.allocator };
    const outcome = try waitForIndexWithFetcher(
        std.testing.allocator,
        std.testing.io,
        .{ .ptr = &fake, .fetch_fn = Fake.fetch },
        .system(),
        "docs",
        "external_idx",
        1000,
        1,
        .complete,
    );
    try std.testing.expect(outcome == .ready);
    try std.testing.expectEqual(@as(usize, 3 + ready_confirmation_observations), fake.calls);
    try std.testing.expect(fake.smallest_timeout_ms > 0);
}

test "index wait rejects a transient ready snapshot" {
    const Fake = struct {
        allocator: std.mem.Allocator,
        calls: usize = 0,

        fn fetch(ptr: *anyopaque, _: []const u8, _: []const u8, _: u64) anyerror!IndexStatusResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const call = self.calls;
            self.calls += 1;
            // Exercise a regression at the last sample before the continuous
            // readiness window would otherwise complete.
            const running = call == ready_confirmation_observations - 1;
            return fakeExternalIndexStatusResponse(
                self.allocator,
                200,
                if (running) "running" else "ready",
                running,
            );
        }
    };

    var fake = Fake{ .allocator = std.testing.allocator };
    const outcome = try waitForIndexWithFetcher(
        std.testing.allocator,
        std.testing.io,
        .{ .ptr = &fake, .fetch_fn = Fake.fetch },
        .system(),
        "docs",
        "external_idx",
        2000,
        1,
        .complete,
    );
    try std.testing.expect(outcome == .ready);
    // The late ready -> running edge must reset the full stability window.
    try std.testing.expectEqual(@as(usize, ready_confirmation_observations * 2), fake.calls);
}

test "index wait deadline rejects a response that arrives late" {
    const Fake = struct {
        allocator: std.mem.Allocator,
        now_ns: u64 = 10 * std.time.ns_per_s,
        calls: usize = 0,
        request_timeout_ms: ?u64 = null,

        fn now(ptr: ?*anyopaque) u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            return self.now_ns;
        }

        fn fetch(ptr: *anyopaque, table_name: []const u8, index_name: []const u8, timeout_ms: u64) anyerror!IndexStatusResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("docs", table_name);
            try std.testing.expectEqualStrings("external_idx", index_name);
            self.calls += 1;
            self.request_timeout_ms = timeout_ms;
            self.now_ns += 2 * std.time.ns_per_ms;
            return fakeExternalIndexStatusResponse(self.allocator, 200, "ready", false);
        }
    };

    var fake = Fake{ .allocator = std.testing.allocator };
    const outcome = try waitForIndexWithFetcher(
        std.testing.allocator,
        std.testing.io,
        .{ .ptr = &fake, .fetch_fn = Fake.fetch },
        .{ .ptr = &fake, .now_fn = Fake.now },
        "docs",
        "external_idx",
        1,
        1,
        .complete,
    );
    try std.testing.expect(outcome == .timed_out);
    try std.testing.expectEqualStrings("unknown", outcome.timed_out);
    try std.testing.expectEqual(@as(usize, 1), fake.calls);
    try std.testing.expectEqual(@as(?u64, 1), fake.request_timeout_ms);
}

test "index wait does not fetch after its deadline" {
    try std.testing.expectEqual(@as(?u64, std.time.ns_per_ms), remainingWaitNs(100, std.time.ns_per_ms, 100));
    try std.testing.expectEqual(@as(?u64, 1), requestWaitTimeoutMs(100, std.time.ns_per_ms, 100));
    try std.testing.expectEqual(
        @as(?u64, max_wait_request_timeout_ms),
        requestWaitTimeoutMs(100, 20 * 60 * std.time.ns_per_s, 100),
    );
    try std.testing.expect(remainingWaitNs(100, std.time.ns_per_ms, 100 + std.time.ns_per_ms) == null);
    try std.testing.expect(requestWaitTimeoutMs(100, std.time.ns_per_ms, 100 + std.time.ns_per_ms) == null);

    const Fake = struct {
        allocator: std.mem.Allocator,
        base_ns: u64 = 20 * std.time.ns_per_s,
        clock_calls: usize = 0,
        fetch_calls: usize = 0,

        fn now(ptr: ?*anyopaque) u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.clock_calls += 1;
            return self.base_ns + if (self.clock_calls >= 4) @as(u64, std.time.ns_per_ms) else 0;
        }

        fn fetch(ptr: *anyopaque, _: []const u8, _: []const u8, timeout_ms: u64) anyerror!IndexStatusResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.fetch_calls += 1;
            try std.testing.expectEqual(@as(u64, 1), timeout_ms);
            return fakeExternalIndexStatusResponse(self.allocator, 200, "running", true);
        }
    };

    var fake = Fake{ .allocator = std.testing.allocator };
    const outcome = try waitForIndexWithFetcher(
        std.testing.allocator,
        std.testing.io,
        .{ .ptr = &fake, .fetch_fn = Fake.fetch },
        .{ .ptr = &fake, .now_fn = Fake.now },
        "docs",
        "external_idx",
        1,
        1,
        .complete,
    );
    try std.testing.expect(outcome == .timed_out);
    try std.testing.expectEqualStrings("running", outcome.timed_out);
    try std.testing.expectEqual(@as(usize, 1), fake.fetch_calls);
}
