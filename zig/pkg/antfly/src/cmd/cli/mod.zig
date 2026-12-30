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
const platform = @import("antfly_platform");
const antfly_client = @import("antfly-client");
const httpx = @import("httpx");

pub const database_cmd = @import("database.zig");
pub const namespace_cmd = @import("namespace.zig");
pub const tablespace = @import("tablespace.zig");
pub const table = @import("table.zig");
pub const index = @import("index.zig");
pub const artifact = @import("artifact.zig");
pub const query = @import("query.zig");
pub const discovery = @import("discovery.zig");
pub const sql = @import("sql.zig");
pub const data = @import("data.zig");
pub const backup = @import("backup.zig");
pub const sync = @import("sync.zig");
pub const agents = @import("agents.zig");
pub const internal = @import("internal.zig");
pub const auth = @import("auth.zig");
pub const cloud_connections = @import("cloud_connections.zig");
pub const connections = @import("connections.zig");

pub const output = @import("antfly_local_sources").cmd_cli_io;
pub const agent = output.agent;
pub const isAgent = output.isAgent;
pub const useJson = output.useJson;

pub const OutputFormat = @import("antfly_local_sources").cmd_cli_io.OutputFormat;

pub const GlobalConfig = @import("antfly_local_sources").cmd_cli_io.GlobalConfig;

pub const CatalogFlags = struct {
    database: ?[]const u8 = null,
    namespace: ?[]const u8 = null,

    pub const Explicit = struct {
        database: []const u8,
        namespace: []const u8,
    };

    pub fn defaultsFromEnv() CatalogFlags {
        return .{
            .database = @import("antfly_platform").env.getenv("ANTFLY_DATABASE"),
            .namespace = @import("antfly_platform").env.getenv("ANTFLY_NAMESPACE"),
        };
    }

    pub fn explicit(self: CatalogFlags) ?Explicit {
        if (self.database == null and self.namespace == null) return null;
        return .{
            .database = self.database orelse argumentError("--database is required when --namespace is set or ANTFLY_NAMESPACE is configured", .{}),
            .namespace = self.namespace orelse argumentError("--namespace is required when --database is set or ANTFLY_DATABASE is configured", .{}),
        };
    }

    pub fn databaseOrFatal(self: CatalogFlags) []const u8 {
        return self.database orelse argumentError("--database is required or ANTFLY_DATABASE must be configured", .{});
    }
};

pub fn isHelpArg(arg: []const u8) bool {
    return isHelpFlag(arg) or std.mem.eql(u8, arg, "help");
}

pub fn isHelpFlag(arg: []const u8) bool {
    return std.mem.eql(u8, arg, "--help") or std.mem.eql(u8, arg, "-h");
}

/// Reports whether a command line asks for help. `--help` and `-h` count
/// anywhere before `--`. The bare word `help` counts only in a subcommand
/// slot, before any flag, so it never shadows a flag value such as
/// `--table help` or a positional argument after options.
pub fn helpRequestedIn(args: anytype) bool {
    var probe = args;
    var saw_flag = false;
    while (probe.next()) |arg| {
        if (std.mem.eql(u8, arg, "--")) return false;
        if (isHelpFlag(arg)) return true;
        if (std.mem.startsWith(u8, arg, "-")) {
            saw_flag = true;
            continue;
        }
        if (!saw_flag and std.mem.eql(u8, arg, "help")) return true;
    }
    return false;
}

const TestArgs = struct {
    items: []const []const u8,
    index: usize = 0,
    fn next(self: *TestArgs) ?[]const u8 {
        if (self.index >= self.items.len) return null;
        defer self.index += 1;
        return self.items[self.index];
    }
};

test "help is a request only as a flag or in a subcommand slot" {
    const cases = [_]struct { args: []const []const u8, help: bool }{
        .{ .args = &.{"help"}, .help = true },
        .{ .args = &.{ "wait", "help" }, .help = true },
        .{ .args = &.{ "wait", "--help" }, .help = true },
        .{ .args = &.{ "wait", "--table", "docs", "-h" }, .help = true },
        .{ .args = &.{ "wait", "--table", "help" }, .help = false },
        .{ .args = &.{ "wait", "--table", "help", "--index", "vectors" }, .help = false },
        .{ .args = &.{ "create", "--name=help" }, .help = false },
        .{ .args = &.{ "insert", "--", "--help" }, .help = false },
        .{ .args = &.{ "wait", "--table", "docs" }, .help = false },
    };
    for (cases) |case| {
        try std.testing.expectEqual(case.help, helpRequestedIn(TestArgs{ .items = case.args }));
    }
}

pub fn commandUsage(command: []const u8) ?[]const u8 {
    if (std.mem.eql(u8, command, "schema")) return "usage: antfly schema [--table NAME] [--database NAME --namespace NAME]\nQualified names, columns/types, indexes and server field capabilities.\n";
    if (std.mem.eql(u8, command, "capabilities")) return "usage: antfly capabilities\nSmall local CLI contract; schema provides server capabilities.\n";
    if (std.mem.eql(u8, command, "connections")) return connections.usage;
    if (std.mem.eql(u8, command, "sql")) return
    \\usage: antfly sql --statement '<SQL>' [--parameters '<JSON array>']
    \\                  [--database <name>] [--namespace <name>] [--limit <1..4096>] [--explain|--estimate|--analyze]
    \\       antfly sql --interactive [--database <name>] [--namespace <name>]
    \\  Interactive mode accepts one statement per line; \q rolls back and exits.
    \\  Parameters bind as typed values; quote SQL to prevent shell expansion of $1.
    \\  Limit is a result admission cap, not an implicit SQL LIMIT. No automatic retries.
    \\  Scope defaults use ANTFLY_DATABASE / ANTFLY_NAMESPACE or default/public.
    \\
    ;
    if (std.mem.eql(u8, command, "query")) return
    \\usage: antfly query --table <table> [search options]
    \\
    \\  --text <query>                    Text retriever, query string
    \\  --text-json <json>                Text retriever, query tree
    \\  --semantic <text>                 Semantic retriever per index in --indexes
    \\  --indexes <names>                 Comma-separated semantic indexes
    \\  --query <json>                    Membership filter (scores nothing beside retrievers)
    \\  --fusion <json>                   How retriever lists combine
    \\  --rerank <json>                   Ordered rerank stages
    \\  --graph <json>                    Named graph operations
    \\  --computed <json>                 Named computed values
    \\  --post-filter <json>              Filter after reranking; aggregations still count
    \\  --fields <names>                  Comma-separated response fields
    \\  --aggregations <json>             Named aggregations (`from` names a relation)
    \\  --pruner <json>                   Result pruner configuration
    \\  --limit <n>                       Result limit (0 for aggregation-only queries)
    \\  --offset <n>                      Result offset
    \\  --explain --analyze              Execute and include the plan and runtime statistics in profile
    \\  --wait-ready-ms <n>               Wait for this query to serve within n milliseconds
    \\
    \\  Older spellings stay accepted through v0.4 but cannot mix with the above:
    \\  --full-text-search, --full-text-search-json, --semantic-search,
    \\  --filter-query, --exclusion-query, --reranker.
    \\
    ;
    if (std.mem.eql(u8, command, "load")) return
    \\usage: antfly load --table <table> --file <ndjson> [options]
    \\
    \\  --size <n>                 Documents per batch
    \\  --max-batches <n>          Stop after n sequential batches this run (default reads to EOF)
    \\  --file -                   Read stdin without checkpointing or resume
    \\  --batch-bytes <n>          Maximum bytes per batch
    \\  --id-field <field>         Source field used as document ID
    \\  --id-template <template>   Template used as document ID
    \\  --sync-level <level>       Write synchronization level (default: write)
    \\  --checkpoint <path>        Checkpoint file path
    \\  --resume                   Resume from a checkpoint
    \\  --no-checkpoint            Disable checkpointing
    \\  --dry-run                  Validate input without writing
    \\  --max-errors <n>           Maximum rejected records
    \\  --strict                   Fail on the first rejected record
    \\
    ;
    if (std.mem.eql(u8, command, "table")) return
    \\usage: antfly table <create|drop|list|get> [options]
    \\
    \\  table create --table <table> [--shards <n>] [--schema <json>] [--index <json> ...]
    \\  table create --table <table> --file <config.json>
    \\
    ;
    if (std.mem.eql(u8, command, "index")) return
    \\usage: antfly index <create|drop|list|get|wait|maintenance> --table <table> [options]
    \\
    \\  index create --table <table> --index <index> --type <type> [--publication-policy progressive|atomic] [--coverage-policy strict|partial|best_effort] [--distance-metric l2_squared|inner_product|cosine] [--external]
    \\  index maintenance <issues|status|repair|rebuild|pause|resume|cancel> --table <table> --index <index>
    \\  index maintenance <refresh|rebuild|pause|resume|delete> --table <table> --index <graph-index> --metric <metric>
    \\  maintenance repair/rebuild/controls create durable jobs; --once runs one bounded pass
    \\  maintenance <status|advance|cancel> --table <table> --job <job-id>
    \\  repair controls accept --repair-id; issues/repair/controls accept --limit and --cursor
    \\  index list --table <table> [--output json|--verbose]
    \\  index wait --table <table> --index <index> --until <complete|searchable-artifacts=N|source-covered=N%> [--timeout 10m]
    \\
    ;
    if (std.mem.eql(u8, command, "artifact")) return
    \\usage: antfly artifact <list|get|put|delete|reprocess|job|maintenance> [options]
    \\  artifact maintenance <issues|repair> --table <table> [--kind <kind>] [--index <index>] [--limit <n>] [--cursor <cursor>]
    \\  repair creates a durable job; --once runs one bounded pass
    \\  artifact maintenance <status|advance|cancel> --table <table> --job <job-id>
    \\  reprocess and job retain their existing artifact reprocessing semantics
    ;
    if (std.mem.eql(u8, command, "lookup")) return "usage: antfly lookup --table <table> --key <key> [--fields <paths>] [--filter-query <json>] [--read-consistency read_index|stale] [--decrypt]\n";
    if (std.mem.eql(u8, command, "insert")) return
    \\usage: antfly insert --table <table> --key <key> --document <json> [options]
    \\
    \\  --sync-level <level>       propose|write|query|enrichments|full_index (default: write)
    \\
    ;
    if (std.mem.eql(u8, command, "delete")) return
    \\usage: antfly delete --table <table> --key <key> [options]
    \\
    \\  --sync-level <level>       propose|write|query|enrichments|full_index (default: write)
    \\
    ;
    if (std.mem.eql(u8, command, "agents")) return
    \\usage: antfly agents <retrieval|research|query-builder> [options]
    \\
    \\  agents retrieval [--table <table>] [--web-search-connection <name>] (--intent <text>|--semantic <text>|--text <query>) --generator <json> [options]
    \\  agents retrieval options: --indexes <names> --fields <names> --limit <n> --reranker <json> --pruner <json>
    \\                            --context-management <json> --max-context-tokens <n> --streaming|--no-streaming
    \\                            --classify --reasoning --generate --followup --confidence
    \\                            --max-internal-iterations <0..20> (default: 8 for intent; 0 for explicit queries)
    \\  agents research --query <text> --generator <json> (--table <table>|--web-search-connection <name>) [options]
    \\  agents research options: --text <query> --semantic <text> --indexes <names> --fields <names> --limit <n>
    \\                           --fetch-allowed-hosts <hosts> --agent-knowledge <text> --outline <headings> --instructions <text>
    \\                           --max-rounds <1..5> --max-sub-questions <1..8> --max-parallel <1..4> --researcher-iterations <1..20>
    \\                           --context-management <json> --max-llm-calls <n> --deadline-ms <ms> --verify --streaming|--no-streaming
    \\                           --job (durable job, advanced phase by phase) | --resume-job <id>
    \\  agents query-builder --intent <text> --generator <json> [--table <table>]
    \\                       [--fields <names>] [--mode <mode>] [--max-internal-iterations <0..20>]
    \\                       [--execute] [--streaming|--no-streaming] (delegate to the retrieval workflow)
    \\
    ;
    if (std.mem.eql(u8, command, "backup")) return backup.usage;
    if (std.mem.eql(u8, command, "restore")) return backup.restore_usage;
    if (std.mem.eql(u8, command, "sync")) return sync.usage;
    if (std.mem.eql(u8, command, "auth")) return "usage: antfly auth <me|users|permissions|roles|row-filters|subjects|api-keys> [options]\n";
    if (std.mem.eql(u8, command, "internal")) return
    \\usage: antfly internal metadata status
    \\       antfly internal store-root proof --replica-root-dir <dir> --metadata-incarnation <32-char lowercase hex> --node-id <id> --store-id <id> [--replaces-root <id>]
    \\       antfly internal store-root prepare-pq-enrollment --replica-root-dir <dir> --metadata-incarnation <32-char lowercase hex> --node-id <id> --store-id <id> [--replaces-root <id>]
    \\       antfly internal store-root enroll --file <proof.json>
    \\       antfly internal store-root status --file <proof.json>
    \\Generate the proof on the data node, then enroll it with a cluster-admin token.
    \\If enroll returns an ambiguous error, check status before any manual retry.
    \\
    ;
    return null;
}

pub fn printCommandUsage(command: []const u8) void {
    const usage = commandUsage(command) orelse return;
    std.debug.print("{s}", .{usage});
    std.debug.print("\nGlobal options precede local options: --agent|--no-agent, --output auto|json|compact|table,\n--display-rows, --display-bytes, --display-cell-bytes, --deadline-ms, --progress, --fingerprint ordered|multiset.\nUse capabilities and schema for discovery. --output json retrieves omitted read data; never replay mutations.\n", .{});
    for ([_][]const u8{ "table", "index", "query", "lookup", "load", "insert", "delete", "backup", "restore" }) |name| if (std.mem.eql(u8, command, name)) {
        std.debug.print("\nTable scope: --database NAME --namespace NAME (defaults: default/public).\nTable names are literal; dots do not select a namespace.\n", .{});
        break;
    };
}

pub fn takeUniqueValue(
    args: *std.process.Args.Iterator,
    slot: *?[]const u8,
    flag: []const u8,
) void {
    if (slot.* != null) argumentError("{s} may only be provided once", .{flag});
    slot.* = args.next() orelse argumentError("{s} requires a value", .{flag});
}

pub fn rejectRemainingArgs(args: *std.process.Args.Iterator, context: []const u8) void {
    if (args.next()) |arg| argumentError("unexpected argument for {s}: {s}", .{ context, arg });
}

test "client commands expose help without a server" {
    try std.testing.expect(isHelpArg("--help"));
    try std.testing.expect(isHelpArg("-h"));
    try std.testing.expect(commandUsage("query") != null);
    try std.testing.expect(commandUsage("load") != null);
    try std.testing.expect(commandUsage("auth") != null);
    try std.testing.expect(commandUsage("unknown") == null);
    try std.testing.expect(std.mem.indexOf(u8, commandUsage("sync").?, "--definition") != null);
    const backup_help = commandUsage("backup").?;
    try std.testing.expect(std.mem.indexOf(u8, backup_help, "--connection") != null);
    try std.testing.expect(std.mem.indexOf(u8, backup_help, "\"connections\":") != null);
    try std.testing.expect(std.mem.indexOf(u8, backup_help, "backup inspect") != null);
    try std.testing.expect(std.mem.indexOf(u8, commandUsage("restore").?, "--input") != null);
}

/// Build global CLI config from environment variables.
///
/// Supported env vars:
///   ANTFLY_URL    — server base URL (default http://127.0.0.1:8080)
///   ANTFLY_TOKEN  — bearer token for authentication
///   ANTFLY_USERNAME / ANTFLY_PASSWORD — Basic authentication (exclusive with token)
pub const parseGlobalFlags = @import("antfly_local_sources").cmd_cli_io.parseGlobalFlags;

pub const initClient = @import("antfly_local_sources").cmd_cli_io.initClient;

pub const writeJson = @import("antfly_local_sources").cmd_cli_io.writeJson;

pub fn printResponse(allocator: std.mem.Allocator, io: std.Io, resp: anytype) !void {
    expectHttpSuccess(resp);
    if (resp.data) |parsed| {
        try writeJson(allocator, io, parsed.value);
        return;
    }
    try writeJson(allocator, io, .{ .status = resp.status_code });
}

pub const expectHttpSuccess = @import("antfly_local_sources").cmd_cli_io.expectHttpSuccess;

pub const writeStdout = @import("antfly_local_sources").cmd_cli_io.writeStdout;

pub const readFileAlloc = @import("antfly_local_sources").cmd_cli_io.readFileAlloc;

pub fn splitCommaListAlloc(allocator: std.mem.Allocator, raw: []const u8) ![]const []const u8 {
    var list: std.ArrayListUnmanaged([]const u8) = .empty;
    errdefer list.deinit(allocator);

    var it = std.mem.splitScalar(u8, raw, ',');
    while (it.next()) |item| {
        const trimmed = std.mem.trim(u8, item, " \t\r\n");
        if (trimmed.len == 0) continue;
        try list.append(allocator, trimmed);
    }

    return try list.toOwnedSlice(allocator);
}

pub const argumentError = output.argumentError;

pub const fatal = @import("antfly_local_sources").cmd_cli_io.fatal;

test "cli mod compiles" {
    _ = table;
    _ = index;
    _ = artifact;
    _ = query;
    _ = sql;
    _ = discovery;
    _ = data;
    _ = backup;
    _ = agents;
    _ = internal;
    _ = auth;
    _ = connections;
    _ = cloud_connections;
}
