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
const build_info = @import("build_info");
const completion = @import("completion.zig");
const local_inference = @import("antfly_build_capabilities").local_inference_runtime;
const runtime_bridge = @import("runtime_bridge.zig");
const inference_process_supervisor = @import("antfly_platform").inference_process_supervisor;

const antfly_cloud_binary = "antfly-cloud";

comptime {
    build_info.embedMacosBundleIdentity("com.antflydb.antfly");
}

pub const std_options: std.Options = .{
    .logFn = structlog.logFn,
};

pub fn main(init: std.process.Init) void {
    mainImpl(init) catch |err| failMain(err);
}

fn failMain(err: anyerror) noreturn {
    const message = switch (err) {
        error.FileNotFound => "required file was not found; check the configured path",
        error.AddressInUse => "listen address is already in use",
        error.InvalidCharacter, error.InvalidArguments => "invalid command-line value; run with --help",
        else => "startup failed; see the preceding diagnostic for details",
    };
    std.debug.print("antfly: {s}\n", .{message});
    std.process.exit(1);
}

fn mainImpl(init: std.process.Init) !void {
    structlog.init(.{ .formatter = .json, .level = .info });

    @import("antfly_platform").allocator.configureProcessAllocator(init.environ_map) catch
        std.log.warn("glibc rejected one or both malloc thresholds", .{});

    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, init.gpa);
    defer args.deinit();

    const argv0 = args.next() orelse "antfly";
    const invocation_mod = @import("cli_invocation.zig");
    var invocation = try invocation_mod.parse(init.gpa, &args);
    defer invocation.deinit(init.gpa);
    args = std.process.Args.Iterator.init(.{ .vector = invocation.arguments.items });
    const subcommand = invocation.command orelse {
        if (invocation.has_global_prefix) return runRuntimeUnit(.cli, "", init, &args);
        printUsage(argv0);
        return;
    };

    if (std.mem.eql(u8, subcommand, "--help") or std.mem.eql(u8, subcommand, "-h")) {
        printUsage(argv0);
        return;
    }
    if (std.mem.eql(u8, subcommand, "--version")) {
        printVersion();
        return;
    }

    const command = completion.findCommand(subcommand) orelse
        return runRuntimeUnit(.cli, subcommand, init, &args);
    if (invocation.has_global_prefix and command.route != .cli and command.route != .inference)
        return runRuntimeUnit(.cli, subcommand, init, &args);

    // Server-side subcommands dispatch into independently generated runtime
    // units through the narrow internal ABI. Lite uses standalone because its
    // serve command embeds that runtime.
    switch (command.route) {
        .cli => return runRuntimeUnit(.cli, subcommand, init, &args),
        .data => return runRuntimeUnit(.data, subcommand, init, &args),
        // `standby` (visible) and `ha` (hidden, deprecated alias) share this
        // route and land in the same runtime unit; the entrypoint always
        // prints help using the `standby` spelling regardless of which name
        // was invoked.
        .standby => return runRuntimeUnit(.standby, subcommand, init, &args),
        .inference => {
            if (!local_inference) {
                std.debug.print("Local inference is unavailable in this build. Rebuild with -Dlocal-inference=true.\n", .{});
                return error.UnsupportedOperation;
            }
            var worker_lifetime = inference_process_supervisor.WorkerLifetime{};
            defer worker_lifetime.deinit(init.io);
            if (!invocation.has_global_prefix and try inference_process_supervisor.runIfNeeded(init, 2, &worker_lifetime)) return;
            return runRuntimeUnit(.inference, subcommand, init, &args);
        },
        .metadata => return runRuntimeUnit(.metadata, subcommand, init, &args),
        .storage => return runRuntimeUnit(.storage, subcommand, init, &args),
        .serverless => return runRuntimeUnit(.serverless, subcommand, init, &args),
        .standalone => return runRuntimeUnit(.standalone, subcommand, init, &args),
        .cloud => {
            const code = try runAntflyCloud(init.gpa, init.io, &args);
            std.process.exit(code);
        },
        .completion => return runCompletion(init.io, &args),
        .help => printUsage(argv0),
        .version => printVersion(),
    }
}

const RuntimeRole = enum { cli, data, inference, metadata, storage, serverless, standalone, standby };

extern fn antfly_runtime_cli(context: *const runtime_bridge.Context) callconv(.c) c_int;
extern fn antfly_runtime_data(context: *const runtime_bridge.Context) callconv(.c) c_int;
extern fn antfly_runtime_standby(context: *const runtime_bridge.Context) callconv(.c) c_int;
extern fn antfly_runtime_inference(context: *const runtime_bridge.Context) callconv(.c) c_int;
extern fn antfly_runtime_metadata(context: *const runtime_bridge.Context) callconv(.c) c_int;
extern fn antfly_runtime_storage(context: *const runtime_bridge.Context) callconv(.c) c_int;
extern fn antfly_runtime_serverless(context: *const runtime_bridge.Context) callconv(.c) c_int;
extern fn antfly_runtime_standalone(context: *const runtime_bridge.Context) callconv(.c) c_int;
extern fn antfly_runtime_lite(context: *const runtime_bridge.Context) callconv(.c) c_int;

pub fn runRuntimeUnit(
    comptime role: RuntimeRole,
    command: []const u8,
    init: std.process.Init,
    args: *std.process.Args.Iterator,
) !void {
    var argument_views: std.ArrayListUnmanaged(runtime_bridge.Bytes) = .empty;
    defer argument_views.deinit(init.gpa);
    while (args.next()) |arg| try argument_views.append(init.gpa, .init(arg));

    if (comptime role == .inference) {
        const one_shot = @import("antfly_platform").one_shot_process;
        if (one_shot.isTrainingInvocation(init.minimal.args)) {
            // RuntimeProcess reconstructs synthetic arguments across this ABI.
            // A training worker must re-execute the actual public invocation.
            const original = try one_shot.encodeOriginalArguments(init.gpa, init.minimal.args);
            defer init.gpa.free(original);
            try init.environ_map.put(one_shot.original_argv_env, original);
        }
    }
    const environment_names = init.environ_map.keys();
    const environment_values = init.environ_map.values();
    std.debug.assert(environment_names.len == environment_values.len);
    const environment = try init.gpa.alloc(runtime_bridge.EnvironmentEntry, environment_names.len);
    defer init.gpa.free(environment);
    for (environment, environment_names, environment_values) |*entry, name, value| {
        entry.* = .{ .name = .init(name), .value = .init(value) };
    }

    const context = runtime_bridge.Context{
        .command = .init(command),
        .arguments_ptr = if (argument_views.items.len == 0) null else argument_views.items.ptr,
        .arguments_len = argument_views.items.len,
        .environment_ptr = if (environment.len == 0) null else environment.ptr,
        .environment_len = environment.len,
    };
    switch (role) {
        .data, .standby, .storage => @import("server_main_stack.zig").reserveForReplay(),
        .standalone => if (!std.mem.eql(u8, command, "lite")) @import("server_main_stack.zig").reserveForReplay(),
        else => {},
    }
    const code = switch (role) {
        .cli => antfly_runtime_cli(&context),
        .data => antfly_runtime_data(&context),
        .standby => antfly_runtime_standby(&context),
        .inference => antfly_runtime_inference(&context),
        .metadata => antfly_runtime_metadata(&context),
        .storage => antfly_runtime_storage(&context),
        .serverless => antfly_runtime_serverless(&context),
        .standalone => if (std.mem.eql(u8, command, "lite"))
            antfly_runtime_lite(&context)
        else
            antfly_runtime_standalone(&context),
    };
    if (code != 0) std.process.exit(@intCast(code));
}

fn isStandaloneSubcommand(subcommand: []const u8) bool {
    const command = completion.findCommand(subcommand) orelse return false;
    return command.route == .standalone;
}

test "standalone selects the single-node runtime" {
    try std.testing.expect(isStandaloneSubcommand("standalone"));
    try std.testing.expect(!isStandaloneSubcommand("swarm"));
    try std.testing.expect(!isStandaloneSubcommand("data"));
}

fn runAntflyCloud(allocator: std.mem.Allocator, io: std.Io, args: *std.process.Args.Iterator) !u8 {
    var argv_list = std.ArrayListUnmanaged([]const u8).empty;
    defer argv_list.deinit(allocator);

    try argv_list.append(allocator, antfly_cloud_binary);
    while (args.next()) |arg| {
        try argv_list.append(allocator, arg);
    }

    return runAntflyCloudArgv(io, argv_list.items);
}

fn runAntflyCloudArgv(io: std.Io, argv: []const []const u8) !u8 {
    return runAntflyCloudArgvMaybeReport(io, argv, true);
}

fn runAntflyCloudArgvMaybeReport(io: std.Io, argv: []const []const u8, report_missing: bool) !u8 {
    var child = std.process.spawn(io, .{
        .argv = argv,
        .stdin = .inherit,
        .stdout = .inherit,
        .stderr = .inherit,
    }) catch |err| switch (err) {
        error.FileNotFound => {
            if (report_missing) printMissingAntflyCloud();
            return 127;
        },
        else => return err,
    };

    const term = try child.wait(io);
    return switch (term) {
        .exited => |code| code,
        else => 1,
    };
}

fn printMissingAntflyCloud() void {
    std.debug.print(
        \\{s} is not installed.
        \\
        \\The `antfly cloud` command delegates to the separate Antfly Cloud CLI.
        \\Install it with:
        \\
        \\  brew install antflydb/taps/antfly-cloud
        \\
        \\Then rerun this command.
        \\
    , .{antfly_cloud_binary});
}

fn runCompletion(io: std.Io, args: *std.process.Args.Iterator) !void {
    const shell_name = args.next() orelse {
        std.debug.print("usage: antfly completion <bash|zsh|fish>\n", .{});
        return error.InvalidArguments;
    };
    if (args.next() != null) return error.InvalidArguments;

    const shell = completion.Shell.parse(shell_name) catch {
        std.debug.print("unsupported shell: {s}; expected bash, zsh, or fish\n", .{shell_name});
        return error.InvalidArguments;
    };
    var buffer: [4096]u8 = undefined;
    var stdout_writer = std.Io.File.stdout().writer(io, &buffer);
    try completion.writeForBuild(shell, &stdout_writer.interface, local_inference);
    try stdout_writer.flush();
}

fn printUsage(argv0: []const u8) void {
    std.debug.print(
        \\usage: {s} <subcommand> [options]
        \\
        \\server subcommands:
        \\  data
        \\  metadata
        \\  standalone
        \\{s}  serverless
        \\  lite           Embedded Antfly Lite databases (*.aflite)
        \\  ha             Local hot-standby HA administration
        \\
        \\client subcommands:
        \\  table          Manage tables (create, drop, list, get)
        \\  index          Manage indexes (create, drop, list, get)
        \\  artifact       Manage generated artifact enrichments and reprocessing
        \\  query          Query data from a table
        \\  schema         Discover qualified tables, columns, indexes and field capabilities
        \\  capabilities   Discover the CLI contract without connecting to a server
        \\  sql            Execute a typed SQL statement
        \\  lookup         Look up a document by key
        \\  load           Bulk load data from NDJSON file
        \\  insert         Insert a single document
        \\  delete         Delete a single document
        \\  agents         Run AI agents (retrieval, query-builder)
        \\  backup         Back up tables; inspect local backup files
        \\  restore        Restore tables from backup, including Lite *.aflite input
        \\  sync           Stage a complete one-way Lite replacement
        \\  doctor         Validate storage manifests on an offline copy (read only)
        \\  storage        Manage table storage and recover vector blocks
        \\  sources        Configure source inference
        \\  secrets        Set an inference secret from stdin
        \\  generators     Manage named source generators
        \\  deciders       Manage named source deciders
        \\  connections    Manage provider connections (login, list, models, logout)
        \\  auth           Manage data-plane users, roles, permissions, row filters, and API keys
        \\  internal       Internal cluster management
        \\  cloud          Delegate to the separate Antfly Cloud CLI
        \\  completion     Generate shell completions (bash, zsh, fish)
        \\
        \\client global options (before command or before its local options):
        \\  --url <url>                  Server URL for client commands (overrides ANTFLY_URL)
        \\  --agent / --no-agent          Compact bounded JSON with completeness metadata
        \\  --fingerprint ordered|multiset     Compare complete received results (response-local)
        \\  --output auto|json|compact|table   Default: human tables; agent: compact envelope
        \\  --display-rows N              Display units (default 20; SQL --limit is admission)
        \\  --display-bytes N             Encoded output bytes (default 16384; minimum 1024)
        \\  --display-cell-bytes N        Maximum cell bytes (default 2048; whole row omitted)
        \\  --deadline-ms N               Cooperative server request deadline (maximum 1800000)
        \\  --max-scan-rows N              SQL execution work bound (independent of --limit)
        \\  --memory-bytes N / --spill-bytes N   Tighten SQL engine budgets
        \\  --progress                    Measured lifecycle events on stderr
        \\  ANTFLY_AGENT_MODE=1|0         Overrides piped agent-environment detection
        \\  Retrieve omitted read data with --output json; reconcile mutation receipts first.
        \\
    , .{ argv0, if (local_inference) "  inference\n" else "" });
}

fn printVersion() void {
    std.debug.print("antfly {s} (zig runtime)\n", .{build_info.version()});
}

test "main cmd compiles" {
    _ = main;
}

test "cloud shim argv starts with antfly-cloud and preserves args" {
    const allocator = std.testing.allocator;

    var argv_list = std.ArrayListUnmanaged([]const u8).empty;
    defer argv_list.deinit(allocator);

    try argv_list.append(allocator, antfly_cloud_binary);
    try argv_list.append(allocator, "status");
    try argv_list.append(allocator, "--json");

    try std.testing.expectEqualStrings("antfly-cloud", argv_list.items[0]);
    try std.testing.expectEqualStrings("status", argv_list.items[1]);
    try std.testing.expectEqualStrings("--json", argv_list.items[2]);
}

test "cloud shim reports missing antfly-cloud as 127" {
    const code = try runAntflyCloudArgvMaybeReport(std.testing.io, &.{"definitely-missing-antfly-cloud-for-test"}, false);
    try std.testing.expectEqual(@as(u8, 127), code);
}

test "cloud shim propagates child exit code" {
    const code = try runAntflyCloudArgv(std.testing.io, &.{ "/bin/sh", "-c", "exit 23" });
    try std.testing.expectEqual(@as(u8, 23), code);
}

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};
