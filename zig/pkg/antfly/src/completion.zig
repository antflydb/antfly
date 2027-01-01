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
const maintenance = @import("maintenance_commands.zig");

pub const Route = enum {
    cli,
    data,
    inference,
    metadata,
    storage,
    serverless,
    standalone,
    standby,
    cloud,
    completion,
    help,
    version,
};

pub const Command = struct {
    name: []const u8,
    description: []const u8,
    route: Route,
    subcommands: []const []const u8 = &.{},
    hidden: bool = false,
};

const backup_subcommands = [_][]const u8{ "inspect", "encrypt", "verify", "rewrap", "rekey", "manifest-statement", "verify-manifest" };
const table_subcommands = [_][]const u8{ "create", "drop", "list", "get" };
const index_subcommands = [_][]const u8{ "create", "drop", "list", "get", "wait", "maintenance" };
const standby_subcommands = [_][]const u8{ "status", "slot", "seed", "fence", "promote", "rejoin", "follow", "switchover", "stream", "commit", "artifact" };
const artifact_subcommands = [_][]const u8{ "list", "get", "put", "delete", "reprocess", "job", "maintenance" };
const agents_subcommands = [_][]const u8{ "retrieval", "query-builder" };
const connections_subcommands = [_][]const u8{ "login", "list", "models", "logout" };
const auth_subcommands = [_][]const u8{ "me", "users", "permissions", "roles", "row-filters", "subjects", "api-keys" };
const inference_subcommands = [_][]const u8{
    "run",      "embed",     "classify",   "generate",  "chat",
    "export",   "quantize",  "transcribe", "read",      "extract",
    "finetune", "list",      "pull",       "rm",        "prune",
    "convert",  "cuda-info", "rerank",     "decisions", "a4b-pack",
    "version",
};
const lite_subcommands = [_][]const u8{
    "init",           "status",  "info",   "batch",      "lookup",
    "scan",           "query",   "index",  "enrichment", "schema",
    "run-until-idle", "backup",  "export", "snapshot",   "restore",
    "import",         "promote", "check",  "compact",    "vacuum",
    "rewrap",         "rekey",
};
const serverless_subcommands = [_][]const u8{ "api", "query", "maintenance", "combined" };
const internal_subcommands = [_][]const u8{"metadata"};
const completion_subcommands = [_][]const u8{ "bash", "zsh", "fish" };

/// The command table is shared by top-level dispatch and completion rendering.
/// Adding a top-level command here therefore cannot silently leave packaged
/// completions behind.
pub const commands = [_]Command{
    .{ .name = "data", .description = "Run a data node", .route = .data },
    .{ .name = "metadata", .description = "Run a metadata node", .route = .metadata },
    .{ .name = "standalone", .description = "Run a standalone server", .route = .standalone },
    .{ .name = "inference", .description = "Manage the inference runtime", .route = .inference, .subcommands = &inference_subcommands },
    .{ .name = "serverless", .description = "Run serverless commands", .route = .serverless, .subcommands = &serverless_subcommands },
    .{ .name = "lite", .description = "Manage embedded Antfly Lite databases", .route = .standalone, .subcommands = &lite_subcommands },
    .{ .name = "standby", .description = "Manage hot-standby replication", .route = .standby, .subcommands = &standby_subcommands },
    .{ .name = "database", .description = "Manage databases", .route = .cli },
    .{ .name = "namespace", .description = "Manage namespaces", .route = .cli },
    .{ .name = "tablespace", .description = "Manage placement policies", .route = .cli },
    .{ .name = "table", .description = "Manage tables", .route = .cli, .subcommands = &table_subcommands },
    .{ .name = "index", .description = "Manage indexes", .route = .cli, .subcommands = &index_subcommands },
    .{ .name = "artifact", .description = "Manage generated artifacts", .route = .cli, .subcommands = &artifact_subcommands },
    .{ .name = "query", .description = "Query table data", .route = .cli },
    .{ .name = "schema", .description = "Discover qualified schema and field capabilities", .route = .cli },
    .{ .name = "capabilities", .description = "Discover the CLI agent contract", .route = .cli },
    .{ .name = "sql", .description = "Execute a typed SQL statement", .route = .cli },
    .{ .name = "lookup", .description = "Look up a document by key", .route = .cli },
    .{ .name = "load", .description = "Bulk-load NDJSON data", .route = .cli },
    .{ .name = "insert", .description = "Insert a document", .route = .cli },
    .{ .name = "delete", .description = "Delete a document", .route = .cli },
    .{ .name = "agents", .description = "Run AI agents", .route = .cli, .subcommands = &agents_subcommands },
    .{ .name = "backup", .description = "Back up tables and inspect backup files", .route = .cli, .subcommands = &backup_subcommands },
    .{ .name = "restore", .description = "Restore tables", .route = .cli },
    .{ .name = "sync", .description = "Stage a complete one-way Lite replacement", .route = .cli },
    .{ .name = "doctor", .description = "Validate offline storage manifests", .route = .storage },
    .{ .name = "storage", .description = "Manage table storage", .route = .storage, .subcommands = &.{ "migrate", "verify-lake-cache-key", "rewrap-lake-cache-key", "verify-artifacts", "verify-pgwire-spool", "provision-artifacts", "encrypt-artifacts", "rekey-artifacts", "rewrap-artifacts", "provision-pgwire-spool", "rewrap-pgwire-spool" } },
    .{ .name = "sources", .description = "Configure source inference", .route = .cli, .subcommands = &.{ "configure", "settings" } },
    .{ .name = "secrets", .description = "Manage source secrets", .route = .cli, .subcommands = &.{"set"} },
    .{ .name = "generators", .description = "Manage source generators", .route = .cli, .subcommands = &.{ "list", "create", "set", "delete" } },
    .{ .name = "deciders", .description = "Manage source deciders", .route = .cli, .subcommands = &.{ "list", "create", "set", "delete" } },
    .{ .name = "connections", .description = "Manage provider connections", .route = .cli, .subcommands = &connections_subcommands },
    .{ .name = "auth", .description = "Manage users and authorization", .route = .cli, .subcommands = &auth_subcommands },
    .{ .name = "internal", .description = "Run internal cluster commands", .route = .cli, .subcommands = &internal_subcommands },
    .{ .name = "cloud", .description = "Delegate to the Antfly Cloud CLI", .route = .cloud },
    .{ .name = "completion", .description = "Generate shell completion scripts", .route = .completion, .subcommands = &completion_subcommands },
    .{ .name = "help", .description = "Show command help", .route = .help },
    .{ .name = "version", .description = "Show the Antfly version", .route = .version },
};

pub fn findCommand(name: []const u8) ?Command {
    for (commands) |command| {
        if (std.mem.eql(u8, name, command.name)) return command;
    }
    return null;
}

pub const Shell = enum {
    bash,
    zsh,
    fish,

    pub fn parse(name: []const u8) !Shell {
        if (std.mem.eql(u8, name, "bash")) return .bash;
        if (std.mem.eql(u8, name, "zsh")) return .zsh;
        if (std.mem.eql(u8, name, "fish")) return .fish;
        return error.UnsupportedShell;
    }
};

pub fn write(shell: Shell, writer: *std.Io.Writer) !void {
    return writeForBuild(shell, writer, true);
}

pub fn writeForBuild(shell: Shell, writer: *std.Io.Writer, comptime local_inference: bool) !void {
    // Keep the route in findCommand so an explicit invocation gets a diagnostic.
    const available = comptime blk: {
        var list = commands;
        for (&list) |*command| {
            if (!local_inference and command.route == .inference) command.hidden = true;
        }
        break :blk list;
    };
    switch (shell) {
        .bash => try writeBash(writer, &available),
        .zsh => try writeZsh(writer, &available),
        .fish => try writeFish(writer, &available),
    }
}

fn writeCommandNames(writer: *std.Io.Writer, command_list: []const Command) !void {
    var written: usize = 0;
    for (command_list) |command| {
        if (command.hidden) continue;
        if (written != 0) try writer.writeByte(' ');
        try writer.writeAll(command.name);
        written += 1;
    }
}

fn writeSubcommandNames(writer: *std.Io.Writer, subcommands: []const []const u8) !void {
    for (subcommands, 0..) |subcommand, index| {
        if (index != 0) try writer.writeByte(' ');
        try writer.writeAll(subcommand);
    }
}

fn hasMaintenance(command: Command) bool {
    return std.mem.eql(u8, command.name, "index") or std.mem.eql(u8, command.name, "artifact");
}

fn writeMaintenanceActions(writer: *std.Io.Writer, command: Command, descriptions: bool) !void {
    for (maintenance.actions) |action| {
        if (std.mem.eql(u8, command.name, "artifact") and !action.artifact) continue;
        if (descriptions) {
            try writer.print("'{s}:{s}' ", .{ @tagName(action.action), action.text(if (std.mem.eql(u8, command.name, "artifact")) .artifact else .index) });
        } else {
            try writer.print("{s} ", .{@tagName(action.action)});
        }
    }
}

fn writeBash(writer: *std.Io.Writer, available: []const Command) !void {
    try writer.writeAll(
        \\# Generated by `antfly completion bash`; do not edit.
        \\_antfly() {
        \\  local cur
        \\  COMPREPLY=()
        \\  cur="${COMP_WORDS[COMP_CWORD]}"
        \\  if (( COMP_CWORD == 1 )); then
        \\    COMPREPLY=($(compgen -W "
    );
    try writeCommandNames(writer, available);
    try writer.writeAll(
        \\" -- "$cur"))
        \\    return
        \\  fi
        \\  case "${COMP_WORDS[1]}" in
    );
    try writer.writeByte('\n');
    for (available) |command| {
        if (command.hidden) continue;
        if (command.subcommands.len == 0) continue;
        if (hasMaintenance(command)) {
            try writer.print("    {s}) if [[ ${{COMP_WORDS[2]}} == maintenance ]]; then COMPREPLY=($(compgen -W \"", .{command.name});
            try writeMaintenanceActions(writer, command, false);
            try writer.writeAll("\" -- \"$cur\")); else COMPREPLY=($(compgen -W \"");
            try writeSubcommandNames(writer, command.subcommands);
            try writer.writeAll("\" -- \"$cur\")); fi ;;\n");
            continue;
        }
        try writer.print("    {s}) COMPREPLY=($(compgen -W \"", .{command.name});
        try writeSubcommandNames(writer, command.subcommands);
        try writer.writeAll("\" -- \"$cur\")) ;;\n");
    }
    try writer.writeAll(
        \\  esac
        \\}
        \\complete -F _antfly antfly
        \\
    );
}

fn writeZsh(writer: *std.Io.Writer, available: []const Command) !void {
    try writer.writeAll(
        \\#compdef antfly
        \\# Generated by `antfly completion zsh`; do not edit.
        \\
        \\_antfly() {
        \\  local -a commands subcommands
        \\  commands=(
    );
    try writer.writeByte('\n');
    for (available) |command| {
        if (command.hidden) continue;
        try writer.print("    '{s}:{s}'\n", .{ command.name, command.description });
    }
    try writer.writeAll(
        \\  )
        \\  if (( CURRENT == 2 )); then
        \\    _describe 'command' commands
        \\    return
        \\  fi
        \\
        \\  case "$words[2]" in
    );
    try writer.writeByte('\n');
    for (available) |command| {
        if (command.hidden) continue;
        if (command.subcommands.len == 0) continue;
        if (hasMaintenance(command)) {
            try writer.print("    {s}) if [[ $words[3] == maintenance ]]; then subcommands=(", .{command.name});
            try writeMaintenanceActions(writer, command, true);
            try writer.writeAll("); else subcommands=(");
            try writeSubcommandNames(writer, command.subcommands);
            try writer.writeAll("); fi ;;\n");
            continue;
        }
        try writer.print("    {s}) subcommands=(", .{command.name});
        try writeSubcommandNames(writer, command.subcommands);
        try writer.writeAll(") ;;\n");
    }
    try writer.writeAll(
        \\  esac
        \\  if (( ${#subcommands[@]} )); then
        \\    _describe 'subcommand' subcommands
        \\  fi
        \\}
        \\
        \\compdef _antfly antfly
        \\
    );
}

fn writeFish(writer: *std.Io.Writer, available: []const Command) !void {
    try writer.writeAll(
        \\# Generated by `antfly completion fish`; do not edit.
        \\complete -c antfly -f
        \\
    );
    for (available) |command| {
        if (command.hidden) continue;
        try writer.print("complete -c antfly -n '__fish_use_subcommand' -a '{s}' -d '{s}'\n", .{ command.name, command.description });
        if (command.subcommands.len == 0) continue;
        if (hasMaintenance(command)) {
            for (maintenance.actions) |action| {
                if (std.mem.eql(u8, command.name, "artifact") and !action.artifact) continue;
                try writer.print("complete -c antfly -n '__fish_seen_subcommand_from {s}; and __fish_seen_subcommand_from maintenance' -a '{s}' -d '{s}'\n", .{ command.name, @tagName(action.action), action.text(if (std.mem.eql(u8, command.name, "artifact")) .artifact else .index) });
            }
            try writer.print("complete -c antfly -n '__fish_seen_subcommand_from {s}; and not __fish_seen_subcommand_from maintenance' -a '", .{command.name});
        } else {
            try writer.print("complete -c antfly -n '__fish_seen_subcommand_from {s}' -a '", .{command.name});
        }
        try writeSubcommandNames(writer, command.subcommands);
        try writer.writeAll("'\n");
    }
}

test "command table drives routes and completion entries" {
    try std.testing.expect(findCommand("swarm") == null);
    try std.testing.expectEqual(Route.cli, findCommand("table").?.route);
    try std.testing.expectEqual(Route.storage, findCommand("doctor").?.route);
    try std.testing.expectEqual(Route.storage, findCommand("storage").?.route);
    try std.testing.expectEqualStrings("migrate", findCommand("storage").?.subcommands[0]);
    try std.testing.expectEqual(Route.completion, findCommand("completion").?.route);
    try std.testing.expectEqual(Route.standby, findCommand("standby").?.route);
    try std.testing.expect(!findCommand("standby").?.hidden);
    try std.testing.expect(findCommand("ha") == null);
    try std.testing.expect(findCommand("termite") == null);
}

test "completion output omits hidden commands" {
    inline for (std.meta.tags(Shell)) |shell| {
        var output: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer output.deinit();
        try write(shell, &output.writer);
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "__graph-metric-maintenance") == null);
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "__maintenance-worker") == null);
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "graph-metric-maintenance") == null);
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "standby") != null);
    }
}

test "remote-only completions omit local inference and keep remote connections" {
    inline for (std.meta.tags(Shell)) |shell| {
        var output: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer output.deinit();
        try writeForBuild(shell, &output.writer, false);
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "connections") != null);
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "rerank") == null);
        try std.testing.expect(std.mem.indexOf(u8, output.written(), "Manage the inference runtime") == null);
    }
}

test "zsh completion contains nested inference and completion commands" {
    var output: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer output.deinit();
    try write(.zsh, &output.writer);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "storage) subcommands=(migrate verify-lake-cache-key rewrap-lake-cache-key verify-artifacts") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "sources) subcommands=(configure settings)") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "inference) subcommands=(run embed classify") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "quant-kernel-codegen") == null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "completion) subcommands=(bash zsh fish)") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "else subcommands=(create drop list get wait maintenance)") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "standby) subcommands=(status slot seed fence promote rejoin follow switchover stream commit artifact)") != null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "'standby:Manage hot-standby replication'") != null);
}

test "inference completion lists the shipped commands and no development commands" {
    const has = struct {
        fn has(name: []const u8) bool {
            for (inference_subcommands) |command| if (std.mem.eql(u8, command, name)) return true;
            return false;
        }
    }.has;
    try std.testing.expect(has("rm"));
    try std.testing.expect(has("prune"));
    // Development commands live in antfly-inference-dev; smoke was removed.
    for ([_][]const u8{ "compare", "compile-artifact", "run-artifact", "metal-info", "quant-kernel-codegen", "bench-cuda", "inspect", "smoke" }) |name|
        try std.testing.expect(!has(name));
}

test "zsh completion omits the removed ha command" {
    var output: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer output.deinit();
    try write(.zsh, &output.writer);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "'ha:") == null);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "ha) subcommands=(") == null);
}

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};
