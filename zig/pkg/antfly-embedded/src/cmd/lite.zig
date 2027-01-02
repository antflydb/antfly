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
const antfly = @import("../lite_cli_root.zig");
const antfly_client = @import("antfly-client");
const cli = @import("cli/io.zig");
const httpx = @import("httpx");
const kernel_owner_abi = @import("kernel_owner_abi");
const local_query_client = @import("local_query_client");
const fs_paths = antfly.common.fs_paths;

const Allocator = std.mem.Allocator;
const max_json_file_bytes: usize = 64 * 1024 * 1024;

const db_mod = antfly.db;
const db_types = db_mod.types;
const batch_api = antfly.public_api.batch;
const query_api = antfly.public_api.query;
const backup_files = @import("../common/backup_files.zig");
const maintenance = @import("../storage/maintenance.zig");
const backup_encryption = @import("../storage/encrypted_backup.zig");
const Keyring = @import("../common/secret_keyring.zig").Keyring;
const backup_codec = antfly.backup_codec;
const portable_backup = antfly.portable_backup;
const lite_paths = antfly.lite.paths;
const lite_restore_staging = @import("antfly_source_root").antfly_sources.lite_restore_staging;
const FileKeyProvider = antfly.lite.native.FileKeyProvider;
const LiteDb = antfly.lite.connection.Connection;
const full_text_index_defaults = @import("../common/full_text_index_defaults.zig");

const CompactReport = struct {
    compacted: bool,
    vacuum: antfly.lite.backend.VacuumReport,
};

const ParsedLookupRequest = struct {
    fields: ?[]const []const u8 = null,
};

const max_afb_file_bytes: usize = 16 * 1024 * 1024 * 1024;

const OwnedLookupRequest = struct {
    fields: [][]const u8 = &.{},
    lookup_opts: db_types.LookupOptions = .{},

    pub fn deinit(self: *OwnedLookupRequest, alloc: Allocator) void {
        freeFieldList(alloc, self.fields);
        self.* = undefined;
    }
};

const ParsedScanRequest = struct {
    from: ?[]const u8 = null,
    to: ?[]const u8 = null,
    inclusive_from: ?bool = null,
    exclusive_to: ?bool = null,
    include_documents: ?bool = null,
    fields: ?[]const []const u8 = null,
    limit: ?u32 = null,
};

const OwnedScanRequest = struct {
    from: []const u8 = "",
    to: []const u8 = "",
    fields: [][]const u8 = &.{},
    scan_opts: db_types.ScanOptions = .{},

    pub fn deinit(self: *OwnedScanRequest, alloc: Allocator) void {
        if (self.from.len > 0) alloc.free(self.from);
        if (self.to.len > 0) alloc.free(self.to);
        freeFieldList(alloc, self.fields);
        self.* = undefined;
    }
};

pub fn runFromIterator(init: std.process.Init, argv0: []const u8, args: *std.process.Args.Iterator) !void {
    var subcommand: []const u8 = args.next() orelse {
        printUsage(argv0);
        return error.InvalidArguments;
    };

    var keyring: ?Keyring = null;
    if (std.mem.eql(u8, subcommand, "--file-keyring")) {
        keyring = .{ .alloc = init.gpa, .io = init.io, .path = try nextRequiredArg(args) };
        subcommand = try nextRequiredArg(args);
    }
    if (std.mem.eql(u8, subcommand, "--help") or std.mem.eql(u8, subcommand, "-h") or std.mem.eql(u8, subcommand, "help")) {
        printUsage(argv0);
        return;
    }

    return try dispatchSubcommand(if (keyring) |*ring| ring else null, init, argv0, subcommand, args);
}

fn dispatchSubcommand(file_ring: ?*Keyring, init: std.process.Init, argv0: []const u8, subcommand: []const u8, args: *std.process.Args.Iterator) !void {
    const file_key = if (file_ring) |ring| ring.provider() else null;
    const allocator = init.gpa;
    const io = init.io;
    if (std.mem.eql(u8, subcommand, "init")) return try initLite(file_key, allocator, io, args);
    if (isStatusSubcommand(subcommand)) return try status(file_key, allocator, io, args);
    if (std.mem.eql(u8, subcommand, "batch")) return try batch(file_key, allocator, io, args);
    if (std.mem.eql(u8, subcommand, "lookup")) return try lookup(file_key, allocator, io, args);
    if (std.mem.eql(u8, subcommand, "scan")) return try scan(file_key, allocator, io, args);
    if (std.mem.eql(u8, subcommand, "query")) return try query(file_key, allocator, io, args);
    if (std.mem.eql(u8, subcommand, "index")) return try indexCommand(file_key, allocator, io, args);
    if (std.mem.eql(u8, subcommand, "enrichment")) return try enrichmentCommand(file_key, allocator, io, args);
    if (std.mem.eql(u8, subcommand, "schema")) return try schemaCommand(file_key, allocator, io, args);
    if (std.mem.eql(u8, subcommand, "run-until-idle")) return try runUntilIdle(file_key, allocator, io, args);
    if (std.mem.eql(u8, subcommand, "backup") or std.mem.eql(u8, subcommand, "export")) return try backupWithFileKey(file_ring, allocator, io, args);
    inline for (std.meta.tags(antfly.lite.native.FileKeyRotation)) |mode| {
        if (std.mem.eql(u8, subcommand, @tagName(mode))) return rotateFileKey(file_key, allocator, io, args, mode);
    }
    if (std.mem.eql(u8, subcommand, "snapshot")) return try snapshot(file_key, allocator, io, args);
    if (std.mem.eql(u8, subcommand, "restore")) return try restoreWithFileKey(file_key, allocator, io, args);
    if (std.mem.eql(u8, subcommand, "import")) return try importBackup(file_key, allocator, io, args);
    if (std.mem.eql(u8, subcommand, "promote")) return try promote(file_key, allocator, io, args);
    if (std.mem.eql(u8, subcommand, "check")) return try check(file_key, allocator, io, args);
    if (std.mem.eql(u8, subcommand, "compact")) return try compact(file_key, allocator, io, args);
    if (std.mem.eql(u8, subcommand, "vacuum")) return try vacuum(file_key, allocator, io, args);

    std.debug.print("unknown lite subcommand: {s}\n", .{subcommand});
    printUsage(argv0);
    return error.InvalidArguments;
}

fn isStatusSubcommand(subcommand: []const u8) bool {
    return std.mem.eql(u8, subcommand, "status") or std.mem.eql(u8, subcommand, "info");
}

fn parseFileCipher(value: []const u8) !antfly.lite.native.FileCipherSuite {
    if (std.mem.eql(u8, value, "aes256-gcm")) return .aes256_gcm;
    return error.InvalidArguments;
}

fn initLite(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);
    var cipher: ?antfly.lite.native.FileCipherSuite = null;
    if (args.next()) |arg| {
        if (!std.mem.eql(u8, arg, "--cipher")) return error.UnknownArgument;
        cipher = try parseFileCipher(try nextRequiredArg(args));
        if (file_key == null) return error.LiteFileKeyRequired;
    }
    requireNoMoreArgs(args);
    if (initTargetExists(io, path)) {
        cli.fatal("database already exists: {s}", .{path});
    }

    var lite = try LiteDb.createWithOptions(allocator, path, true, .{ .file_key_provider = file_key, .file_cipher = cipher });
    defer lite.close();

    cli.writeStdout(io, "{\"format\":\"aflite\",\"path\":");
    try writeJsonString(allocator, io, path);
    cli.writeStdout(io, "}\n");
}

fn status(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);
    requireNoMoreArgs(args);

    var lite = try LiteDb.openWithOptions(allocator, path, .status_only, .{ .file_key_provider = file_key });
    defer lite.close();

    const json = try statusJson(allocator, &lite, .native);
    defer allocator.free(json);
    writeJsonLine(io, json);
}

fn openEmbeddedDataSurface(file_key: ?FileKeyProvider, allocator: Allocator, path: []const u8, mode: db_mod.OpenOptions.OpenMode) !LiteDb {
    var lite = try LiteDb.openWithOptions(allocator, path, mode, .{ .file_key_provider = file_key });
    errdefer lite.close();
    if (try lite.backend.isStandaloneArtifact() and !lite.backend.hasStandaloneRootAdoption()) {
        std.debug.print("error: this Lite artifact contains standalone table namespaces; use antfly standalone --storage-engine lite --storage-path <db.aflite> and the /db/v1 API\n", .{});
        return error.StandaloneLiteRequiresApi;
    }
    return lite;
}

fn batch(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);
    const file_path = parseFileFlag(args);

    const body = try cli.readFileAlloc(io, allocator, file_path, max_json_file_bytes);
    defer allocator.free(body);

    var lite = try openEmbeddedDataSurface(file_key, allocator, path, .writer);
    defer lite.close();

    const json = try batchJson(allocator, &lite.db, body);
    defer allocator.free(json);
    writeJsonLine(io, json);
}

fn lookup(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);

    var key: ?[]const u8 = null;
    var file_path: ?[]const u8 = null;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--key") or std.mem.eql(u8, arg, "-k")) {
            key = args.next();
        } else if (std.mem.eql(u8, arg, "--file") or std.mem.eql(u8, arg, "-f")) {
            file_path = args.next();
        } else if (std.mem.eql(u8, arg, "--readonly")) {
            // Lookup always uses a query-readonly handle; accept the flag so
            // scripts can spell the mode explicitly.
        } else if (!std.mem.startsWith(u8, arg, "-") and key == null) {
            key = arg;
        } else {
            cli.fatal("unknown lookup argument: {s}", .{arg});
        }
    }

    const resolved_key = key orelse cli.fatal("--key is required", .{});
    const body = if (file_path) |request_path|
        try cli.readFileAlloc(io, allocator, request_path, max_json_file_bytes)
    else
        try allocator.dupe(u8, "");
    defer allocator.free(body);

    var lite = try openEmbeddedDataSurface(file_key, allocator, path, .query_readonly);
    defer lite.close();

    const json = try lookupJson(allocator, &lite.db, resolved_key, body);
    defer allocator.free(json);
    writeJsonLine(io, json);
}

fn scan(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);
    const file_path = parseReadFileFlag(args);

    const body = try cli.readFileAlloc(io, allocator, file_path, max_json_file_bytes);
    defer allocator.free(body);

    var lite = try openEmbeddedDataSurface(file_key, allocator, path, .query_readonly);
    defer lite.close();

    const json = try scanJson(allocator, &lite.db, body);
    defer allocator.free(json);
    writeJsonLine(io, json);
}

fn query(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);
    const file_path = parseReadFileFlag(args);

    const body = try cli.readFileAlloc(io, allocator, file_path, max_json_file_bytes);
    defer allocator.free(body);

    var lite = try openEmbeddedDataSurface(file_key, allocator, path, .query_readonly);
    defer lite.close();

    const json = try searchJson(allocator, &lite.db, body);
    defer allocator.free(json);
    writeJsonLine(io, json);
}

fn indexCommand(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const action = args.next() orelse cli.fatal("index subcommand is required", .{});
    if (std.mem.eql(u8, action, "list")) return try indexList(file_key, allocator, io, args);
    if (std.mem.eql(u8, action, "create")) return try indexCreate(file_key, allocator, io, args);
    if (std.mem.eql(u8, action, "drop")) return try indexDrop(file_key, allocator, io, args);
    cli.fatal("unknown index subcommand: {s}", .{action});
}

fn indexList(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);
    requireNoMoreArgs(args);

    var lite = try openEmbeddedDataSurface(file_key, allocator, path, .status_only);
    defer lite.close();

    const configs = try lite.db.listIndexes(allocator);
    defer db_types.freeIndexConfigs(allocator, configs);
    const public_configs = try db_types.publicIndexConfigsAlloc(allocator, configs);
    defer allocator.free(public_configs);
    const json = try std.json.Stringify.valueAlloc(allocator, public_configs, .{});
    defer allocator.free(json);
    writeJsonLine(io, json);
}

fn indexCreate(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);
    var config_path: ?[]const u8 = null;
    var deferred = false;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--file") or std.mem.eql(u8, arg, "-f")) {
            config_path = args.next() orelse cli.fatal("--file requires a path", .{});
        } else if (std.mem.eql(u8, arg, "--deferred")) {
            deferred = true;
        } else {
            cli.fatal("unknown argument: {s}", .{arg});
        }
    }
    const file_path = config_path orelse cli.fatal("--file is required", .{});

    const body = try cli.readFileAlloc(io, allocator, file_path, max_json_file_bytes);
    defer allocator.free(body);

    var parsed = try record_reader.parseFromSlice(db_types.IndexConfig, allocator, body, .{
        .ignore_unknown_fields = true,
    });
    defer parsed.deinit();
    parsed.value.coverage_generation = 0;

    var lite = try openEmbeddedDataSurface(file_key, allocator, path, .writer);
    defer lite.close();
    try ensureOfflineRootOnlyOperationSupported(&lite);

    const json = if (deferred) result: {
        const repair = try lite.db.admitManagedIndex(parsed.value);
        break :result try std.json.Stringify.valueAlloc(allocator, .{
            .created = true,
            .name = parsed.value.name,
            .pending = repair != null,
        }, .{});
    } else result: {
        try lite.db.addIndex(parsed.value);
        break :result try mutationJson(allocator, "created", parsed.value.name, true);
    };
    defer allocator.free(json);
    writeJsonLine(io, json);
}

fn indexDrop(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);
    const name = parseNameFlag(args, "--index");

    var lite = try openEmbeddedDataSurface(file_key, allocator, path, .writer);
    defer lite.close();
    try ensureOfflineRootOnlyOperationSupported(&lite);

    const removed = try lite.db.deleteIndex(name);
    const json = try mutationJson(allocator, "removed", name, removed);
    defer allocator.free(json);
    writeJsonLine(io, json);
}

fn enrichmentCommand(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const action = args.next() orelse cli.fatal("enrichment subcommand is required", .{});
    if (std.mem.eql(u8, action, "list")) return try enrichmentList(file_key, allocator, io, args);
    if (std.mem.eql(u8, action, "create")) return try enrichmentCreate(file_key, allocator, io, args);
    if (std.mem.eql(u8, action, "drop")) return try enrichmentDrop(file_key, allocator, io, args);
    cli.fatal("unknown enrichment subcommand: {s}", .{action});
}

fn enrichmentList(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);
    requireNoMoreArgs(args);

    var lite = try openEmbeddedDataSurface(file_key, allocator, path, .status_only);
    defer lite.close();

    const configs = try lite.db.listEnrichments(allocator);
    defer db_types.freeEnrichmentConfigs(allocator, configs);
    const json = try std.json.Stringify.valueAlloc(allocator, configs, .{});
    defer allocator.free(json);
    writeJsonLine(io, json);
}

fn enrichmentCreate(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);
    const file_path = parseFileFlag(args);

    const body = try cli.readFileAlloc(io, allocator, file_path, max_json_file_bytes);
    defer allocator.free(body);

    var parsed = try record_reader.parseFromSlice(db_types.EnrichmentConfig, allocator, body, .{
        .ignore_unknown_fields = true,
    });
    defer parsed.deinit();

    var lite = try openEmbeddedDataSurface(file_key, allocator, path, .writer);
    defer lite.close();
    try ensureOfflineRootOnlyOperationSupported(&lite);

    try lite.db.addEnrichment(parsed.value);
    const json = try mutationJson(allocator, "created", parsed.value.name, true);
    defer allocator.free(json);
    writeJsonLine(io, json);
}

fn enrichmentDrop(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);

    var kind: ?db_types.EnrichmentKind = null;
    var name: ?[]const u8 = null;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--kind")) {
            kind = parseEnrichmentKind(args.next() orelse cli.fatal("--kind requires a value", .{}));
        } else if (std.mem.eql(u8, arg, "--name")) {
            name = args.next();
        } else {
            cli.fatal("unknown enrichment drop argument: {s}", .{arg});
        }
    }

    const resolved_kind = kind orelse cli.fatal("--kind is required", .{});
    const resolved_name = name orelse cli.fatal("--name is required", .{});

    var lite = try openEmbeddedDataSurface(file_key, allocator, path, .writer);
    defer lite.close();
    try ensureOfflineRootOnlyOperationSupported(&lite);

    const removed = try lite.db.deleteEnrichment(resolved_kind, resolved_name);
    const json = try mutationJson(allocator, "removed", resolved_name, removed);
    defer allocator.free(json);
    writeJsonLine(io, json);
}

fn schemaCommand(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const action = args.next() orelse cli.fatal("schema subcommand is required", .{});
    if (std.mem.eql(u8, action, "get")) return try schemaGet(file_key, allocator, io, args);
    if (std.mem.eql(u8, action, "set")) return try schemaSet(file_key, allocator, io, args);
    cli.fatal("unknown schema subcommand: {s}", .{action});
}

fn schemaGet(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);
    requireNoMoreArgs(args);

    var lite = try openEmbeddedDataSurface(file_key, allocator, path, .status_only);
    defer lite.close();

    const schema_json = try lite.db.getSchemaJson(allocator);
    if (schema_json) |json| {
        defer allocator.free(json);
        writeJsonLine(io, json);
    } else {
        writeJsonLine(io, "null");
    }
}

fn schemaSet(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);
    const file_path = parseFileFlag(args);

    const body = try cli.readFileAlloc(io, allocator, file_path, max_json_file_bytes);
    defer allocator.free(body);

    var lite = try openEmbeddedDataSurface(file_key, allocator, path, .writer);
    defer lite.close();
    try ensureOfflineRootOnlyOperationSupported(&lite);

    try lite.db.setSchemaJson(allocator, body);
    writeJsonLine(io, "{\"updated\":true}");
}

fn runUntilIdle(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);
    requireNoMoreArgs(args);

    var lite = try openEmbeddedDataSurface(file_key, allocator, path, .writer);
    defer lite.close();

    try lite.db.maintenanceDriver().runUntilIdle();
    const json = try std.json.Stringify.valueAlloc(allocator, lite.db.maintenanceDriver().pendingWorkStats(), .{});
    defer allocator.free(json);
    writeJsonLine(io, json);
}

pub fn backup(allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    return backupWithFileKey(null, allocator, io, args);
}

fn backupWithFileKey(file_ring: ?*Keyring, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const file_key = if (file_ring) |ring| ring.provider() else null;
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);
    const options = try parseArchiveOptions(args, .backup);
    const budget = try backup_files.LocalBudget.init(io, options.deadline_ms);
    const out_path = options.path;
    if (options.keyring == null and (options.cipher != null or std.mem.endsWith(u8, out_path, ".afe"))) return error.BackupKeyRequired;
    if (options.keyring != null) {
        if (!std.mem.endsWith(u8, out_path, ".afe")) return error.InvalidArguments;
    } else try requireAfbPath(out_path);
    const inputs = [_]?[]const u8{ path, if (file_ring) |ring| ring.path else null };

    try budget.check();
    var lite = try LiteDb.openWithOptions(allocator, path, .query_readonly, .{ .file_key_provider = file_key });
    defer lite.close();
    try budget.check();
    ensureOfflinePortableBackupSupported(&lite) catch |err| {
        std.debug.print("error: standalone Lite databases must use the authenticated /db/v1 backup API; use 'antfly lite snapshot' for a complete physical copy\n", .{});
        return err;
    };

    if (options.keyring) |keyring_path| {
        var buffer: [8192]u8 = undefined;
        const selected = try backup_files.keyringStat(io, keyring_path);
        var keyring: Keyring = .{ .alloc = allocator, .io = io, .path = keyring_path };
        const cipher: ?backup_encryption.Cipher = if (options.cipher) |requested| switch (requested) {
            .aes256_gcm => .aes256_gcm,
        } else null;
        var archive: backup_files.ArchiveOutput = undefined;
        const writer = try archive.begin(allocator, io, out_path, .{ .sealed = .{ .provider = keyring.provider(), .cipher = cipher } }, &buffer, .{ .cancellation = budget.token() });
        defer archive.deinit();
        try exportSingleTableArchive(allocator, &lite, writer, budget.token());
        try budget.check();
        try backup_files.verifySourcePath(io, keyring_path, selected);
        _ = try archive.commit();
        cli.writeStdout(io, "{\"format\":\"afe\",\"path\":");
    } else {
        var buffer: [8192]u8 = undefined;
        var archive: backup_files.ArchiveOutput = undefined;
        const writer = try archive.begin(allocator, io, out_path, .{ .replace_plaintext = .{
            .inputs = &inputs,
            .make_path = true,
            .validate = validateLiteExport,
        } }, &buffer, .{ .cancellation = budget.token() });
        defer archive.deinit();
        var limited = lite_restore_staging.LimitedWriter.init(writer, lite_restore_staging.max_afb_file_bytes);
        exportSingleTableArchive(allocator, &lite, &limited.interface, budget.token()) catch |err| {
            if (limited.exceeded) return error.BackupExpansionLimitExceeded;
            return err;
        };
        _ = try archive.commit();
        cli.writeStdout(io, "{\"format\":\"afb\",\"path\":");
    }
    try writeJsonString(allocator, io, out_path);
    cli.writeStdout(io, "}\n");
}

fn validateLiteExport(allocator: Allocator, io: std.Io, file: std.Io.File, cancellation: @import("antfly_cancellation").CancellationToken) !void {
    try portable_backup.validatePortableFileWithLimits(allocator, io, file, .{
        .max_input_bytes = lite_restore_staging.max_afb_file_bytes,
        .cancellation = cancellation,
    });
}

fn exportSingleTableArchive(allocator: Allocator, lite: *LiteDb, writer: *std.Io.Writer, cancellation: @import("antfly_cancellation").CancellationToken) !void {
    try cancellation.check();
    portable_backup.exportPortableToWriterWithOptions(allocator, lite.db.core.store, writer, .{ .require_single_embedded_table = true, .cancellation = cancellation }) catch |err| {
        if (err == error.UnsupportedEmbeddedLiteTables)
            std.debug.print("error: this Lite database contains named tables. Use 'antfly lite snapshot' to copy the complete database, or export all tables through the embedded database backup API.\n", .{});
        return err;
    };
}

fn ensureOfflinePortableBackupSupported(lite: *const LiteDb) !void {
    if (lite.backend.hasStandaloneRootAdoption() or try lite.backend.isStandaloneArtifact()) {
        return error.StandaloneLitePortableBackupRequiresApi;
    }
}

fn ensureOfflineRootOnlyOperationSupported(lite: *const LiteDb) !void {
    try lite.backend.requireEmbeddedCatalogOwnership();
}

const SnapshotOptions = struct {
    out_path: []const u8,
    replace: bool = false,
    deadline_ms: ?u64 = null,
    max_copy_bytes: ?u64 = null,
};

fn parseLocalDeadline(args: *std.process.Args.Iterator, deadline_ms: *?u64) !void {
    if (deadline_ms.* != null) return error.DuplicateArgument;
    deadline_ms.* = try backup_files.LocalBudget.parseMillis(try nextRequiredArg(args));
}

fn parseCopyLimit(args: *std.process.Args.Iterator, limit: *?u64) !void {
    if (limit.* != null) return error.DuplicateArgument;
    const bytes = try nextRequiredArg(args);
    if (bytes.len == 0 or std.mem.indexOfNone(u8, bytes, "0123456789") != null) return error.InvalidArguments;
    const value = std.fmt.parseUnsigned(u64, bytes, 10) catch return error.InvalidArguments;
    if (value == 0) return error.InvalidArguments;
    limit.* = value;
}

fn snapshot(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);
    try snapshotStableAflite(file_key, allocator, io, path, try parseSnapshotOptions(args));
}

fn parseSnapshotOptions(args: *std.process.Args.Iterator) !SnapshotOptions {
    var out_path: ?[]const u8 = null;
    var replace = false;
    var deadline_ms: ?u64 = null;
    var max_copy_bytes: ?u64 = null;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--out") or std.mem.eql(u8, arg, "-o")) {
            out_path = args.next();
        } else if (std.mem.eql(u8, arg, "--replace")) {
            replace = true;
        } else if (std.mem.eql(u8, arg, "--deadline-ms")) {
            try parseLocalDeadline(args, &deadline_ms);
        } else if (std.mem.eql(u8, arg, "--max-copy-bytes")) {
            try parseCopyLimit(args, &max_copy_bytes);
        } else {
            cli.fatal("unknown snapshot argument: {s}", .{arg});
        }
    }
    return .{
        .out_path = out_path orelse cli.fatal("--out is required", .{}),
        .replace = replace,
        .deadline_ms = deadline_ms,
        .max_copy_bytes = max_copy_bytes,
    };
}

fn snapshotStableAflite(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, path: []const u8, opts: SnapshotOptions) !void {
    const budget = try backup_files.LocalBudget.init(io, opts.deadline_ms);
    const report = try copyStableAfliteWithKeys(allocator, io, path, opts.out_path, opts.replace, .{ .existing_file_provider = file_key }, opts.max_copy_bytes, &budget);
    const json = try std.json.Stringify.valueAlloc(allocator, report, .{});
    defer allocator.free(json);
    writeJsonLine(io, json);
}

fn rotateFileKey(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator, mode: antfly.lite.native.FileKeyRotation) !void {
    if (mode == .encrypt) {
        if (file_key != null) return error.InvalidArguments;
    } else if (file_key == null) return error.LiteFileKeyRequired;
    const path = try nextRequiredArg(args);
    var out_path: ?[]const u8 = null;
    var keyring_path: ?[]const u8 = null;
    var cipher: ?antfly.lite.native.FileCipherSuite = null;
    var deadline_ms: ?u64 = null;
    var max_copy_bytes: ?u64 = null;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--deadline-ms")) {
            try parseLocalDeadline(args, &deadline_ms);
            continue;
        }
        if (std.mem.eql(u8, arg, "--max-copy-bytes")) {
            try parseCopyLimit(args, &max_copy_bytes);
            continue;
        }
        if (std.mem.eql(u8, arg, "--cipher")) {
            if (mode == .rewrap) return error.InvalidArguments;
            if (cipher != null) return error.DuplicateArgument;
            cipher = try parseFileCipher(try nextRequiredArg(args));
            continue;
        }
        const field = if (std.mem.eql(u8, arg, "--out") or std.mem.eql(u8, arg, "-o"))
            &out_path
        else if (std.mem.eql(u8, arg, "--new-keyring"))
            &keyring_path
        else
            return error.UnknownArgument;
        if (field.* != null) return error.DuplicateArgument;
        field.* = try nextRequiredArg(args);
    }
    const destination = out_path orelse return error.MissingArgument;
    try requireAflitePath(path);
    try requireAflitePath(destination);
    var ring = Keyring{ .alloc = allocator, .io = io, .path = keyring_path orelse return error.MissingArgument };
    const budget = try backup_files.LocalBudget.init(io, deadline_ms);
    try budget.check();
    if (std.mem.eql(u8, path, destination) or try pathsReferToSameExistingFile(allocator, io, path, destination)) return error.InvalidArguments;
    if (pathExists(io, destination)) return error.PathAlreadyExists;
    var target_lock = try antfly.lite.native.lockWriterPathWithIo(allocator, io, destination);
    defer target_lock.close();
    if (pathExists(io, destination)) return error.PathAlreadyExists;

    // Bind the selected recipient across wrapping and the independent cold
    // reopen. The native writer checks the issued header with its mounted key.
    try budget.check();
    const keyring_stat = try backup_files.keyringStat(io, ring.path);
    const recipient = try ring.activeIdAlloc(allocator);
    defer allocator.free(recipient);
    ring.wrapping_key_id = recipient;
    try budget.check();
    const staged = try lite_restore_staging.PrivateRestoreFile.create(allocator, io, destination);
    defer staged.deinit(allocator, io);
    const report = try copyStableAfliteWithKeys(allocator, io, path, staged.path, false, .{
        .existing_file_provider = file_key,
        .rotation = .{ .mode = mode, .provider = ring.provider(), .cipher = cipher },
    }, max_copy_bytes, &budget);
    try budget.check();
    try verifyClosedRestore(allocator, io, staged.path, ring.provider(), report.checkpoint_sequence, null, recipient);
    const json = try std.json.Stringify.valueAlloc(allocator, report, .{});
    defer allocator.free(json);
    try backup_files.verifySourcePath(io, ring.path, keyring_stat);
    try budget.check();
    try std.Io.Dir.cwd().renamePreserve(staged.path, .cwd(), destination, io);
    try confirmRestorePublicationDurability(io, destination);
    writeJsonLine(io, json);
}

fn copyStableAfliteWithKeys(allocator: Allocator, io: std.Io, path: []const u8, out_path: []const u8, replace: bool, keys: antfly.lite.native.SnapshotKeyOptions, max_copy_bytes: ?u64, budget: *const backup_files.LocalBudget) !antfly.lite.backend.StableSnapshotReport {
    try requireAflitePath(path);
    try requireAflitePath(out_path);
    try budget.check();
    if (std.mem.eql(u8, path, out_path) or try pathsReferToSameExistingFile(allocator, io, path, out_path)) {
        std.debug.print("error: source and output snapshot paths must be different: {s}\n", .{path});
        return error.InvalidArguments;
    }
    if (pathExists(io, out_path) and !replace) {
        if (keys.rotation != null) return error.PathAlreadyExists;
        cli.fatal("output snapshot already exists; pass --replace to overwrite: {s}", .{out_path});
    }

    try budget.check();
    var backend = try antfly.lite.backend.Handle.open(allocator, path, .{ .read_only = true, .file_key_provider = keys.existing_file_provider });
    defer backend.deinit();
    const cancel: maintenance.CancelToken = .{ .parent = budget.token() };
    // The native copy makes the last check before its atomic publication.
    // Never turn an already published snapshot into a retryable timeout.
    return backend.copyStableSnapshotWithLimits(out_path, replace, keys, max_copy_bytes orelse std.math.maxInt(u64), &cancel) catch |err| switch (err) {
        error.QueryCandidateBudgetExceeded => error.LiteStorageBudgetExceeded,
        else => err,
    };
}

pub fn restore(allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    return restoreWithFileKey(null, allocator, io, args);
}

fn restoreWithFileKey(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const source_path = args.next() orelse cli.fatal("backup path is required", .{});
    const options = try parseArchiveOptions(args, .restore);
    const protection = try options.restoreProtection(io, file_key);
    try restoreFromSourceFile(protection, allocator, io, source_path, options.path, options.replace);
}

fn importBackup(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);
    const options = try parseArchiveOptions(args, .import);
    const protection = try options.restoreProtection(io, file_key);
    importFromSourceFile(protection, allocator, io, options.path, path, options.replace) catch |err| switch (err) {
        error.AfliteImportRequiresReplace => cli.fatal("importing a .aflite snapshot over an existing target requires --replace", .{}),
        error.LiteImportTargetNotEmpty => cli.fatal("target database is not empty; pass --replace to replace it: {s}", .{path}),
        else => return err,
    };
}

const RestoreProtection = struct {
    source_sha256: ?[32]u8 = null,
    file_key: ?FileKeyProvider = null,
    archive_keyring: ?[]const u8 = null,
    cipher: ?antfly.lite.native.FileCipherSuite = null,
    budget: ?backup_files.LocalBudget = null,
    max_copy_bytes: ?u64 = null,
};

fn importFromSourceFile(
    protection: RestoreProtection,
    allocator: Allocator,
    io: std.Io,
    source_path: []const u8,
    target_path: []const u8,
    replace: bool,
) !void {
    try requireRestoreArchive(source_path, protection);
    try requireAflitePath(target_path);
    if (!replace and pathExists(io, target_path)) {
        if (protection.archive_keyring == null and !std.mem.endsWith(u8, source_path, ".afb")) {
            return error.AfliteImportRequiresReplace;
        }
        try importPortableIntoExistingLite(protection, allocator, io, source_path, target_path);
        return;
    }
    try restoreFromSourceFile(protection, allocator, io, source_path, target_path, replace);
}

fn importPortableIntoExistingLite(
    protection: RestoreProtection,
    allocator: Allocator,
    io: std.Io,
    source_path: []const u8,
    target_path: []const u8,
) !void {
    if (protection.budget) |budget| try budget.check();
    if (protection.archive_keyring == null) try requireAfbPath(source_path);
    try requireAflitePath(target_path);
    if (try pathsReferToSameExistingFile(allocator, io, source_path, target_path)) {
        std.debug.print("error: source and target database paths must be different: {s}\n", .{source_path});
        return error.InvalidArguments;
    }

    var target_lock = try antfly.lite.native.lockWriterPath(allocator, target_path);
    defer target_lock.close();

    {
        if (protection.budget) |budget| try budget.check();
        var lite = try LiteDb.openWithOptions(allocator, target_path, .status_only, .{ .file_key_provider = protection.file_key });
        defer lite.close();
        try ensureOfflineRootOnlyOperationSupported(&lite);
        // Offline publication renames the staged file directly, bypassing the
        // live-handle generation guard. The target writer lock stays held from
        // this check through publication so secret state cannot be lost.
        if (try lite.backend.native_docstore.?.file.hasSecretState()) {
            return error.LiteImportTargetNotEmpty;
        }
        if (!(try lite_restore_staging.isImportTargetEmpty(allocator, &lite.db))) {
            return error.LiteImportTargetNotEmpty;
        }
    }

    try publishRestoreFromSourceFileLocked(protection, allocator, io, source_path, target_path);
}

fn restoreFromSourceFile(
    protection: RestoreProtection,
    allocator: Allocator,
    io: std.Io,
    source_path: []const u8,
    out_path: []const u8,
    replace: bool,
) !void {
    if (protection.budget) |budget| try budget.check();
    try requireRestoreArchive(source_path, protection);
    try requireAflitePath(out_path);
    if (std.mem.eql(u8, source_path, out_path) or try pathsReferToSameExistingFile(allocator, io, source_path, out_path)) {
        std.debug.print("error: source and output database paths must be different: {s}\n", .{source_path});
        return error.InvalidArguments;
    }

    const target_exists = pathExists(io, out_path);
    if (target_exists and !replace) cli.fatal("output database already exists; pass --replace to overwrite: {s}", .{out_path});

    var target_lock = try antfly.lite.native.lockWriterPath(allocator, out_path);
    defer target_lock.close();

    if (!target_exists and !replace and pathExists(io, out_path)) {
        cli.fatal("output database already exists; pass --replace to overwrite: {s}", .{out_path});
    }

    try publishRestoreFromSourceFileLocked(protection, allocator, io, source_path, out_path);
}

fn publishRestoreFromSourceFileLocked(
    protection: RestoreProtection,
    allocator: Allocator,
    io: std.Io,
    source_path: []const u8,
    out_path: []const u8,
) !void {
    if (protection.cipher != null and protection.file_key == null) return error.LiteFileKeyRequired;
    const budget = protection.budget orelse try backup_files.LocalBudget.init(io, null);
    try budget.check();
    var target_key = try antfly.lite.native.replacementGenerationKey(allocator, io, out_path, protection.file_key);
    defer if (target_key) |*key| key.deinit(allocator);
    if (protection.archive_keyring == null and std.mem.endsWith(u8, source_path, ".aflite")) {
        if (protection.cipher != null or protection.source_sha256 != null) return error.InvalidArguments;
        const json = try restoreResultJsonAlloc(allocator, "snapshot", "aflite", out_path);
        defer allocator.free(json);
        try budget.check();
        const staged = try lite_restore_staging.PrivateRestoreFile.create(allocator, io, out_path);
        defer staged.deinit(allocator, io);
        const report = try copyStableAfliteWithKeys(allocator, io, source_path, staged.path, false, .{ .existing_file_provider = protection.file_key }, protection.max_copy_bytes, &budget);
        try budget.check();
        try verifyClosedRestore(allocator, io, staged.path, protection.file_key, report.checkpoint_sequence, null, null);
        try budget.check();
        try renameFilePath(io, staged.path, out_path);
        try confirmRestorePublicationDurability(io, out_path);

        writeJsonLine(io, json);
        return;
    }

    if (protection.cipher) |cipher| {
        if (target_key) |*key| {
            if (key.cipher.suite != cipher) return error.UnexpectedLiteFileCipher;
        }
    }

    const json = try restoreResultJsonAlloc(allocator, "portable_restore", "afb", out_path);
    defer allocator.free(json);

    try budget.check();
    var source_file = if (std.fs.path.isAbsolute(source_path))
        try std.Io.Dir.openFileAbsolute(io, source_path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, source_path, .{});
    defer source_file.close(io);
    // Keep the original archive and keyring selection across page-size
    // retries and through the last check before destination publication.
    try budget.check();
    const binding = if (protection.archive_keyring) |path|
        try @import("../common/backup_generation.zig").Binding.capture(io, source_path, path)
    else
        null;
    const source_stat = try source_file.stat(io);
    if (protection.archive_keyring == null) {
        if (source_stat.size > max_afb_file_bytes) return error.StreamTooLong;
        try lite_restore_staging.validateLiteRestoreArchive(allocator, io, source_path, source_file, source_stat, protection.source_sha256, budget.token());
    } else if (source_stat.size > backup_files.default_input_limit) return error.BackupInputLimitExceeded;

    var page_size = if (target_key) |key| key.page_size else antfly.lite.native.default_page_size;
    while (true) {
        try budget.check();
        const staged = try lite_restore_staging.PrivateRestoreFile.create(allocator, io, out_path);
        defer staged.deinit(allocator, io);

        var dependency: ?antfly.lite.native.FileKeyDependency.Registration = null;
        defer if (dependency) |*held| held.deinit();
        const sequence = populate: {
            var lite = try LiteDb.createGeneration(allocator, staged.path, true, .{
                .file_key_provider = protection.file_key,
                .file_cipher = protection.cipher,
                .page_size = page_size,
            }, if (target_key) |*key| key else null);
            defer lite.close();

            try budget.check();
            const restored = if (protection.archive_keyring) |key_path| encrypted: {
                lite.db.importEncryptedPortableFileIntoUnpublishedEmptyWithCancellation(allocator, io, source_file, key_path, backup_files.default_input_limit, max_afb_file_bytes, antfly.lite.connection.embeddedRootIdentity(), protection.source_sha256, budget.token()) catch |err| break :encrypted err;
                break :encrypted lite_restore_staging.finalizeRestoredLiteDbControlled(allocator, &lite.db, budget.token());
            } else lite_restore_staging.populateUnpublishedLiteDbFromPortableFileControlled(
                allocator,
                &lite.db,
                io,
                source_file,
                source_stat.size,
                budget.token(),
            );
            const failure: ?anyerror = if (restored) |_| null else |err| err;
            // A cancellation consumed by the importer must also beat an
            // overflow reported independently by the writer.
            if (failure) |err| switch (err) {
                error.Canceled, error.Cancelled, error.EnrichmentWaitCanceled => {
                    try budget.check();
                    return error.Canceled;
                },
                error.DeadlineExceeded => return err,
                else => {},
            };
            try budget.check();
            // An index can report its failure through runtime status rather
            // than fail the primary import. Capacity still gates publication.
            const page_error = if (failure) |err| err == error.PageTooLarge else false;
            if (page_error or lite.backend.native_docstore.?.file.page_payload_overflow.load(.acquire)) {
                page_size = antfly.lite.native.nextPageSize(page_size) orelse return failure orelse error.PageTooLarge;
                try checkRestoreSourceUnchanged(io, source_path, source_file, source_stat, binding);
                continue;
            }
            if (failure) |err| return err;
            const store = lite.backend.native_docstore.?;
            var generation = try store.captureGenerationKey(allocator);
            if (generation) |*key| {
                // Only the owned receipt survives shutdown of the writer.
                defer key.deinit(allocator);
                dependency = key.registration orelse return error.InvalidNativeKeyEnvelope;
                key.registration = null;
            }
            break :populate store.durableSequence();
        };

        try budget.check();
        try verifyClosedRestore(allocator, io, staged.path, protection.file_key, sequence, if (dependency) |held| held.value else null, null);
        try budget.check();
        try checkRestoreSourceUnchanged(io, source_path, source_file, source_stat, binding);
        try budget.check();
        try renameFilePath(io, staged.path, out_path);
        try confirmRestorePublicationDurability(io, out_path);
        writeJsonLine(io, json);
        return;
    }
}

// A mounted writer can still sync after its wrapping key has been removed.
// Recover the private file with the destination provider before replacing
// anything. The writer may fold more redo at close, but recovery must cover
// everything durable at the end of the import.
fn verifyClosedRestore(
    allocator: Allocator,
    io: std.Io,
    path: []const u8,
    provider: ?FileKeyProvider,
    sequence: u64,
    expected: ?antfly.lite.native.FileKeyDependency,
    recipient: ?[]const u8,
) !void {
    try io.checkCancel();
    const keys = provider orelse {
        if (expected != null or recipient != null) return error.LiteFileKeyRequired;
        return;
    };
    var recovered = try antfly.lite.native.NativeFile.openClosedCopyWithIo(allocator, io, path, keys);
    defer recovered.close();
    const actual = (try recovered.keyDependency()) orelse return error.InvalidNativeKeyEnvelope;
    if (expected) |key| if (!actual.eql(key)) return error.SourceFileChanged;
    if (recipient) |key_id| if (!std.mem.eql(u8, actual.key_id, key_id)) return error.SourceFileChanged;
    if (recovered.durableSequence() < sequence) return error.LiteCheckFailed;
    try backup_files.verifySourcePath(io, path, try recovered.file.stat(io));
}

fn checkRestoreSourceUnchanged(io: std.Io, source_path: []const u8, file: std.Io.File, original: std.Io.File.Stat, binding: ?@import("../common/backup_generation.zig").Binding) !void {
    if (!@import("../common/backup_generation.zig").localArtifactStatsEqual(try file.stat(io), original)) return error.SourceFileChanged;
    if (binding) |selection| {
        try selection.check(io, original);
    } else {
        try @import("../common/backup_generation.zig").verifySourcePath(io, source_path, original);
    }
}

fn confirmRestorePublicationDurability(io: std.Io, path: []const u8) !void {
    lite_restore_staging.confirmPublishedFileDurability(io, path) catch |err| {
        std.debug.print(
            "error: the Lite file was published at {s}, but crash durability could not be confirmed ({s}); inspect the destination and do not retry automatically\n",
            .{ path, @errorName(err) },
        );
        return error.DurabilityOutcomeUnknown;
    };
}

fn restoreResultJsonAlloc(
    allocator: Allocator,
    operation: []const u8,
    source_format: []const u8,
    path: []const u8,
) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(allocator);

    try out.appendSlice(allocator, "{\"format\":\"aflite\",\"operation\":");
    try appendJsonString(allocator, &out, operation);
    try out.appendSlice(allocator, ",\"source_format\":");
    try appendJsonString(allocator, &out, source_format);
    try out.appendSlice(allocator, ",\"path\":");
    try appendJsonString(allocator, &out, path);
    try out.append(allocator, '}');
    return try out.toOwnedSlice(allocator);
}

const PromoteOptions = struct {
    staging_dir: ?[]const u8 = null,
    deadline_ms: ?u64 = null,
    target: []const u8,
    table: []const u8,
    backup_id: []const u8,
    location: []const u8,
    connection: []const u8,
    idempotency_key: ?[]const u8 = null,
    wait: bool = true,
    wait_timeout_ms: u64 = 30 * 60 * 1000,

    pub fn deinit(self: *PromoteOptions, allocator: Allocator) void {
        allocator.free(self.backup_id);
        allocator.free(self.location);
        self.* = undefined;
    }
};

const PromoteRestoreAcceptance = antfly_client.openapi.ApiResponse(antfly_client.types.RestoreJob);

const PromoteRestoreFn = *const fn (ctx: *anyopaque, allocator: Allocator, table: []const u8, request: antfly_client.types.RestoreRequest, idempotency_key: ?[]const u8) anyerror!PromoteRestoreAcceptance;

const PromoteSubmission = struct {
    staged: lite_restore_staging.StagedRestore,
    accepted: PromoteRestoreAcceptance,

    pub fn deinit(self: *PromoteSubmission, allocator: Allocator) void {
        self.staged.deinit(allocator);
        self.accepted.deinit();
        self.* = undefined;
    }
};

fn promote(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);

    const opts = parsePromoteOptions(allocator, path, args) catch cli.fatal("invalid promote arguments", .{});
    defer {
        var owned_opts = opts;
        owned_opts.deinit(allocator);
    }

    const staging = try backup_files.LocalBudget.init(io, opts.deadline_ms);
    try staging.check();
    {
        var lite = try LiteDb.openWithOptions(allocator, path, .status_only, .{ .file_key_provider = file_key });
        defer lite.close();
        try ensureOfflineRootOnlyOperationSupported(&lite);
    }
    try staging.check();
    const global_config = cli.parseGlobalFlags();
    const tls_policy = try cli.apiTlsKeyExchange();
    if (tls_policy.requiresTls() and !(try httpx.Uri.parse(opts.target)).isTls()) return error.TlsKeyExchangePolicyMismatch;
    var http = httpx.Client.initWithConfig(allocator, io, .{
        .tls_key_exchange = tls_policy,
        .tls_ca_file = try cli.apiTlsCaFile(),
    });
    defer http.deinit();
    var client = try cli.initClient(allocator, &http, global_config);
    defer client.deinit();
    try client.setBaseUrl(opts.target);

    const original_format = cli.policy.format;
    defer cli.policy.format = original_format;
    try cli.selectFormat(.compact);
    var submission = try promoteWithRestore(file_key, allocator, path, opts, &staging, &client, promoteRestoreWithClient);
    defer submission.deinit(allocator);

    // Lite commands emit standalone JSON. A retained admission must also
    // be usable as a receipt when the caller detaches or times out.
    const budget = if (opts.wait) cli.backup.WaitBudget.start(opts.wait_timeout_ms) else null;
    try cli.backup.writeRestoreResponse(allocator, io, &client, &submission.accepted, budget);
}

fn promoteWithRestore(
    file_key: ?FileKeyProvider,
    allocator: Allocator,
    path: []const u8,
    opts: PromoteOptions,
    staging: *const backup_files.LocalBudget,
    restore_ctx: *anyopaque,
    restore_fn: PromoteRestoreFn,
) !PromoteSubmission {
    var staged = try lite_restore_staging.stageAfliteRestoreBackupWithOptions(allocator, path, opts.table, opts.backup_id, opts.location, .{
        .file_key_provider = file_key,
        .staging_dir = opts.staging_dir,
        .cancellation = staging.token(),
    });
    errdefer staged.deinit(allocator);

    // Manifest publication ends the local deadline. Always use its exact pin
    // when asking the server to admit the restore.
    const pin = std.fmt.bytesToHex(staged.table_manifest_sha256, .lower);
    const accepted = try restore_fn(restore_ctx, allocator, opts.table, .{
        .backup_id = staged.backup_id,
        .location = staged.location,
        .connection = opts.connection,
        .table_manifest_sha256 = &pin,
    }, opts.idempotency_key);
    return .{ .staged = staged, .accepted = accepted };
}

fn promoteRestoreWithClient(ctx: *anyopaque, _: Allocator, table: []const u8, request: antfly_client.types.RestoreRequest, idempotency_key: ?[]const u8) !PromoteRestoreAcceptance {
    const client: *antfly_client.AntflyClient = @ptrCast(@alignCast(ctx));
    return client.restoreTableWithOptions(table, request, .{ .idempotency_key = idempotency_key });
}

fn parsePromoteOptions(allocator: Allocator, path: []const u8, args: *std.process.Args.Iterator) !PromoteOptions {
    var staging_dir: ?[]const u8 = null;
    var deadline_ms: ?u64 = null;
    var target: ?[]const u8 = null;
    var table: ?[]const u8 = null;
    var backup_id: ?[]const u8 = null;
    var location: ?[]const u8 = null;
    var connection: ?[]const u8 = null;
    var idempotency_key: ?[]const u8 = null;
    var wait = true;
    var wait_timeout_ms: u64 = 30 * 60 * 1000;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--target") or std.mem.eql(u8, arg, "--url")) {
            target = try nextRequiredArg(args);
        } else if (std.mem.eql(u8, arg, "--staging-dir")) {
            staging_dir = try nextRequiredArg(args);
        } else if (std.mem.eql(u8, arg, "--deadline-ms")) {
            try parseLocalDeadline(args, &deadline_ms);
        } else if (std.mem.eql(u8, arg, "--table") or std.mem.eql(u8, arg, "-t")) {
            table = try nextRequiredArg(args);
        } else if (std.mem.eql(u8, arg, "--backup-id")) {
            backup_id = try nextRequiredArg(args);
        } else if (std.mem.eql(u8, arg, "--location")) {
            location = try nextRequiredArg(args);
        } else if (std.mem.eql(u8, arg, "--connection")) {
            connection = try nextRequiredArg(args);
        } else if (std.mem.eql(u8, arg, "--idempotency-key")) {
            idempotency_key = try nextRequiredArg(args);
        } else if (std.mem.eql(u8, arg, "--no-wait")) {
            wait = false;
        } else if (std.mem.eql(u8, arg, "--wait-timeout")) {
            const seconds = try std.fmt.parseUnsigned(u64, try nextRequiredArg(args), 10);
            wait_timeout_ms = try std.math.mul(u64, seconds, 1000);
            wait = true;
        } else {
            return error.UnknownArgument;
        }
    }
    const resolved_target = target orelse return error.MissingArgument;
    const resolved_table = table orelse return error.MissingArgument;
    const resolved_backup_id = if (backup_id) |id| try allocator.dupe(u8, id) else try lite_restore_staging.defaultBackupIdAlloc(allocator, path);
    errdefer allocator.free(resolved_backup_id);
    const resolved_location = try allocator.dupe(u8, location orelse return error.MissingArgument);
    return .{
        .staging_dir = staging_dir,
        .deadline_ms = deadline_ms,
        .target = resolved_target,
        .table = resolved_table,
        .backup_id = resolved_backup_id,
        .location = resolved_location,
        .connection = connection orelse return error.MissingArgument,
        .idempotency_key = idempotency_key,
        .wait = wait,
        .wait_timeout_ms = wait_timeout_ms,
    };
}

fn nextRequiredArg(args: *std.process.Args.Iterator) ![]const u8 {
    return args.next() orelse error.MissingArgument;
}

fn check(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);
    requireNoMoreArgs(args);

    const report = try antfly.lite.native.checkFileWithProvider(allocator, path, file_key);
    const json = try std.json.Stringify.valueAlloc(allocator, report, .{});
    defer allocator.free(json);
    writeJsonLine(io, json);
    if (!report.valid) return error.LiteCheckFailed;
}

fn vacuum(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);
    requireNoMoreArgs(args);

    const report = try vacuumAflitePath(file_key, allocator, path);
    const json = try std.json.Stringify.valueAlloc(allocator, report, .{});
    defer allocator.free(json);
    writeJsonLine(io, json);
}

fn compact(file_key: ?FileKeyProvider, allocator: Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const path = args.next() orelse cli.fatal("database path is required", .{});
    try requireAflitePath(path);
    requireNoMoreArgs(args);

    {
        var lite = try LiteDb.openWithOptions(allocator, path, .writer, .{ .file_key_provider = file_key });
        defer lite.close();
        try ensureOfflineRootOnlyOperationSupported(&lite);
        try prepareCompactLite(&lite);
    }

    const report = CompactReport{
        .compacted = true,
        .vacuum = try vacuumAflitePath(file_key, allocator, path),
    };
    const json = try std.json.Stringify.valueAlloc(allocator, report, .{});
    defer allocator.free(json);
    writeJsonLine(io, json);
}

fn vacuumAflitePath(file_key: ?FileKeyProvider, allocator: Allocator, path: []const u8) !antfly.lite.backend.VacuumReport {
    var backend = try antfly.lite.backend.Handle.open(allocator, path, .{ .file_key_provider = file_key });
    defer backend.deinit();
    return try backend.vacuum();
}

fn prepareCompactLite(lite: *LiteDb) !void {
    try lite.prepareCompact();
}

fn compactLite(lite: *LiteDb) !CompactReport {
    try prepareCompactLite(lite);
    return .{
        .compacted = true,
        .vacuum = try lite.backend.vacuum(),
    };
}

fn batchJson(allocator: Allocator, db: *db_mod.DB, body: []const u8) ![]u8 {
    var owned = try batch_api.parseBatchRequest(allocator, body);
    defer owned.deinit(allocator);

    try db.batch(db_mod.types.fromPublicMutation(owned.req));
    return try batch_api.encodeBatchResponse(allocator, owned.result());
}

fn lookupJson(allocator: Allocator, db: *db_mod.DB, key: []const u8, body: []const u8) ![]u8 {
    var opts = try parseLookupRequest(allocator, body);
    defer opts.deinit(allocator);

    var result = (try db.lookup(allocator, key, opts.lookup_opts)) orelse {
        return try allocator.dupe(u8, "{\"found\":false}");
    };
    defer result.deinit(allocator);

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(allocator);

    try out.appendSlice(allocator, "{\"found\":true,\"_id\":");
    try appendJsonString(allocator, &out, key);
    try out.appendSlice(allocator, ",\"_source\":");
    try out.appendSlice(allocator, result.json);
    try out.append(allocator, '}');
    return try out.toOwnedSlice(allocator);
}

fn scanJson(allocator: Allocator, db: *db_mod.DB, body: []const u8) ![]u8 {
    var req = try parseScanRequest(allocator, body);
    defer req.deinit(allocator);

    var result = try db.scan(allocator, req.from, req.to, req.scan_opts);
    defer result.deinit(allocator);

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(allocator);

    try out.appendSlice(allocator, "{\"hashes\":[");
    for (result.hashes, 0..) |entry, i| {
        if (i > 0) try out.append(allocator, ',');
        try out.appendSlice(allocator, "{\"_id\":");
        try appendJsonString(allocator, &out, entry.id);
        try out.appendSlice(allocator, ",\"hash\":");
        var hash_buf: [32]u8 = undefined;
        const rendered = try std.fmt.bufPrint(&hash_buf, "{d}", .{entry.hash});
        try out.appendSlice(allocator, rendered);
        try out.append(allocator, '}');
    }
    try out.appendSlice(allocator, "],\"documents\":[");
    for (result.documents, 0..) |doc, i| {
        if (i > 0) try out.append(allocator, ',');
        try out.appendSlice(allocator, "{\"_id\":");
        try appendJsonString(allocator, &out, doc.id);
        try out.appendSlice(allocator, ",\"_source\":");
        try out.appendSlice(allocator, doc.json);
        try out.append(allocator, '}');
    }
    try out.appendSlice(allocator, "]}");
    return try out.toOwnedSlice(allocator);
}

fn searchJson(allocator: Allocator, db: *db_mod.DB, body: []const u8) ![]u8 {
    if (comptime antfly.build_options.linked_storage) {
        var failure: kernel_owner_abi.FailureIdentity = .{};
        const response = try local_query_client.executeJsonAlloc(
            allocator,
            db,
            "docs",
            body,
            .public,
            .{},
            null,
            null,
            null,
            &failure,
        );
        return response.json;
    }

    try query_api.validateStoragePublicQueryRequest(allocator, body);
    var owned = try query_api.parsePublicQueryRequest(
        allocator,
        null,
        "docs",
        body,
    );
    defer owned.deinit(allocator);

    var result = try db.search(allocator, owned.req);
    defer result.deinit();

    var response = try query_api.encodeQueryResponses(
        allocator,
        "docs",
        owned.req,
        .{},
        result,
    );
    defer response.deinit(allocator);
    return try allocator.dupe(u8, response.json);
}

fn statusJson(allocator: Allocator, lite: *LiteDb, profile: antfly.lite.backend.Profile) ![]u8 {
    var status_value = try lite.backend.fullStatus(allocator, &lite.db, profile);
    defer status_value.deinit(allocator);
    return try std.json.Stringify.valueAlloc(allocator, status_value, .{});
}

fn parseLookupRequest(alloc: Allocator, body: []const u8) !OwnedLookupRequest {
    if (body.len == 0) return .{};

    var parsed = try record_reader.parseFromSlice(ParsedLookupRequest, alloc, body, .{
        .ignore_unknown_fields = true,
    });
    defer parsed.deinit();

    const fields: [][]const u8 = if (parsed.value.fields) |raw_fields|
        try cloneFieldList(alloc, raw_fields)
    else
        @constCast((&[_][]const u8{})[0..]);
    errdefer freeFieldList(alloc, fields);

    return .{
        .fields = fields,
        .lookup_opts = .{
            .fields = fields,
            .include_all_fields = fields.len == 0,
        },
    };
}

fn parseScanRequest(alloc: Allocator, body: []const u8) !OwnedScanRequest {
    if (body.len == 0) return .{};

    var parsed = try record_reader.parseFromSlice(ParsedScanRequest, alloc, body, .{
        .ignore_unknown_fields = true,
    });
    defer parsed.deinit();

    const fields: [][]const u8 = if (parsed.value.fields) |raw_fields|
        try cloneFieldList(alloc, raw_fields)
    else
        @constCast((&[_][]const u8{})[0..]);
    errdefer freeFieldList(alloc, fields);

    const from = if (parsed.value.from) |value| try alloc.dupe(u8, value) else "";
    errdefer if (from.len > 0) alloc.free(from);
    const to = if (parsed.value.to) |value| try alloc.dupe(u8, value) else "";
    errdefer if (to.len > 0) alloc.free(to);

    return .{
        .from = from,
        .to = to,
        .fields = fields,
        .scan_opts = .{
            .inclusive_from = parsed.value.inclusive_from orelse false,
            .exclusive_to = parsed.value.exclusive_to orelse false,
            .include_documents = parsed.value.include_documents orelse false,
            .limit = parsed.value.limit orelse 0,
            .fields = fields,
            .include_all_fields = fields.len == 0,
        },
    };
}

fn cloneFieldList(alloc: Allocator, raw_fields: []const []const u8) ![][]const u8 {
    const fields = try alloc.alloc([]const u8, raw_fields.len);
    var initialized: usize = 0;
    errdefer {
        for (fields[0..initialized]) |field| alloc.free(field);
        alloc.free(fields);
    }
    for (raw_fields, 0..) |field, i| {
        fields[i] = try alloc.dupe(u8, field);
        initialized += 1;
    }
    return fields;
}

fn freeFieldList(alloc: Allocator, fields: [][]const u8) void {
    for (fields) |field| alloc.free(field);
    if (fields.len > 0) alloc.free(fields);
}

fn appendJsonString(
    alloc: Allocator,
    out: *std.ArrayListUnmanaged(u8),
    value: []const u8,
) !void {
    const escaped = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(value, .{})});
    defer alloc.free(escaped);
    try out.appendSlice(alloc, escaped);
}

fn parseFileFlag(args: *std.process.Args.Iterator) []const u8 {
    var file_path: ?[]const u8 = null;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--file") or std.mem.eql(u8, arg, "-f")) {
            file_path = args.next();
        } else {
            cli.fatal("unknown argument: {s}", .{arg});
        }
    }
    return file_path orelse cli.fatal("--file is required", .{});
}

fn parseReadFileFlag(args: *std.process.Args.Iterator) []const u8 {
    var file_path: ?[]const u8 = null;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--file") or std.mem.eql(u8, arg, "-f")) {
            file_path = args.next();
        } else if (std.mem.eql(u8, arg, "--readonly")) {
            // Read commands already open query-readonly; this flag documents
            // intent and keeps Lite CLI examples portable.
        } else {
            cli.fatal("unknown argument: {s}", .{arg});
        }
    }
    return file_path orelse cli.fatal("--file is required", .{});
}

const ArchiveOptions = struct {
    source_sha256: ?[32]u8 = null,
    path: []const u8,
    keyring: ?[]const u8,
    replace: bool,
    cipher: ?antfly.lite.native.FileCipherSuite = null,
    deadline_ms: ?u64 = null,
    max_copy_bytes: ?u64 = null,

    fn restoreProtection(self: ArchiveOptions, io: std.Io, file_key: ?FileKeyProvider) !RestoreProtection {
        const budget = try backup_files.LocalBudget.init(io, self.deadline_ms);
        try budget.check();
        return .{ .file_key = file_key, .archive_keyring = self.keyring, .cipher = self.cipher, .source_sha256 = self.source_sha256, .budget = budget, .max_copy_bytes = self.max_copy_bytes };
    }
};

fn parseArchiveOptions(args: *std.process.Args.Iterator, operation: enum { backup, restore, import }) !ArchiveOptions {
    var path: ?[]const u8 = null;
    var keyring: ?[]const u8 = null;
    // Older clients may still pass a staging directory for encrypted imports.
    var legacy_staging_dir: ?[]const u8 = null;
    var replace = false;
    var cipher: ?antfly.lite.native.FileCipherSuite = null;
    var source_sha256: ?[32]u8 = null;
    var deadline_ms: ?u64 = null;
    var max_copy_bytes: ?u64 = null;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--deadline-ms")) {
            try parseLocalDeadline(args, &deadline_ms);
            continue;
        }
        if (operation != .backup and std.mem.eql(u8, arg, "--max-copy-bytes")) {
            try parseCopyLimit(args, &max_copy_bytes);
            continue;
        }
        if (operation != .backup and std.mem.eql(u8, arg, "--source-sha256")) {
            if (source_sha256 != null) return error.DuplicateArgument;
            source_sha256 = try backup_files.parseSourceSha256(try nextRequiredArg(args));
            continue;
        }
        if (std.mem.eql(u8, arg, "--replace") and operation != .backup) {
            replace = true;
            continue;
        }
        if (std.mem.eql(u8, arg, "--cipher")) {
            if (cipher != null) return error.DuplicateArgument;
            cipher = try parseFileCipher(try nextRequiredArg(args));
            continue;
        }
        const field = if (std.mem.eql(u8, arg, "--keyring"))
            &keyring
        else if (std.mem.eql(u8, arg, "--staging-dir") and operation != .backup)
            &legacy_staging_dir
        else if (operation == .import and std.mem.eql(u8, arg, "--from"))
            &path
        else if (operation != .import and (std.mem.eql(u8, arg, "--out") or std.mem.eql(u8, arg, "-o")))
            &path
        else
            return error.UnknownArgument;
        if (field.* != null) return error.DuplicateArgument;
        field.* = args.next() orelse return error.MissingArgument;
    }
    return .{ .path = path orelse return error.MissingArgument, .keyring = keyring, .replace = replace, .cipher = cipher, .source_sha256 = source_sha256, .deadline_ms = deadline_ms, .max_copy_bytes = max_copy_bytes };
}

fn parseNameFlag(args: *std.process.Args.Iterator, flag_name: []const u8) []const u8 {
    var name: ?[]const u8 = null;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, flag_name) or std.mem.eql(u8, arg, "--name")) {
            name = args.next();
        } else {
            cli.fatal("unknown argument: {s}", .{arg});
        }
    }
    return name orelse cli.fatal("{s} is required", .{flag_name});
}

fn parseEnrichmentKind(value: []const u8) db_types.EnrichmentKind {
    if (std.mem.eql(u8, value, "chunk")) return .chunk;
    if (std.mem.eql(u8, value, "asset")) return .asset;
    if (std.mem.eql(u8, value, "embedding")) return .embedding;
    cli.fatal("unknown enrichment kind: {s}", .{value});
}

fn requireNoMoreArgs(args: *std.process.Args.Iterator) void {
    if (args.next()) |arg| cli.fatal("unknown argument: {s}", .{arg});
}

fn initTargetExists(io: std.Io, path: []const u8) bool {
    return pathExists(io, path);
}

fn requireAflitePath(path: []const u8) !void {
    if (!std.mem.endsWith(u8, path, ".aflite")) {
        std.debug.print("error: Antfly Lite database paths must end in .aflite: {s}\n", .{path});
        return error.InvalidArguments;
    }
}

fn requireAfbPath(path: []const u8) !void {
    if (!std.mem.endsWith(u8, path, ".afb")) {
        std.debug.print("error: Antfly portable backup paths must end in .afb: {s}\n", .{path});
        return error.InvalidArguments;
    }
}

fn requireRestoreArchive(path: []const u8, protection: RestoreProtection) !void {
    if (protection.max_copy_bytes != null and (!std.mem.endsWith(u8, path, ".aflite") or protection.archive_keyring != null)) return error.InvalidArguments;
    if (std.mem.endsWith(u8, path, ".afe")) {
        if (protection.archive_keyring == null) return error.BackupKeyRequired;
        return;
    }
    try requireRestoreSourcePath(path);
}

fn requireRestoreSourcePath(path: []const u8) !void {
    if (std.mem.endsWith(u8, path, ".afb") or std.mem.endsWith(u8, path, ".aflite")) return;
    std.debug.print("error: Antfly Lite restore sources must end in .afb or .aflite: {s}\n", .{path});
    return error.InvalidArguments;
}

fn writeJsonLine(io: std.Io, json: []const u8) void {
    cli.writeStdout(io, json);
    cli.writeStdout(io, "\n");
}

fn writeFileAtomically(allocator: Allocator, io: std.Io, path: []const u8, contents: []const u8) !void {
    if (std.fs.path.dirname(path)) |parent| {
        try fs_paths.createDirPathPortable(io, parent);
    }

    const tmp_path = try std.fmt.allocPrint(allocator, "{s}.tmp", .{path});
    defer allocator.free(tmp_path);

    {
        var file = try fs_paths.createFilePortable(io, tmp_path, .{ .truncate = true });
        defer file.close(io);
        var buf: [8192]u8 = undefined;
        var writer = file.writer(io, &buf);
        try writer.interface.writeAll(contents);
        try writer.end();
        try file.sync(io);
    }

    renameFilePath(io, tmp_path, path) catch |err| {
        deleteFilePath(io, tmp_path) catch {};
        return err;
    };
}

/// Finds an index by name in a `listIndexes` result, order-independent.
/// Every freshly created Lite database now also carries the default
/// full-text index (see `full_text_index_defaults.zig`), so tests assert
/// specific names are present instead of relying on a fixed slice order.
fn indexNamed(indexes: []const db_types.IndexConfig, name: []const u8) ?db_types.IndexConfig {
    for (indexes) |index| {
        if (std.mem.eql(u8, index.name, name)) return index;
    }
    return null;
}

fn restoreTempPathAlloc(allocator: Allocator, out_path: []const u8) ![]u8 {
    return try std.fmt.allocPrint(allocator, "{s}.restore-tmp.aflite", .{out_path});
}

fn pathExists(io: std.Io, path: []const u8) bool {
    if (std.fs.path.isAbsolute(path)) {
        std.Io.Dir.accessAbsolute(io, path, .{}) catch return false;
    } else {
        std.Io.Dir.cwd().access(io, path, .{}) catch return false;
    }
    return true;
}

fn pathsReferToSameExistingFile(allocator: Allocator, io: std.Io, a: []const u8, b: []const u8) !bool {
    const a_real = realPathExistingAlloc(allocator, io, a) catch |err| switch (err) {
        error.FileNotFound, error.NotDir => return false,
        else => return err,
    };
    defer allocator.free(a_real);

    const b_real = realPathExistingAlloc(allocator, io, b) catch |err| switch (err) {
        error.FileNotFound, error.NotDir => return false,
        else => return err,
    };
    defer allocator.free(b_real);

    return std.mem.eql(u8, a_real, b_real);
}

fn realPathExistingAlloc(allocator: Allocator, io: std.Io, path: []const u8) ![:0]u8 {
    if (std.fs.path.isAbsolute(path)) {
        return try std.Io.Dir.realPathFileAbsoluteAlloc(io, path, allocator);
    }
    return try std.Io.Dir.cwd().realPathFileAlloc(io, path, allocator);
}

fn renameFilePath(io: std.Io, old_path: []const u8, new_path: []const u8) !void {
    if (std.fs.path.isAbsolute(old_path) and std.fs.path.isAbsolute(new_path)) {
        try std.Io.Dir.renameAbsolute(old_path, new_path, io);
    } else {
        try std.Io.Dir.rename(std.Io.Dir.cwd(), old_path, std.Io.Dir.cwd(), new_path, io);
    }
}

fn deleteFilePath(io: std.Io, path: []const u8) !void {
    if (std.fs.path.isAbsolute(path)) {
        try std.Io.Dir.deleteFileAbsolute(io, path);
    } else {
        try std.Io.Dir.cwd().deleteFile(io, path);
    }
}

fn writeJsonString(allocator: Allocator, io: std.Io, value: []const u8) !void {
    const json = try std.fmt.allocPrint(allocator, "{f}", .{std.json.fmt(value, .{})});
    defer allocator.free(json);
    cli.writeStdout(io, json);
}

fn mutationJson(allocator: Allocator, field_name: []const u8, name: []const u8, value: bool) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(allocator);

    try out.append(allocator, '{');
    try appendJsonString(allocator, &out, field_name);
    try out.append(allocator, ':');
    try out.appendSlice(allocator, if (value) "true" else "false");
    try out.appendSlice(allocator, ",\"name\":");
    try appendJsonString(allocator, &out, name);
    try out.append(allocator, '}');
    return try out.toOwnedSlice(allocator);
}

fn printUsage(argv0: []const u8) void {
    std.debug.print(
        \\usage: {s} [--file-keyring FILE] <subcommand> [options]
        \\
        \\subcommands:
        \\  init <db.aflite> [--cipher aes256-gcm]
        \\  status <db.aflite>
        \\  info <db.aflite> (alias for status)
        \\  batch <db.aflite> --file request.json
        \\  lookup <db.aflite> --key <key> [--file request.json] [--readonly]
        \\  scan <db.aflite> --file request.json [--readonly]
        \\  query <db.aflite> --file request.json [--readonly]
        \\  index list <db.aflite>
        \\  index create <db.aflite> --file index.json [--deferred]
        \\  index drop <db.aflite> --index <name>
        \\  enrichment list <db.aflite>
        \\  enrichment create <db.aflite> --file enrichment.json
        \\  enrichment drop <db.aflite> --kind <chunk|asset|embedding> --name <name>
        \\  schema get <db.aflite>
        \\  schema set <db.aflite> --file schema.json
        \\  run-until-idle <db.aflite>
        \\  backup <db.aflite> --out <backup.afb|backup.afe> [--keyring FILE] [--cipher SUITE] [--deadline-ms N]
        \\  export <db.aflite> --out backup.afb [--deadline-ms N]
        \\  snapshot <db.aflite> --out copy.aflite [--replace] [--deadline-ms N] [--max-copy-bytes N]
        \\  encrypt <db.aflite> --out <new.aflite> --new-keyring FILE [--cipher aes256-gcm] [--deadline-ms N] [--max-copy-bytes N]
        \\  rewrap <db.aflite> --out <new.aflite> --new-keyring FILE [--deadline-ms N] [--max-copy-bytes N]
        \\  rekey <db.aflite> --out <new.aflite> --new-keyring FILE [--cipher aes256-gcm] [--deadline-ms N] [--max-copy-bytes N]
        \\    New keyrings must support wrapping and recovery before publication.
        \\  restore <backup.afb|backup.afe> --out <db.aflite> [--keyring FILE] [--cipher SUITE] [--source-sha256 HEX] [--replace] [--deadline-ms N]
        \\  restore <source.aflite> --out <db.aflite> [--replace] [--deadline-ms N] [--max-copy-bytes N]
        \\  import <db.aflite> --from <backup.afb|backup.afe> [--keyring FILE] [--cipher SUITE] [--source-sha256 HEX] [--replace] [--deadline-ms N]
        \\  import <db.aflite> --from <source.aflite> [--replace] [--deadline-ms N] [--max-copy-bytes N]
        \\    --max-copy-bytes bounds the physical snapshot or rewrite workspace.
        \\  promote <db.aflite> --target <url> --table <name> --connection <reader> --location <shared-uri> [--backup-id <id>] [--idempotency-key <key>] [--staging-dir DIR] [--deadline-ms MS] [--no-wait] [--wait-timeout <seconds>]
        \\    --deadline-ms limits local staging through manifest publication.
        \\    --wait-timeout separately limits polling the admitted restore job.
        \\  check <db.aflite>
        \\  compact <db.aflite>
        \\  vacuum <db.aflite>
        \\
    , .{argv0});
}

test "lite info subcommand aliases status" {
    try std.testing.expect(isStatusSubcommand("status"));
    try std.testing.expect(isStatusSubcommand("info"));
    try std.testing.expect(!isStatusSubcommand("check"));
}

test "lite path validation requires aflite extension" {
    try requireAflitePath("app.aflite");
    try std.testing.expectError(error.InvalidArguments, requireAflitePath("app.afl"));
}

test "lite backup path validation requires afb extension" {
    try requireAfbPath("app.afb");
    try std.testing.expectError(error.InvalidArguments, requireAfbPath("app.aflite"));
}

test "lite restore detects a replaced archive directory even with unchanged open file" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    const name = "current/seed.afb";
    try tmp.dir.createDir(io, "current", .default_dir);
    try tmp.dir.writeFile(io, .{ .sub_path = name, .data = "first" });
    const path = try tmp.dir.realPathFileAlloc(io, name, std.testing.allocator);
    defer std.testing.allocator.free(path);
    const source = try tmp.dir.openFile(io, name, .{});
    defer source.close(io);
    const initial = try source.stat(io);
    try checkRestoreSourceUnchanged(io, path, source, initial, null);

    try std.Io.Dir.rename(tmp.dir, "current", tmp.dir, "old", io);
    try tmp.dir.createDir(io, "current", .default_dir);
    try tmp.dir.writeFile(io, .{ .sub_path = name, .data = "other" });
    try std.testing.expect(@import("../common/backup_generation.zig").localArtifactStatsEqual(try source.stat(io), initial));
    try std.testing.expectError(error.SourceFileChanged, checkRestoreSourceUnchanged(io, path, source, initial, null));
}

test "lite restore source validation accepts afb and aflite" {
    try requireRestoreSourcePath("app.afb");
    try requireRestoreSourcePath("app.aflite");
    try std.testing.expectError(error.InvalidArguments, requireRestoreSourcePath("app.db"));
}

test "lite promote parser requires values and derives default backup id" {
    const allocator = std.testing.allocator;

    {
        const duplicate = [_][*:0]const u8{ "--deadline-ms", "1", "--deadline-ms", "2" };
        var args = std.process.Args.Iterator.init(.{ .vector = &duplicate });
        try std.testing.expectError(error.DuplicateArgument, parsePromoteOptions(allocator, "app.aflite", &args));
        const invalid = [_][*:0]const u8{ "--deadline-ms", "0" };
        var zero = std.process.Args.Iterator.init(.{ .vector = &invalid });
        try std.testing.expectError(error.InvalidArguments, parsePromoteOptions(allocator, "app.aflite", &zero));
    }

    {
        const argv = [_][*:0]const u8{ "--target", "http://localhost:8080", "--table", "docs", "--connection", "local-reader", "--location", "file:///tmp/backups" };
        var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
        var opts = try parsePromoteOptions(allocator, "app.aflite", &args);
        defer opts.deinit(allocator);
        try std.testing.expectEqualStrings("http://localhost:8080", opts.target);
        try std.testing.expectEqualStrings("docs", opts.table);
        try std.testing.expectEqualStrings("lite-app", opts.backup_id);
        try std.testing.expectEqualStrings("file:///tmp/backups", opts.location);
        try std.testing.expectEqualStrings("local-reader", opts.connection);
    }

    {
        const argv = [_][*:0]const u8{ "--target", "http://localhost:8080", "--table", "docs", "--connection", "local-reader", "--backup-id", "explicit-id", "--location", "s3://promotions/app", "--idempotency-key", "promote-app", "--no-wait" };
        var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
        var opts = try parsePromoteOptions(allocator, "app.aflite", &args);
        defer opts.deinit(allocator);
        try std.testing.expectEqualStrings("explicit-id", opts.backup_id);
        try std.testing.expectEqualStrings("s3://promotions/app", opts.location);
        try std.testing.expectEqualStrings("promote-app", opts.idempotency_key.?);
        try std.testing.expect(!opts.wait);
    }

    {
        const argv = [_][*:0]const u8{ "--target", "http://localhost:8080", "--table", "docs", "--connection", "local-reader" };
        var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
        try std.testing.expectError(error.MissingArgument, parsePromoteOptions(allocator, "app.aflite", &args));
    }

    {
        const argv = [_][*:0]const u8{ "--target", "http://localhost:8080", "--table", "docs", "--location" };
        var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
        try std.testing.expectError(error.MissingArgument, parsePromoteOptions(allocator, "app.aflite", &args));
    }

    {
        const argv = [_][*:0]const u8{ "--target", "http://localhost:8080", "--table", "docs", "--bogus" };
        var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
        try std.testing.expectError(error.UnknownArgument, parsePromoteOptions(allocator, "app.aflite", &args));
    }
}

test "lite read file parser accepts explicit readonly flag" {
    const argv = [_][*:0]const u8{ "--readonly", "--file", "query.json" };
    var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    try std.testing.expectEqualStrings("query.json", parseReadFileFlag(&args));
}

test "lite schema index and enrichment commands round trip catalogs" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/catalog-commands.aflite", .{tmp.sub_path});
    defer allocator.free(path);
    const schema_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/catalog-schema.json", .{tmp.sub_path});
    defer allocator.free(schema_path);
    const index_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/catalog-index.json", .{tmp.sub_path});
    defer allocator.free(index_path);
    const enrichment_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/catalog-enrichment.json", .{tmp.sub_path});
    defer allocator.free(enrichment_path);

    const path_z = try allocator.dupeSentinel(u8, path, 0);
    defer allocator.free(path_z);
    const schema_path_z = try allocator.dupeSentinel(u8, schema_path, 0);
    defer allocator.free(schema_path_z);
    const index_path_z = try allocator.dupeSentinel(u8, index_path, 0);
    defer allocator.free(index_path_z);
    const enrichment_path_z = try allocator.dupeSentinel(u8, enrichment_path, 0);
    defer allocator.free(enrichment_path_z);

    {
        const argv = [_][*:0]const u8{path_z.ptr};
        var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
        try initLite(null, allocator, io, &args);
    }

    const schema_json =
        \\{"version":0,"default_type":"doc","enforce_types":false,"document_schemas":{"doc":{"schema":{"type":"object","additionalProperties":true}}}}
    ;
    try writeFileAtomically(allocator, io, schema_path, schema_json);
    {
        const argv = [_][*:0]const u8{ "set", path_z.ptr, "--file", schema_path_z.ptr };
        var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
        try schemaCommand(null, allocator, io, &args);
    }
    {
        const argv = [_][*:0]const u8{ "get", path_z.ptr };
        var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
        try schemaCommand(null, allocator, io, &args);
    }

    try writeFileAtomically(allocator, io, index_path,
        \\{"name":"cmd_ft_body","kind":"full_text","config_json":"{}"}
    );
    {
        const argv = [_][*:0]const u8{ "create", path_z.ptr, "--file", index_path_z.ptr };
        var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
        try indexCommand(null, allocator, io, &args);
    }
    {
        const argv = [_][*:0]const u8{ "list", path_z.ptr };
        var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
        try indexCommand(null, allocator, io, &args);
    }

    try writeFileAtomically(allocator, io, enrichment_path,
        \\{"name":"cmd_body_chunks","kind":"chunk","field":"body","chunk_size":64,"chunk_overlap":8}
    );
    {
        const argv = [_][*:0]const u8{ "create", path_z.ptr, "--file", enrichment_path_z.ptr };
        var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
        try enrichmentCommand(null, allocator, io, &args);
    }
    {
        const argv = [_][*:0]const u8{ "list", path_z.ptr };
        var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
        try enrichmentCommand(null, allocator, io, &args);
    }

    {
        var lite = try LiteDb.open(allocator, path, .status_only);
        defer lite.close();

        const schema = (try lite.db.getSchemaJson(allocator)) orelse return error.MissingLiteSchemaJson;
        defer allocator.free(schema);
        try std.testing.expectEqualStrings(schema_json, schema);

        const indexes = try lite.db.listIndexes(allocator);
        defer db_types.freeIndexConfigs(allocator, indexes);
        // `init` also provisions the default full-text index alongside the
        // one explicitly created by `lite index create` above.
        try std.testing.expectEqual(@as(usize, 2), indexes.len);
        try std.testing.expect(indexNamed(indexes, "cmd_ft_body") != null);
        try std.testing.expect(indexNamed(indexes, full_text_index_defaults.default_full_text_index_name) != null);

        const enrichments = try lite.db.listEnrichments(allocator);
        defer db_types.freeEnrichmentConfigs(allocator, enrichments);
        try std.testing.expectEqual(@as(usize, 1), enrichments.len);
        try std.testing.expectEqualStrings("cmd_body_chunks", enrichments[0].name);
        try std.testing.expectEqual(db_types.EnrichmentKind.chunk, enrichments[0].kind);
    }

    {
        const argv = [_][*:0]const u8{ "drop", path_z.ptr, "--index", "cmd_ft_body" };
        var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
        try indexCommand(null, allocator, io, &args);
    }
    {
        const argv = [_][*:0]const u8{ "drop", path_z.ptr, "--kind", "chunk", "--name", "cmd_body_chunks" };
        var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
        try enrichmentCommand(null, allocator, io, &args);
    }

    {
        var lite = try LiteDb.open(allocator, path, .status_only);
        defer lite.close();

        // Dropping the explicitly created index must not touch the default
        // full-text index `init` provisioned.
        const indexes = try lite.db.listIndexes(allocator);
        defer db_types.freeIndexConfigs(allocator, indexes);
        try std.testing.expectEqual(@as(usize, 1), indexes.len);
        try std.testing.expectEqualStrings(full_text_index_defaults.default_full_text_index_name, indexes[0].name);

        const enrichments = try lite.db.listEnrichments(allocator);
        defer db_types.freeEnrichmentConfigs(allocator, enrichments);
        try std.testing.expectEqual(@as(usize, 0), enrichments.len);
    }
}

test "lite query readonly runs while writer handle is open" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/query-readonly-active-writer.aflite", .{tmp.sub_path});
    defer allocator.free(path);
    const query_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/query-readonly-active-writer.json", .{tmp.sub_path});
    defer allocator.free(query_path);
    const path_z = try allocator.dupeSentinel(u8, path, 0);
    defer allocator.free(path_z);
    const query_path_z = try allocator.dupeSentinel(u8, query_path, 0);
    defer allocator.free(query_path_z);

    var writer = try LiteDb.create(allocator, path, true);
    defer writer.close();

    try writer.db.addIndex(.{
        .name = "ft_body",
        .kind = .full_text,
        .config_json = "{}",
    });

    const batch_response = try batchJson(allocator, &writer.db,
        \\{"inserts":{"doc:readonly-query":{"body":"readonly query active writer"}},"sync_level":"full_index"}
    );
    defer allocator.free(batch_response);
    try std.testing.expect(std.mem.indexOf(u8, batch_response, "\"inserted\":1") != null);

    try writeFileAtomically(allocator, io, query_path,
        \\{"full_text_search":{"match":{"field":"body","text":"active writer"}},"limit":1}
    );

    const argv = [_][*:0]const u8{ path_z.ptr, "--readonly", "--file", query_path_z.ptr };
    var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    try query(null, allocator, io, &args);
}

test "lite init target check treats existing aflite as occupied" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/init-existing.aflite", .{tmp.sub_path});
    defer allocator.free(path);

    try std.testing.expect(!initTargetExists(io, path));
    {
        var lite = try LiteDb.create(allocator, path, true);
        defer lite.close();
    }
    try std.testing.expect(initTargetExists(io, path));
}

test "lite backup writer handles absolute output paths" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const cwd_tmp = try std.Io.Dir.cwd().realPathFileAlloc(io, ".zig-cache/tmp", allocator);
    defer allocator.free(cwd_tmp);
    const path = try std.fmt.allocPrint(allocator, "{s}/{s}/abs/backup.afb", .{ cwd_tmp, tmp.sub_path });
    defer allocator.free(path);

    try writeFileAtomically(allocator, io, path, "portable-backup");

    const body = try std.Io.Dir.cwd().readFileAlloc(io, path, allocator, .limited(64));
    defer allocator.free(body);
    try std.testing.expectEqualStrings("portable-backup", body);
}

test "lite backup preserves an input database and keyring aliased by the output" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const source = try std.fmt.allocPrintSentinel(a, "{s}/data.aflite", .{root}, 0);
    defer a.free(source);
    const ring_path = try std.fmt.allocPrint(a, "{s}/keys", .{root});
    defer a.free(ring_path);
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.afb", .data =
        \\{"active":"test","keys":[{"id":"test","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    try tmp.dir.symLink(io, "keys.afb", "keys", .{});
    var ring = Keyring{ .alloc = a, .io = io, .path = ring_path };
    {
        var writer = try LiteDb.createWithOptions(a, source, true, .{ .file_key_provider = ring.provider() });
        defer writer.close();
    }
    try tmp.dir.rename("data.aflite", tmp.dir, "data.afb", io);
    try tmp.dir.symLink(io, "data.afb", "data.aflite", .{});
    for ([_][]const u8{ "data.afb", "keys.afb" }) |name| {
        const out = try std.fmt.allocPrintSentinel(a, "{s}/{s}", .{ root, name }, 0);
        defer a.free(out);
        const initial = try tmp.dir.statFile(io, name, .{});
        const argv = [_][*:0]const u8{ source.ptr, "--out", out.ptr };
        var args = std.process.Args.Iterator.init(.{ .vector = &argv });
        try std.testing.expectError(error.InvalidArgument, backupWithFileKey(&ring, a, io, &args));
        try backup_files.verifySourcePath(io, out, initial);
    }
    var reader = try LiteDb.openWithOptions(a, source, .query_readonly, .{ .file_key_provider = ring.provider() });
    defer reader.close();
}

test "lite backup command exports stable data while writer has open transaction" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/backup-active-writer.aflite", .{tmp.sub_path});
    defer allocator.free(path);
    const backup_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/backup-active-writer.afb", .{tmp.sub_path});
    defer allocator.free(backup_path);
    const restored_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/backup-active-writer-restored.aflite", .{tmp.sub_path});
    defer allocator.free(restored_path);
    const path_z = try allocator.dupeSentinel(u8, path, 0);
    defer allocator.free(path_z);
    const backup_path_z = try allocator.dupeSentinel(u8, backup_path, 0);
    defer allocator.free(backup_path_z);

    try tmp.dir.writeFile(io, .{ .sub_path = "backup-active-writer.afb", .data = "old" });
    try tmp.dir.writeFile(io, .{ .sub_path = "backup-active-writer.afb.tmp", .data = "unrelated" });
    var writer = try LiteDb.create(allocator, path, true);
    defer writer.close();

    const committed = try batchJson(allocator, &writer.db,
        \\{"inserts":{"doc:backup-committed":{"title":"backup committed"}}}
    );
    defer allocator.free(committed);
    try std.testing.expect(std.mem.indexOf(u8, committed, "\"inserted\":1") != null);

    const txn_id: db_types.TxnId = .{ 0x6c, 0x69, 0x74, 0x65, 0x2d, 0x63, 0x6c, 0x69, 0x2d, 0x62, 0x61, 0x63, 0x6b, 0, 0, 1 };
    _ = try writer.db.beginTransactionWithId(txn_id, 2_000);
    try writer.db.writeTransaction(txn_id, .{
        .writes = &.{.{ .key = "doc:backup-pending", .value = "{\"title\":\"backup pending\"}" }},
    });

    const argv = [_][*:0]const u8{ path_z.ptr, "--out", backup_path_z.ptr };
    var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    try backup(allocator, io, &args);

    try writer.db.abortTransaction(txn_id, 0);

    var marker: [32]u8 = undefined;
    try std.testing.expectEqualStrings("unrelated", try tmp.dir.readFile(io, "backup-active-writer.afb.tmp", &marker));
    if (@import("builtin").os.tag != .windows) {
        const stat = try tmp.dir.statFile(io, "backup-active-writer.afb", .{});
        try std.testing.expect(stat.permissions.toMode() & 0o077 == 0);
    }
    const body = try std.Io.Dir.cwd().readFileAlloc(io, backup_path, allocator, .limited(lite_restore_staging.max_afb_file_bytes));
    defer allocator.free(body);
    try portable_backup.validatePortable(allocator, body);

    try restoreFromSourceFile(.{}, allocator, io, backup_path, restored_path, false);

    var restored = try LiteDb.open(allocator, restored_path, .query_readonly);
    defer restored.close();

    const committed_lookup = try lookupJson(allocator, &restored.db, "doc:backup-committed", "");
    defer allocator.free(committed_lookup);
    try std.testing.expect(std.mem.indexOf(u8, committed_lookup, "\"backup committed\"") != null);

    const pending_lookup = try lookupJson(allocator, &restored.db, "doc:backup-pending", "");
    defer allocator.free(pending_lookup);
    try std.testing.expect(std.mem.indexOf(u8, pending_lookup, "\"found\":false") != null);
}

test "lite export subcommand dispatches portable backup alias" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/export-alias.aflite", .{tmp.sub_path});
    defer allocator.free(path);
    const backup_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/export-alias.afb", .{tmp.sub_path});
    defer allocator.free(backup_path);
    const restored_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/export-alias-restored.aflite", .{tmp.sub_path});
    defer allocator.free(restored_path);
    const path_z = try allocator.dupeSentinel(u8, path, 0);
    defer allocator.free(path_z);
    const backup_path_z = try allocator.dupeSentinel(u8, backup_path, 0);
    defer allocator.free(backup_path_z);

    {
        var lite = try LiteDb.create(allocator, path, true);
        defer lite.close();

        const json = try batchJson(allocator, &lite.db,
            \\{"inserts":{"doc:export-alias":{"title":"export alias portable"}}}
        );
        defer allocator.free(json);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"inserted\":1") != null);
    }

    const argv = [_][*:0]const u8{ path_z.ptr, "--out", backup_path_z.ptr };
    var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    var init: std.process.Init = undefined;
    init.gpa = allocator;
    init.io = io;
    try dispatchSubcommand(null, init, "antfly lite", "export", &args);

    const body = try std.Io.Dir.cwd().readFileAlloc(io, backup_path, allocator, .limited(lite_restore_staging.max_afb_file_bytes));
    defer allocator.free(body);
    try portable_backup.validatePortable(allocator, body);

    try restoreFromSourceFile(.{}, allocator, io, backup_path, restored_path, false);

    var restored = try LiteDb.open(allocator, restored_path, .query_readonly);
    defer restored.close();

    const lookup_response = try lookupJson(allocator, &restored.db, "doc:export-alias", "");
    defer allocator.free(lookup_response);
    try std.testing.expect(std.mem.indexOf(u8, lookup_response, "\"export alias portable\"") != null);
}

test "lite restore source can be an aflite database" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const src_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/restore-source.aflite", .{tmp.sub_path});
    defer allocator.free(src_path);
    const dst_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/restore-dst.aflite", .{tmp.sub_path});
    defer allocator.free(dst_path);

    {
        var source = try LiteDb.create(allocator, src_path, true);
        defer source.close();
        const json = try batchJson(allocator, &source.db, "{\"inserts\":{\"doc:lite-restore\":{\"title\":\"from aflite source\"}}}");
        defer allocator.free(json);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"inserted\":1") != null);
    }

    try restoreFromSourceFile(.{}, allocator, io, src_path, dst_path, false);

    {
        var reopened = try LiteDb.open(allocator, dst_path, .query_readonly);
        defer reopened.close();
        const json = try lookupJson(allocator, &reopened.db, "doc:lite-restore", "");
        defer allocator.free(json);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"from aflite source\"") != null);
    }
}

test "lite restore target writer lock is held before staging" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const src_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/restore-lock-source.aflite", .{tmp.sub_path});
    defer allocator.free(src_path);
    const dst_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/restore-lock-dst.aflite", .{tmp.sub_path});
    defer allocator.free(dst_path);
    const tmp_path = try restoreTempPathAlloc(allocator, dst_path);
    defer allocator.free(tmp_path);

    {
        var source = try LiteDb.create(allocator, src_path, true);
        defer source.close();

        const json = try batchJson(allocator, &source.db, "{\"inserts\":{\"doc:locked-restore\":{\"title\":\"restore waits for target writer\"}}}");
        defer allocator.free(json);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"inserted\":1") != null);
    }

    var target_lock = try antfly.lite.native.lockWriterPath(allocator, dst_path);
    defer target_lock.close();

    try std.testing.expectError(error.WouldBlock, restoreFromSourceFile(.{}, allocator, io, src_path, dst_path, false));
    try std.testing.expect(!pathExists(io, dst_path));
    try std.testing.expect(!pathExists(io, tmp_path));
}

test "lite restore result json distinguishes portable restore and snapshot copy" {
    const allocator = std.testing.allocator;

    const portable = try restoreResultJsonAlloc(allocator, "portable_restore", "afb", "restored.aflite");
    defer allocator.free(portable);
    try std.testing.expectEqualStrings(
        "{\"format\":\"aflite\",\"operation\":\"portable_restore\",\"source_format\":\"afb\",\"path\":\"restored.aflite\"}",
        portable,
    );

    const snapshot_json = try restoreResultJsonAlloc(allocator, "snapshot", "aflite", "copy.aflite");
    defer allocator.free(snapshot_json);
    try std.testing.expectEqualStrings(
        "{\"format\":\"aflite\",\"operation\":\"snapshot\",\"source_format\":\"aflite\",\"path\":\"copy.aflite\"}",
        snapshot_json,
    );
}

test "lite check returns an error for invalid aflite files after writing report" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/check-invalid.aflite", .{tmp.sub_path});
    defer allocator.free(path);
    try writeFileAtomically(allocator, io, path, "short native lite header");

    const report = try antfly.lite.backend.checkFile(allocator, path);
    try std.testing.expect(!report.valid);
    try std.testing.expectEqualStrings("truncated_header", report.issue.?);

    const path_z = try allocator.dupeSentinel(u8, path, 0);
    defer allocator.free(path_z);
    const argv = [_][*:0]const u8{path_z.ptr};
    var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    try std.testing.expectError(error.LiteCheckFailed, check(null, allocator, io, &args));
}

test "lite restore verifies a closed encrypted generation before publication" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const path = try std.fs.path.join(a, &.{ root, "restore.aflite" });
    defer a.free(path);
    const keys = try std.fs.path.join(a, &.{ root, "keys" });
    defer a.free(keys);
    try tmp.dir.writeFile(io, .{ .sub_path = "keys", .data =
        \\{"active":"test","keys":[{"id":"test","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    var ring = Keyring{ .alloc = a, .io = io, .path = keys };
    var sequence: u64 = undefined;
    var dependency = capture: {
        var file = try antfly.lite.native.NativeFile.createWithIo(a, io, path, .{ .file_key_provider = ring.provider() });
        defer file.close();
        try file.putCatalogRecord("restored", "value");
        sequence = file.durableSequence();
        break :capture try (try file.keyDependency()).?.register(a);
    };
    defer dependency.deinit();
    try verifyClosedRestore(a, io, path, ring.provider(), sequence, dependency.value, "test");
    try std.testing.expectError(error.SourceFileChanged, verifyClosedRestore(a, io, path, ring.provider(), sequence, null, "other"));
    try std.testing.expectError(error.LiteCheckFailed, verifyClosedRestore(a, io, path, ring.provider(), sequence + 1, dependency.value, null));
    var changed = dependency.value;
    changed.key_id = "different";
    try std.testing.expectError(error.SourceFileChanged, verifyClosedRestore(a, io, path, ring.provider(), sequence, changed, null));
    try std.testing.expectError(error.LiteFileKeyRequired, verifyClosedRestore(a, io, path, null, sequence, dependency.value, null));
    try tmp.dir.deleteFile(io, "keys");
    try std.testing.expectError(error.Unavailable, verifyClosedRestore(a, io, path, ring.provider(), sequence, dependency.value, null));
}

test "lite rotations reopen the selected recipient before publication and preserve uncertain commits" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const plain = try std.fmt.allocPrintSentinel(a, "{s}/source.aflite", .{root}, 0);
    defer a.free(plain);
    const encrypted = try std.fmt.allocPrintSentinel(a, "{s}/encrypt.aflite", .{root}, 0);
    defer a.free(encrypted);
    const original_path = try std.fmt.allocPrintSentinel(a, "{s}/first", .{root}, 0);
    defer a.free(original_path);
    const next_path = try std.fmt.allocPrintSentinel(a, "{s}/second", .{root}, 0);
    defer a.free(next_path);
    const first =
        \\{"active":"one","keys":[{"id":"one","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    ;
    try tmp.dir.writeFile(io, .{ .sub_path = "first", .data = first });
    try tmp.dir.writeFile(io, .{ .sub_path = "second", .data =
        \\{"active":"two","keys":[{"id":"two","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    var original: Keyring = .{ .alloc = a, .io = io, .path = original_path };
    {
        var file = try antfly.lite.native.NativeFile.createWithIo(a, io, plain, .{});
        defer file.close();
        try file.putDocument("id", "recoverable");
    }
    const Probe = struct {
        threadlocal var dir: std.Io.Dir = undefined;
        threadlocal var replace: bool = false;
        threadlocal var fired: bool = false;

        fn staged(require_file: bool) !bool {
            const listing = try dir.openDir(std.testing.io, ".", .{ .iterate = true });
            defer listing.close(std.testing.io);
            var entries = listing.iterate();
            while (try entries.next(std.testing.io)) |entry| {
                if (!std.mem.startsWith(u8, entry.name, ".antfly-lite-restore-")) continue;
                if (!require_file) return true;
                const stage = try listing.openDir(std.testing.io, entry.name, .{});
                defer stage.close(std.testing.io);
                _ = stage.statFile(std.testing.io, "restore.aflite", .{}) catch continue;
                return true;
            }
            return false;
        }
        fn stop(_: ?*anyopaque) std.Io.Cancelable!void {
            if (fired or !(staged(true) catch false)) return;
            fired = true;
            if (!replace) return error.Canceled;
            // A new projection can still decrypt the staged file. It is not
            // the selected generation, even with an unchanged recipient ID.
            dir.writeFile(std.testing.io, .{ .sub_path = "first", .data = first ++ "\n" }) catch return error.Canceled;
        }
        fn now(_: ?*anyopaque, clock: std.Io.Clock) std.Io.Timestamp {
            if (clock != .awake) return clock.now(std.testing.io);
            if (staged(true) catch false) fired = true;
            return .{ .nanoseconds = if (fired) std.time.ns_per_ms else 0 };
        }
    };
    Probe.dir = tmp.dir;
    for ([_]antfly.lite.native.FileKeyRotation{ .encrypt, .rewrap, .rekey }) |mode| {
        const source = if (mode == .encrypt) plain else encrypted;
        const source_stat = try std.Io.Dir.cwd().statFile(io, source, .{});
        const target = try std.fmt.allocPrintSentinel(a, "{s}/{s}.aflite", .{ root, @tagName(mode) }, 0);
        defer a.free(target);
        const key = if (mode == .encrypt) original_path else next_path;
        const provider = if (mode == .encrypt) null else original.provider();
        if (mode == .rewrap) {
            const limited = [_][*:0]const u8{ source.ptr, "--out", target.ptr, "--new-keyring", key.ptr, "--max-copy-bytes", "1" };
            var bounded = std.process.Args.Iterator.init(.{ .vector = &limited });
            try std.testing.expectError(error.LiteStorageBudgetExceeded, rotateFileKey(provider, a, io, &bounded, mode));
            try std.testing.expect(!pathExists(io, target));
            try std.testing.expect(!try Probe.staged(false));
        }
        Probe.replace = mode == .encrypt;
        Probe.fired = false;
        var controlled = io;
        var vtable = io.vtable.*;
        if (mode == .rekey) vtable.now = Probe.now else vtable.checkCancel = Probe.stop;
        controlled.vtable = &vtable;
        const argv = [_][*:0]const u8{ source.ptr, "--out", target.ptr, "--new-keyring", key.ptr, "--deadline-ms", "1" };
        const count: usize = if (mode == .rekey) argv.len else 5;
        var args = std.process.Args.Iterator.init(.{ .vector = argv[0..count] });
        const failure = switch (mode) {
            .encrypt => error.SourceFileChanged,
            .rewrap => error.Canceled,
            .rekey => error.DeadlineExceeded,
        };
        try std.testing.expectError(failure, rotateFileKey(provider, a, controlled, &args, mode));
        try std.testing.expect(Probe.fired);
        try std.testing.expect(!pathExists(io, target));
        try std.testing.expect(!try Probe.staged(false));
        try backup_files.verifySourcePath(io, source, source_stat);

        var retry = std.process.Args.Iterator.init(.{ .vector = argv[0..5] });
        if (mode == .rekey) {
            lite_restore_staging.failNextPublishedFileDirectorySyncForTest();
            try std.testing.expectError(error.DurabilityOutcomeUnknown, rotateFileKey(provider, a, io, &retry, mode));
        } else try rotateFileKey(provider, a, io, &retry, mode);
        try std.testing.expect(!try Probe.staged(false));
        var repeated = std.process.Args.Iterator.init(.{ .vector = argv[0..5] });
        try std.testing.expectError(error.PathAlreadyExists, rotateFileKey(provider, a, io, &repeated, mode));
        var ring: Keyring = .{ .alloc = a, .io = io, .path = key };
        var result = try antfly.lite.native.NativeFile.openClosedCopyWithIo(a, io, target, ring.provider());
        defer result.close();
        try std.testing.expectEqualStrings(if (mode == .encrypt) "one" else "two", (try result.keyDependency()).?.key_id);
        const value = (try result.getDocumentAlloc(a, "id")).?;
        defer a.free(value);
        try std.testing.expectEqualStrings("recoverable", value);
    }
}

test "lite restore publishes staged aflite from aflite source" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const dst_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/restore-publish-dst.aflite", .{tmp.sub_path});
    defer allocator.free(dst_path);
    // A caller can own the former fixed-name staging path, even as the
    // source of this restore. Only our private generation may be removed.
    const src_path = try restoreTempPathAlloc(allocator, dst_path);
    defer allocator.free(src_path);

    {
        var source = try LiteDb.create(allocator, src_path, true);
        defer source.close();
        const json = try batchJson(allocator, &source.db, "{\"inserts\":{\"doc:publish\":{\"title\":\"published from staged restore\"}}}");
        defer allocator.free(json);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"inserted\":1") != null);
    }

    const before = try std.Io.Dir.cwd().statFile(io, src_path, .{});
    const CancelBeforeRename = struct {
        threadlocal var root: std.Io.Dir = undefined;
        fn ready() !bool {
            const dir = try root.openDir(std.testing.io, ".", .{ .iterate = true });
            defer dir.close(std.testing.io);
            var entries = dir.iterate();
            while (try entries.next(std.testing.io)) |entry| {
                if (!std.mem.startsWith(u8, entry.name, ".antfly-lite-restore-")) continue;
                const stage = try dir.openDir(std.testing.io, entry.name, .{});
                defer stage.close(std.testing.io);
                stage.access(std.testing.io, "restore.aflite", .{}) catch |err| switch (err) {
                    error.FileNotFound => continue,
                    else => return err,
                };
                return true;
            }
            return false;
        }
        fn stop(_: ?*anyopaque) std.Io.Cancelable!void {
            if (ready() catch false) return error.Canceled;
        }
        fn now(_: ?*anyopaque, clock: std.Io.Clock) std.Io.Timestamp {
            if (clock != .awake) return clock.now(std.testing.io);
            return .{ .nanoseconds = if (ready() catch false) std.time.ns_per_ms else 0 };
        }
    };
    CancelBeforeRename.root = tmp.dir;
    var vtable = io.vtable.*;
    vtable.checkCancel = CancelBeforeRename.stop;
    var cancelled = io;
    cancelled.vtable = &vtable;
    try std.testing.expectError(error.Canceled, restoreFromSourceFile(.{}, allocator, cancelled, src_path, dst_path, false));
    try std.testing.expect(!pathExists(io, dst_path));
    try std.testing.expect(!try CancelBeforeRename.ready());
    try backup_files.verifySourcePath(io, src_path, before);

    vtable = io.vtable.*;
    vtable.now = CancelBeforeRename.now;
    const opts: ArchiveOptions = .{ .path = dst_path, .keyring = null, .replace = false, .deadline_ms = 1 };
    const bounded = try opts.restoreProtection(cancelled, null);
    try std.testing.expectError(error.DeadlineExceeded, restoreFromSourceFile(bounded, allocator, cancelled, src_path, dst_path, false));
    try std.testing.expect(!pathExists(io, dst_path));
    try std.testing.expect(!try CancelBeforeRename.ready());
    try backup_files.verifySourcePath(io, src_path, before);

    try restoreFromSourceFile(.{}, allocator, io, src_path, dst_path, false);
    try std.testing.expect(pathExists(io, dst_path));
    try backup_files.verifySourcePath(io, src_path, before);

    {
        var restored = try LiteDb.open(allocator, dst_path, .query_readonly);
        defer restored.close();
        const json = try lookupJson(allocator, &restored.db, "doc:publish", "");
        defer allocator.free(json);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"published from staged restore\"") != null);
    }
}

test "lite backup output restores schema indexes enrichments and documents" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const src_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/backup-roundtrip-src.aflite", .{tmp.sub_path});
    defer allocator.free(src_path);
    const backup_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/backup-roundtrip.afb", .{tmp.sub_path});
    defer allocator.free(backup_path);
    const dst_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/backup-roundtrip-dst.aflite", .{tmp.sub_path});
    defer allocator.free(dst_path);
    const import_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/backup-import-empty.aflite", .{tmp.sub_path});
    defer allocator.free(import_path);
    const locked_import_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/backup-import-locked.aflite", .{tmp.sub_path});
    defer allocator.free(locked_import_path);
    const nonempty_import_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/backup-import-nonempty.aflite", .{tmp.sub_path});
    defer allocator.free(nonempty_import_path);

    {
        var source = try LiteDb.create(allocator, src_path, true);
        defer source.close();

        try source.db.setSchemaJson(allocator,
            \\{"version":1,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","required":["title"]}}}}
        );
        try source.db.addEnrichment(.{
            .name = "body_chunks_v1",
            .kind = .chunk,
            .field = "body",
            .chunk_size = 8,
            .chunk_overlap = 2,
        });
        try source.db.addIndex(.{
            .name = "ft_direct_v1",
            .kind = .full_text,
            .config_json = "{}",
        });
        try source.db.addIndex(.{
            .name = "dense_external_v1",
            .kind = .dense_vector,
            .config_json = "{\"field\":\"embedding\",\"dims\":2,\"metric\":\"l2_squared\",\"external\":true}",
        });
        try source.db.addIndex(.{
            .name = "sparse_external_v1",
            .kind = .sparse_vector,
            .config_json = "{\"field\":\"sparse_embedding\",\"external\":true}",
        });
        try source.db.addIndex(.{
            .name = "graph_links_v1",
            .kind = .graph,
            .config_json = "{}",
        });

        try source.db.batch(.{
            .writes = &.{
                .{
                    .key = "doc:backup-roundtrip",
                    .value = "{\"title\":\"portable backup restore\",\"body\":\"schema and catalog survive hybrid alpha\",\"_embeddings\":{\"dense_external_v1\":[1,0],\"sparse_external_v1\":{\"indices\":[7,42],\"values\":[1.5,0.5]}},\"_edges\":{\"graph_links_v1\":{\"links\":[{\"target\":\"doc:backup-target\",\"weight\":1.0}]}}}",
                },
                .{
                    .key = "doc:backup-other",
                    .value = "{\"title\":\"other restore\",\"body\":\"schema and catalog survive beta\",\"_embeddings\":{\"dense_external_v1\":[0,1],\"sparse_external_v1\":{\"indices\":[99],\"values\":[2.0]}}}",
                },
                .{
                    .key = "doc:backup-target",
                    .value = "{\"title\":\"portable graph target\"}",
                },
            },
            .sync_level = .full_index,
        });
        try source.db.runUntilIdle();
    }

    const src_path_z = try allocator.dupeSentinel(u8, src_path, 0);
    defer allocator.free(src_path_z);
    const backup_path_z = try allocator.dupeSentinel(u8, backup_path, 0);
    defer allocator.free(backup_path_z);
    const backup_argv = [_][*:0]const u8{ src_path_z.ptr, "--out", backup_path_z.ptr };
    var backup_args = std.process.Args.Iterator.init(.{ .vector = backup_argv[0..] });
    try backup(allocator, io, &backup_args);
    try std.testing.expect(pathExists(io, backup_path));

    try restoreFromSourceFile(.{}, allocator, io, backup_path, dst_path, false);

    {
        var restored = try LiteDb.open(allocator, dst_path, .status_only);
        defer restored.close();

        const schema = (try restored.db.getSchemaJson(allocator)) orelse return error.MissingLiteSchemaJson;
        defer allocator.free(schema);
        try std.testing.expect(std.mem.indexOf(u8, schema, "\"required\":[\"title\"]") != null);

        const indexes = try restored.db.listIndexes(allocator);
        defer db_types.freeIndexConfigs(allocator, indexes);
        // `source` also carries the default full-text index `LiteDb.create`
        // provisions, alongside its 4 explicit indexes; both travel through
        // the backup/restore round trip.
        try std.testing.expectEqual(@as(usize, 5), indexes.len);
        var saw_direct_index = false;
        var saw_dense_index = false;
        var saw_sparse_index = false;
        var saw_graph_index = false;
        var saw_default_index = false;
        for (indexes) |index| {
            if (std.mem.eql(u8, index.name, "ft_direct_v1")) {
                saw_direct_index = true;
                try std.testing.expectEqual(db_types.IndexKind.full_text, index.kind);
            } else if (std.mem.eql(u8, index.name, "dense_external_v1")) {
                saw_dense_index = true;
                try std.testing.expectEqual(db_types.IndexKind.dense_vector, index.kind);
            } else if (std.mem.eql(u8, index.name, "sparse_external_v1")) {
                saw_sparse_index = true;
                try std.testing.expectEqual(db_types.IndexKind.sparse_vector, index.kind);
            } else if (std.mem.eql(u8, index.name, "graph_links_v1")) {
                saw_graph_index = true;
                try std.testing.expectEqual(db_types.IndexKind.graph, index.kind);
            } else if (std.mem.eql(u8, index.name, full_text_index_defaults.default_full_text_index_name)) {
                saw_default_index = true;
            }
        }
        try std.testing.expect(saw_direct_index);
        try std.testing.expect(saw_dense_index);
        try std.testing.expect(saw_sparse_index);
        try std.testing.expect(saw_graph_index);
        try std.testing.expect(saw_default_index);

        const enrichments = try restored.db.listEnrichments(allocator);
        defer db_types.freeEnrichmentConfigs(allocator, enrichments);
        try std.testing.expectEqual(@as(usize, 1), enrichments.len);
        try std.testing.expectEqualStrings("body_chunks_v1", enrichments[0].name);
        try std.testing.expectEqual(db_types.EnrichmentKind.chunk, enrichments[0].kind);
        try std.testing.expectEqualStrings("body", enrichments[0].field);
    }

    {
        var restored = try LiteDb.open(allocator, dst_path, .query_readonly);
        defer restored.close();
        const json = try lookupJson(allocator, &restored.db, "doc:backup-roundtrip", "");
        defer allocator.free(json);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"portable backup restore\"") != null);

        const dense = try searchJson(
            allocator,
            &restored.db,
            "{\"embeddings\":{\"dense_external_v1\":[1,0]},\"indexes\":[\"dense_external_v1\"],\"limit\":1}",
        );
        defer allocator.free(dense);
        try std.testing.expect(std.mem.indexOf(u8, dense, "\"doc:backup-roundtrip\"") != null);

        const sparse = try searchJson(
            allocator,
            &restored.db,
            "{\"embeddings\":{\"sparse_external_v1\":{\"indices\":[7,42],\"values\":[1.5,0.5]}},\"indexes\":[\"sparse_external_v1\"],\"limit\":1}",
        );
        defer allocator.free(sparse);
        try std.testing.expect(std.mem.indexOf(u8, sparse, "\"doc:backup-roundtrip\"") != null);

        const graph = try searchJson(
            allocator,
            &restored.db,
            "{\"graph_queries\":{\"neighbors\":{\"index\":\"graph_links_v1\",\"traverse\":{\"start\":{\"keys\":[\"doc:backup-roundtrip\"]},\"edge_types\":[\"links\"],\"max_depth\":1}}},\"limit\":10}",
        );
        defer allocator.free(graph);
        try std.testing.expect(std.mem.indexOf(u8, graph, "\"doc:backup-target\"") != null);

        const hybrid = try searchJson(
            allocator,
            &restored.db,
            "{\"full_text_search\":{\"match\":{\"field\":\"body\",\"text\":\"hybrid alpha\"}},\"embeddings\":{\"dense_external_v1\":[1,0]},\"indexes\":[\"dense_external_v1\"],\"merge_config\":{\"strategy\":\"rrf\"},\"limit\":3}",
        );
        defer allocator.free(hybrid);
        try std.testing.expect(std.mem.indexOf(u8, hybrid, "\"doc:backup-roundtrip\"") != null);
    }

    {
        var empty_target = try LiteDb.create(allocator, import_path, true);
        empty_target.close();
    }
    try importPortableIntoExistingLite(.{}, allocator, io, backup_path, import_path);

    {
        var imported = try LiteDb.open(allocator, import_path, .status_only);
        defer imported.close();

        const schema = (try imported.db.getSchemaJson(allocator)) orelse return error.MissingLiteSchemaJson;
        defer allocator.free(schema);
        try std.testing.expect(std.mem.indexOf(u8, schema, "\"required\":[\"title\"]") != null);

        const indexes = try imported.db.listIndexes(allocator);
        defer db_types.freeIndexConfigs(allocator, indexes);
        // The import replaces the target's catalog wholesale with source's,
        // which includes source's own default full-text index.
        try std.testing.expectEqual(@as(usize, 5), indexes.len);
        try std.testing.expect(indexNamed(indexes, full_text_index_defaults.default_full_text_index_name) != null);

        const enrichments = try imported.db.listEnrichments(allocator);
        defer db_types.freeEnrichmentConfigs(allocator, enrichments);
        try std.testing.expectEqual(@as(usize, 1), enrichments.len);
        try std.testing.expectEqualStrings("body_chunks_v1", enrichments[0].name);
    }

    {
        var locked_empty_target = try LiteDb.create(allocator, locked_import_path, true);
        locked_empty_target.close();
    }
    const locked_tmp_path = try restoreTempPathAlloc(allocator, locked_import_path);
    defer allocator.free(locked_tmp_path);
    {
        var target_lock = try antfly.lite.native.lockWriterPath(allocator, locked_import_path);
        defer target_lock.close();

        try std.testing.expectError(error.WouldBlock, importPortableIntoExistingLite(.{}, allocator, io, backup_path, locked_import_path));
    }
    try std.testing.expect(!pathExists(io, locked_tmp_path));
    {
        var locked_empty_target = try LiteDb.open(allocator, locked_import_path, .status_only);
        defer locked_empty_target.close();
        try std.testing.expect(try lite_restore_staging.isImportTargetEmpty(allocator, &locked_empty_target.db));
    }

    {
        var nonempty = try LiteDb.create(allocator, nonempty_import_path, true);
        defer nonempty.close();
        const json = try batchJson(allocator, &nonempty.db, "{\"inserts\":{\"doc:existing\":{\"title\":\"existing import target\"}}}");
        defer allocator.free(json);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"inserted\":1") != null);
    }
    try std.testing.expectError(error.LiteImportTargetNotEmpty, importPortableIntoExistingLite(.{}, allocator, io, backup_path, nonempty_import_path));

    {
        var nonempty = try LiteDb.open(allocator, nonempty_import_path, .query_readonly);
        defer nonempty.close();
        const json = try lookupJson(allocator, &nonempty.db, "doc:existing", "");
        defer allocator.free(json);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"existing import target\"") != null);
    }
}

test "lite restore replace fails before truncating active writer target" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const src_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/restore-replace-source.aflite", .{tmp.sub_path});
    defer allocator.free(src_path);
    const dst_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/restore-replace-dst.aflite", .{tmp.sub_path});
    defer allocator.free(dst_path);

    {
        var source = try LiteDb.create(allocator, src_path, true);
        defer source.close();
        const json = try batchJson(allocator, &source.db, "{\"inserts\":{\"doc:source\":{\"title\":\"source\"}}}");
        defer allocator.free(json);
    }

    var target = try LiteDb.create(allocator, dst_path, true);
    errdefer target.close();
    {
        const json = try batchJson(allocator, &target.db, "{\"inserts\":{\"doc:target\":{\"title\":\"target survives\"}}}");
        defer allocator.free(json);
    }

    try std.testing.expectError(error.WouldBlock, restoreFromSourceFile(.{}, allocator, io, src_path, dst_path, true));

    const live_json = try lookupJson(allocator, &target.db, "doc:target", "");
    defer allocator.free(live_json);
    try std.testing.expect(std.mem.indexOf(u8, live_json, "\"target survives\"") != null);
    target.close();

    var reopened = try LiteDb.open(allocator, dst_path, .query_readonly);
    defer reopened.close();
    const reopened_json = try lookupJson(allocator, &reopened.db, "doc:target", "");
    defer allocator.free(reopened_json);
    try std.testing.expect(std.mem.indexOf(u8, reopened_json, "\"target survives\"") != null);
}

test "lite import from aflite requires replace for existing target" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const src_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/import-aflite-source.aflite", .{tmp.sub_path});
    defer allocator.free(src_path);
    const dst_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/import-aflite-dst.aflite", .{tmp.sub_path});
    defer allocator.free(dst_path);

    {
        var source = try LiteDb.create(allocator, src_path, true);
        defer source.close();
        const json = try batchJson(allocator, &source.db, "{\"inserts\":{\"doc:source-import\":{\"title\":\"source import\"}}}");
        defer allocator.free(json);
    }

    {
        var target = try LiteDb.create(allocator, dst_path, true);
        defer target.close();
        const json = try batchJson(allocator, &target.db, "{\"inserts\":{\"doc:target-import\":{\"title\":\"target import survives\"}}}");
        defer allocator.free(json);
    }

    try std.testing.expectError(error.AfliteImportRequiresReplace, importFromSourceFile(.{}, allocator, io, src_path, dst_path, false));

    {
        var target = try LiteDb.open(allocator, dst_path, .query_readonly);
        defer target.close();
        const json = try lookupJson(allocator, &target.db, "doc:target-import", "");
        defer allocator.free(json);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"target import survives\"") != null);
    }

    try importFromSourceFile(.{}, allocator, io, src_path, dst_path, true);

    {
        var replaced = try LiteDb.open(allocator, dst_path, .query_readonly);
        defer replaced.close();
        const source_json = try lookupJson(allocator, &replaced.db, "doc:source-import", "");
        defer allocator.free(source_json);
        try std.testing.expect(std.mem.indexOf(u8, source_json, "\"source import\"") != null);

        const target_json = try lookupJson(allocator, &replaced.db, "doc:target-import", "");
        defer allocator.free(target_json);
        try std.testing.expect(std.mem.indexOf(u8, target_json, "\"found\":false") != null);
    }
}

test "lite restore rejects same existing aflite through different path spelling" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const src_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/restore-self.aflite", .{tmp.sub_path});
    defer allocator.free(src_path);
    const nested_dir = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/nested", .{tmp.sub_path});
    defer allocator.free(nested_dir);
    const alias_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/nested/../restore-self.aflite", .{tmp.sub_path});
    defer allocator.free(alias_path);

    try fs_paths.createDirPathPortable(io, nested_dir);
    {
        var source = try LiteDb.create(allocator, src_path, true);
        defer source.close();
        const json = try batchJson(allocator, &source.db, "{\"inserts\":{\"doc:self\":{\"title\":\"self restore rejected\"}}}");
        defer allocator.free(json);
    }

    try std.testing.expectError(error.InvalidArguments, restoreFromSourceFile(.{}, allocator, io, src_path, alias_path, true));

    var reopened = try LiteDb.open(allocator, src_path, .query_readonly);
    defer reopened.close();
    const json = try lookupJson(allocator, &reopened.db, "doc:self", "");
    defer allocator.free(json);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"self restore rejected\"") != null);
}

test "lite snapshot rejects same existing aflite through different path spelling" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const src_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/snapshot-self.aflite", .{tmp.sub_path});
    defer allocator.free(src_path);
    const nested_dir = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/nested", .{tmp.sub_path});
    defer allocator.free(nested_dir);
    const alias_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/nested/../snapshot-self.aflite", .{tmp.sub_path});
    defer allocator.free(alias_path);

    try fs_paths.createDirPathPortable(io, nested_dir);
    {
        var source = try LiteDb.create(allocator, src_path, true);
        defer source.close();
        const json = try batchJson(allocator, &source.db, "{\"inserts\":{\"doc:self-snapshot\":{\"title\":\"self snapshot rejected\"}}}");
        defer allocator.free(json);
    }

    try std.testing.expectError(error.InvalidArguments, snapshotStableAflite(null, allocator, io, src_path, .{ .out_path = alias_path, .replace = true }));

    var reopened = try LiteDb.open(allocator, src_path, .query_readonly);
    defer reopened.close();
    const json = try lookupJson(allocator, &reopened.db, "doc:self-snapshot", "");
    defer allocator.free(json);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"self snapshot rejected\"") != null);
}

test "lite backup refuses to publish a partial database with named tables" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/named.aflite", .{tmp.sub_path}, 0);
    defer a.free(path);
    const keyring = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/keys.json", .{tmp.sub_path}, 0);
    defer a.free(keyring);
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"test","keys":[{"id":"test","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const incoming = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/incoming.afb", .{tmp.sub_path});
    defer a.free(incoming);
    {
        var source = try LiteDb.create(a, path, true);
        defer source.close();
        var archive: std.ArrayList(u8) = .empty;
        defer archive.deinit(a);
        try portable_backup.exportPortable(a, source.db.core.store, &archive);
        try tmp.dir.writeFile(io, .{ .sub_path = "incoming.afb", .data = archive.items });
        // Keep the root empty; every user document lives in the named table.
        const named = try source.backend.runtimeStoreForNamespace("embedded/tables/2");
        const document_key = try @import("../storage/internal_keys.zig").documentKeyAlloc(a, "confidential");
        defer a.free(document_key);
        {
            var rows = try named.beginWrite();
            errdefer rows.abort();
            try rows.put(document_key, "{\"value\":\"preserve\"}");
            try rows.commit();
        }
        var write = try source.backend.native_runtime_store.?.beginWrite();
        errdefer write.abort();
        try write.put(@import("../storage/lite/embedded_catalog.zig").key,
            \\{"next_id":3,"tables":[{"id":2,"name":"patients"}]}
        );
        try write.commit();
        try std.testing.expect(!(try lite_restore_staging.isImportTargetEmpty(a, &source.db)));
    }
    try std.testing.expectError(error.LiteImportTargetNotEmpty, importPortableIntoExistingLite(.{}, a, io, incoming, path));
    try std.testing.expectError(error.UnsupportedEmbeddedLiteTables, lite_restore_staging.stageAfliteRestoreBackupWithOptions(
        a,
        path,
        "destination",
        "copy",
        "file:///unused",
        .{ .staging_dir = std.fs.path.dirname(path) },
    ));
    for ([_]bool{ false, true }) |encrypted| {
        const suffix = if (encrypted) "afe" else "afb";
        const output = try std.fmt.allocPrintSentinel(a, "{s}.{s}", .{ path, suffix }, 0);
        defer a.free(output);
        const argv = [_][*:0]const u8{ path.ptr, "--out", output.ptr, "--keyring", keyring.ptr };
        var args = std.process.Args.Iterator.init(.{ .vector = argv[0..if (encrypted) @as(usize, 5) else 3] });
        try std.testing.expectError(error.UnsupportedEmbeddedLiteTables, backup(a, io, &args));
        try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, output, .{}));
    }
}

test "lite offline portable backup rejects standalone-adopted artifacts" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/adopted-backup.aflite", .{tmp.sub_path});
    defer allocator.free(path);

    var lite = try LiteDb.create(allocator, path, true);
    defer lite.close();
    try ensureOfflinePortableBackupSupported(&lite);
    try ensureOfflineRootOnlyOperationSupported(&lite);
    try lite.backend.adoptEmbeddedRootAsNamespace("group-42/table-db");
    try std.testing.expectError(
        error.StandaloneLitePortableBackupRequiresApi,
        ensureOfflinePortableBackupSupported(&lite),
    );

    // Fresh standalone artifacts without an adopted embedded root must also
    // reject the root-only offline archive path.
    var fresh_tmp = std.testing.tmpDir(.{});
    defer fresh_tmp.cleanup();
    const fresh_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/standalone-backup.aflite", .{fresh_tmp.sub_path});
    defer allocator.free(fresh_path);
    var fresh = try LiteDb.create(allocator, fresh_path, true);
    defer fresh.close();
    try fresh.backend.markStandaloneArtifact();
    try std.testing.expectError(
        error.StandaloneLitePortableBackupRequiresApi,
        ensureOfflinePortableBackupSupported(&fresh),
    );
    try std.testing.expectError(
        error.StandaloneLiteCatalogRequiresApi,
        ensureOfflineRootOnlyOperationSupported(&fresh),
    );
}

test "lite restore malformed backup leaves target untouched" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const backup_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/malformed.afb", .{tmp.sub_path});
    defer allocator.free(backup_path);
    const logical_malformed_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/logical-malformed.afb", .{tmp.sub_path});
    defer allocator.free(logical_malformed_path);
    const dst_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/restore-malformed-dst.aflite", .{tmp.sub_path});
    defer allocator.free(dst_path);
    const missing_dst_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/restore-malformed-missing.aflite", .{tmp.sub_path});
    defer allocator.free(missing_dst_path);
    const dst_tmp_path = try restoreTempPathAlloc(allocator, dst_path);
    defer allocator.free(dst_tmp_path);
    const missing_tmp_path = try restoreTempPathAlloc(allocator, missing_dst_path);
    defer allocator.free(missing_tmp_path);

    try writeFileAtomically(allocator, io, backup_path, "not an afb");
    {
        var malformed = std.ArrayList(u8).empty;
        defer malformed.deinit(allocator);
        try backup_codec.writeHeader(&malformed, allocator, .{
            // Exercise malformed logical AFB1 payload validation. AFB2 must
            // start with its bundle manifest and correctly rejects this shape
            // earlier as InvalidBackupManifest.
            .format_version = backup_codec.legacy_format_version,
            .flags = 0,
            .created_at_ns = 0,
            .backup_id = @as([16]u8, @splat(0)),
            .table_count = 1,
            .shard_count = 1,
        });
        const malformed_doc_payload = [_]u8{ 1, 0, 0, 0 };
        try backup_codec.writeBlock(&malformed, allocator, .document_batch, &malformed_doc_payload);
        try writeFileAtomically(allocator, io, logical_malformed_path, malformed.items);
    }
    {
        var target = try LiteDb.create(allocator, dst_path, true);
        defer target.close();
        const json = try batchJson(allocator, &target.db, "{\"inserts\":{\"doc:target\":{\"title\":\"target survives malformed restore\"}}}");
        defer allocator.free(json);
    }

    try std.testing.expectError(error.EndOfStream, restoreFromSourceFile(.{}, allocator, io, backup_path, dst_path, true));
    try std.testing.expect(!pathExists(io, dst_tmp_path));

    {
        var reopened = try LiteDb.open(allocator, dst_path, .query_readonly);
        defer reopened.close();
        const json = try lookupJson(allocator, &reopened.db, "doc:target", "");
        defer allocator.free(json);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"target survives malformed restore\"") != null);
    }

    try std.testing.expectError(error.Truncated, restoreFromSourceFile(.{}, allocator, io, logical_malformed_path, dst_path, true));
    try std.testing.expect(!pathExists(io, dst_tmp_path));

    {
        var reopened = try LiteDb.open(allocator, dst_path, .query_readonly);
        defer reopened.close();
        const json = try lookupJson(allocator, &reopened.db, "doc:target", "");
        defer allocator.free(json);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"target survives malformed restore\"") != null);
    }

    try std.testing.expectError(error.EndOfStream, restoreFromSourceFile(.{}, allocator, io, backup_path, missing_dst_path, false));
    try std.testing.expect(!pathExists(io, missing_dst_path));
    try std.testing.expect(!pathExists(io, missing_tmp_path));
}

test "lite status json includes pending work" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/status-pending.aflite", .{tmp.sub_path});
    defer allocator.free(path);

    var lite = try LiteDb.create(allocator, path, true);
    defer lite.close();

    // `create` already provisions the default full-text index, so this uses
    // a distinct name to add a second one and exercise pending-work status.
    const index_json =
        \\{"name":"status_pending_ft_v1","kind":"full_text","config_json":"{}"}
    ;
    var parsed = try std.json.parseFromSlice(db_types.IndexConfig, allocator, index_json, .{
        .ignore_unknown_fields = true,
    });
    defer parsed.deinit();
    try lite.db.addIndex(parsed.value);

    const batch_response = try batchJson(allocator, &lite.db, "{\"inserts\":{\"doc:status-pending\":{\"body\":\"pending work visible\"}}}");
    defer allocator.free(batch_response);
    try std.testing.expect(std.mem.indexOf(u8, batch_response, "\"inserted\":1") != null);

    const json = try statusJson(allocator, &lite, .native);
    defer allocator.free(json);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"storage\":") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"format\":\"aflite\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"engine\":\"native_single_file\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"primary_layout\":\"native_document_pages\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"replay_layout\":\"native_replay_lanes_in_document_catalog\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"index_layout\":\"native_index_catalog_pages\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"index_layout\":\"lsm") == null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"index_namespace\":\"__antfly_lite\"") != null);
    const expected_format_version = try std.fmt.allocPrint(allocator, "\"format_version\":{d}", .{antfly.lite.native.segmented_redo_format_version | antfly.lite.native.sealed_redo_format_bit | antfly.lite.native.sealed_tail_format_bit | antfly.lite.native.versioned_text_format_bit});
    defer allocator.free(expected_format_version);
    try std.testing.expect(std.mem.indexOf(u8, json, expected_format_version) != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"page_size\":4096") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"fsync\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"active_checkpoint\":") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"checkpoint_sequence\":") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"stats\":") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"pending_work\":") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"inference\":") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"mode\":\"caller_supplied_or_disabled\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"configured\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"remote_provider_configured\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"local_runtime_configured\":false") != null);
    const native_local_runtime_available = antfly.lite.backend.capabilitiesForProfile(.native).local_inference_runtime;
    try std.testing.expect(std.mem.indexOf(u8, json, if (native_local_runtime_available) "\"local_runtime_available\":true" else "\"local_runtime_available\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"capabilities\":") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"manual_maintenance\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"background_enrichment_runtime\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"inference_mode\":\"caller_supplied_or_disabled\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"no_inference_configured_ok\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"caller_supplied_artifacts\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, if (native_local_runtime_available) "\"local_inference_runtime\":true" else "\"local_inference_runtime\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"raft_replication\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"cluster_placement\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"cross_node_joins\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"remote_shard_fanout\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"distributed_transaction_coordination\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"cluster_heartbeat_status_aggregation\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"has_async_indexes\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"derived_target_sequence\":") != null);
}

test "lite status rejects internal bridge aflite files" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/status-internal-bridge.aflite", .{tmp.sub_path});
    defer allocator.free(path);
    const path_z = try allocator.dupeSentinel(u8, path, 0);
    defer allocator.free(path_z);

    {
        var handle = try antfly.lite.backend.Handle.open(allocator, path, .{ .engine = .bridge_lsm_container });
        defer handle.deinit();
    }

    var argv = [_][*:0]const u8{path_z.ptr};
    var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    try std.testing.expectError(error.TruncatedNativeHeader, status(null, allocator, std.testing.io, &args));
}

test "lite writer close syncs unsynced batch before readonly reopen" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/writer-close-sync.aflite", .{tmp.sub_path});
    defer allocator.free(path);

    {
        var lite = try LiteDb.create(allocator, path, true);
        defer lite.close();

        const batch_response = try batchJson(allocator, &lite.db,
            \\{"inserts":{"doc:writer-close-sync":{"body":"close persists unsynced batch"}}}
        );
        defer allocator.free(batch_response);
        try std.testing.expect(std.mem.indexOf(u8, batch_response, "\"inserted\":1") != null);
    }

    {
        var reopened = try LiteDb.open(allocator, path, .query_readonly);
        defer reopened.close();

        const lookup_response = try lookupJson(allocator, &reopened.db, "doc:writer-close-sync", "");
        defer allocator.free(lookup_response);
        try std.testing.expect(std.mem.indexOf(u8, lookup_response, "\"close persists unsynced batch\"") != null);
    }
}

test "lite full text query survives writer close and readonly reopen" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/query-reopen.aflite", .{tmp.sub_path});
    defer allocator.free(path);

    {
        var lite = try LiteDb.create(allocator, path, true);
        defer lite.close();

        try lite.db.addIndex(.{
            .name = "ft_body",
            .kind = .full_text,
            .config_json = "{}",
        });

        const batch_response = try batchJson(allocator, &lite.db,
            \\{"inserts":{"doc:query-reopen":{"body":"native lite full text"}},"sync_level":"full_index"}
        );
        defer allocator.free(batch_response);
        try std.testing.expect(std.mem.indexOf(u8, batch_response, "\"inserted\":1") != null);
    }

    {
        var reopened = try LiteDb.open(allocator, path, .query_readonly);
        defer reopened.close();

        const query_response = try searchJson(allocator, &reopened.db,
            \\{"full_text_search":{"match":{"field":"body","text":"full text"}},"limit":1}
        );
        defer allocator.free(query_response);
        try std.testing.expect(std.mem.indexOf(u8, query_response, "\"doc:query-reopen\"") != null);
    }
}

test "lite compact drains text merges before vacuuming aflite file" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/compact-text.aflite", .{tmp.sub_path});
    defer allocator.free(path);

    {
        var lite = try LiteDb.create(allocator, path, true);
        defer lite.close();

        try lite.db.addIndex(.{
            .name = "ft_body",
            .kind = .full_text,
            .config_json = "{}",
        });

        const batch_response = try batchJson(allocator, &lite.db,
            \\{"inserts":{"doc:compact:a":{"body":"native lite compact alpha"},"doc:compact:b":{"body":"native lite compact beta"}},"sync_level":"full_index"}
        );
        defer allocator.free(batch_response);
        try std.testing.expect(std.mem.indexOf(u8, batch_response, "\"inserted\":2") != null);

        const report = try compactLite(&lite);
        try std.testing.expect(report.compacted);
        try std.testing.expect(report.vacuum.after_size <= report.vacuum.before_size);
    }

    {
        var reopened = try LiteDb.open(allocator, path, .query_readonly);
        defer reopened.close();

        const query_response = try searchJson(allocator, &reopened.db,
            \\{"full_text_search":{"match":{"field":"body","text":"compact alpha"}},"limit":1}
        );
        defer allocator.free(query_response);
        try std.testing.expect(std.mem.indexOf(u8, query_response, "\"doc:compact:a\"") != null);
    }
}

test "lite snapshot deadline options reject duplicates and bound portable imports" {
    const duplicate = [_][*:0]const u8{ "--out", "result.aflite", "--deadline-ms", "5", "--deadline-ms", "10" };
    var args = std.process.Args.Iterator.init(.{ .vector = &duplicate });
    try std.testing.expectError(error.DuplicateArgument, parseSnapshotOptions(&args));
    var backup_args = std.process.Args.Iterator.init(.{ .vector = &duplicate });
    try std.testing.expectError(error.DuplicateArgument, parseArchiveOptions(&backup_args, .backup));
    const rotate = [_][*:0]const u8{ "missing.aflite", "--deadline-ms", "0" };
    var rotate_args = std.process.Args.Iterator.init(.{ .vector = &rotate });
    try std.testing.expectError(error.InvalidArguments, rotateFileKey(null, std.testing.allocator, std.testing.io, &rotate_args, .encrypt));
    const portable = [_][*:0]const u8{ "--from", "source.afb", "--deadline-ms", "10" };
    var import_args = std.process.Args.Iterator.init(.{ .vector = &portable });
    const opts = try parseArchiveOptions(&import_args, .import);
    const protection = try opts.restoreProtection(std.testing.io, null);
    try std.testing.expect(protection.budget.?.deadline_ns != null);
    const physical = [_][*:0]const u8{ "--from", "source.aflite", "--max-copy-bytes", "1024", "--deadline-ms", "5" };
    var physical_args = std.process.Args.Iterator.init(.{ .vector = &physical });
    const physical_opts = try parseArchiveOptions(&physical_args, .import);
    const limited = try physical_opts.restoreProtection(std.testing.io, null);
    try std.testing.expectEqual(@as(u64, 1024), limited.max_copy_bytes.?);
    try requireRestoreArchive(physical_opts.path, limited);
    try std.testing.expectError(error.InvalidArguments, requireRestoreArchive("source.afb", limited));
    try std.testing.expectError(error.InvalidArguments, requireRestoreArchive("source.afe", limited));
    const duplicate_limit = [_][*:0]const u8{ "--out", "dest.aflite", "--max-copy-bytes", "1024", "--max-copy-bytes", "512" };
    var dup_args = std.process.Args.Iterator.init(.{ .vector = &duplicate_limit });
    try std.testing.expectError(error.DuplicateArgument, parseSnapshotOptions(&dup_args));
    const invalid_limit = [_][*:0]const u8{ "missing.aflite", "--max-copy-bytes", "0" };
    var invalid_args = std.process.Args.Iterator.init(.{ .vector = &invalid_limit });
    try std.testing.expectError(error.InvalidArguments, rotateFileKey(null, std.testing.allocator, std.testing.io, &invalid_args, .encrypt));
}

test "lite portable import cancellation and encrypted restore deadlines discard staging and allow retry" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const source = try std.fmt.allocPrintSentinel(a, "{s}/source.aflite", .{root}, 0);
    defer a.free(source);
    const keyring = try std.fmt.allocPrintSentinel(a, "{s}/keys", .{root}, 0);
    defer a.free(keyring);
    try tmp.dir.writeFile(io, .{ .sub_path = "keys", .data =
        \\{"active":"test","keys":[{"id":"test","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    {
        var lite = try LiteDb.create(a, source, true);
        defer lite.close();
        const result = try batchJson(a, &lite.db,
            \\{"inserts":{"doc:retry":{"title":"recovered after interruption"}}}
        );
        defer a.free(result);
    }
    const Probe = struct {
        threadlocal var dir: std.Io.Dir = undefined;
        threadlocal var archive: std.Io.File = undefined;
        threadlocal var interrupted: bool = false;
        threadlocal var output: []const u8 = undefined;
        threadlocal var expire_before_commit: bool = false;
        fn exporting() !bool {
            const listing = try dir.openDir(std.testing.io, ".", .{ .iterate = true });
            defer listing.close(std.testing.io);
            var entries = listing.iterate();
            while (try entries.next(std.testing.io)) |entry| {
                if (std.mem.indexOf(u8, entry.name, ".partial-") != null) return true;
            }
            return false;
        }
        fn exportNow(_: ?*anyopaque, clock: std.Io.Clock) std.Io.Timestamp {
            if (clock != .awake) return clock.now(std.testing.io);
            const expired = if (expire_before_commit) (exporting() catch false) else pathExists(std.testing.io, output);
            if (expired) interrupted = true;
            return .{ .nanoseconds = if (interrupted) std.time.ns_per_ms else 0 };
        }
        fn staged() !bool {
            const listing = try dir.openDir(std.testing.io, ".", .{ .iterate = true });
            defer listing.close(std.testing.io);
            var entries = listing.iterate();
            while (try entries.next(std.testing.io)) |entry| {
                if (std.mem.startsWith(u8, entry.name, ".antfly-lite-restore-")) return true;
            }
            return false;
        }
        fn stop(_: ?*anyopaque) std.Io.Cancelable!void {
            // Deliver a one-shot cancellation only after staging begins.
            if (interrupted or !(staged() catch false)) return;
            interrupted = true;
            return error.Canceled;
        }
        fn now(_: ?*anyopaque, clock: std.Io.Clock) std.Io.Timestamp {
            if (clock != .awake) return clock.now(std.testing.io);
            // Only the authenticated reader holds this shared lock. Reaching
            // the deadline here requires its checked cross-archive token.
            if (!interrupted and (staged() catch false)) {
                const exclusive = archive.tryLock(std.testing.io, .exclusive) catch return .{ .nanoseconds = 0 };
                if (exclusive) archive.unlock(std.testing.io) else interrupted = true;
            }
            return .{ .nanoseconds = if (interrupted) std.time.ns_per_ms else 0 };
        }
    };
    Probe.dir = tmp.dir;
    for ([_]bool{ false, true }) |encrypted| {
        const suffix = if (encrypted) "afe" else "afb";
        const path = try std.fmt.allocPrintSentinel(a, "{s}/archive.{s}", .{ root, suffix }, 0);
        defer a.free(path);
        const target = try std.fmt.allocPrintSentinel(a, "{s}/{s}.aflite", .{ root, suffix }, 0);
        defer a.free(target);
        var empty = try LiteDb.create(a, target, true);
        empty.close();
        const original = try std.Io.Dir.cwd().statFile(io, target, .{});
        const argv = [_][*:0]const u8{ source.ptr, "--out", path.ptr, "--deadline-ms", "1", "--keyring", keyring.ptr };
        const export_args = argv[0..if (encrypted) @as(usize, 7) else 5];
        var export_io = io;
        var export_vtable = io.vtable.*;
        export_vtable.now = Probe.exportNow;
        export_io.vtable = &export_vtable;
        Probe.interrupted = false;
        Probe.output = path;
        Probe.expire_before_commit = true;
        var canceled = std.process.Args.Iterator.init(.{ .vector = export_args });
        try std.testing.expectError(error.DeadlineExceeded, backup(a, export_io, &canceled));
        try std.testing.expect(Probe.interrupted);
        try std.testing.expect(!(try Probe.exporting()));
        try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().statFile(io, path, .{}));
        // Once the new archive is linked, success must survive a late deadline.
        Probe.interrupted = false;
        Probe.expire_before_commit = false;
        var args = std.process.Args.Iterator.init(.{ .vector = export_args });
        try backup(a, export_io, &args);
        const archive_stat = try std.Io.Dir.cwd().statFile(io, path, .{});
        Probe.interrupted = false;
        var controlled = io;
        var vtable = io.vtable.*;
        controlled.vtable = &vtable;
        if (encrypted) {
            Probe.archive = try std.Io.Dir.cwd().openFile(io, path, .{ .mode = .read_write });
            defer Probe.archive.close(io);
            vtable.now = Probe.now;
            const restore_argv = [_][*:0]const u8{ path.ptr, "--out", target.ptr, "--replace", "--keyring", keyring.ptr, "--deadline-ms", "1" };
            var restore_args = std.process.Args.Iterator.init(.{ .vector = &restore_argv });
            try std.testing.expectError(error.DeadlineExceeded, restore(a, controlled, &restore_args));
            try std.testing.expect(try Probe.archive.tryLock(io, .exclusive));
            Probe.archive.unlock(io);
        } else {
            vtable.checkCancel = Probe.stop;
            const import_argv = [_][*:0]const u8{ target.ptr, "--from", path.ptr };
            var import_args = std.process.Args.Iterator.init(.{ .vector = &import_argv });
            try std.testing.expectError(error.Canceled, importBackup(null, a, controlled, &import_args));
        }
        try std.testing.expect(Probe.interrupted);
        try std.testing.expect(!try Probe.staged());
        try backup_files.verifySourcePath(io, target, original);
        try backup_files.verifySourcePath(io, path, archive_stat);
        try importFromSourceFile(.{ .archive_keyring = if (encrypted) keyring else null }, a, io, path, target, false);
        var restored = try LiteDb.open(a, target, .query_readonly);
        defer restored.close();
        const result = try lookupJson(a, &restored.db, "doc:retry", "");
        defer a.free(result);
        try std.testing.expect(std.mem.indexOf(u8, result, "recovered after interruption") != null);
    }
}

test "lite snapshot command stops a partial copy on cancellation or deadline before replacing the destination" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const source = try std.fmt.allocPrintSentinel(a, "{s}/source.aflite", .{root}, 0);
    defer a.free(source);
    const target = try std.fmt.allocPrintSentinel(a, "{s}/copy.aflite", .{root}, 0);
    defer a.free(target);
    {
        var file = try antfly.lite.native.NativeFile.createWithIo(a, io, source, .{});
        defer file.close();
        const payload = try a.alloc(u8, 2 * 1024 * 1024);
        defer a.free(payload);
        @memset(payload, 'x');
        try file.putDocument("large", payload);
    }
    try tmp.dir.writeFile(io, .{ .sub_path = "copy.aflite", .data = "existing destination" });
    const original = try tmp.dir.statFile(io, "copy.aflite", .{});
    const source_size = (try tmp.dir.statFile(io, "source.aflite", .{})).size;
    const Probe = struct {
        threadlocal var dir: std.Io.Dir = undefined;
        threadlocal var copied: u64 = 0;
        fn pendingSize() !?u64 {
            const listing = try dir.openDir(std.testing.io, ".", .{ .iterate = true });
            defer listing.close(std.testing.io);
            var entries = listing.iterate();
            while (try entries.next(std.testing.io)) |entry| {
                if (std.mem.startsWith(u8, entry.name, "copy.aflite.tmp-aflite-snapshot-"))
                    return (try listing.statFile(std.testing.io, entry.name, .{})).size;
            }
            return null;
        }
        fn inProgress() bool {
            copied = (pendingSize() catch return false) orelse return false;
            return copied != 0;
        }
        fn stop(_: ?*anyopaque) std.Io.Cancelable!void {
            if (inProgress()) return error.Canceled;
        }
        fn now(_: ?*anyopaque, clock: std.Io.Clock) std.Io.Timestamp {
            if (clock != .awake) return clock.now(std.testing.io);
            return .{ .nanoseconds = if (inProgress()) std.time.ns_per_ms else 0 };
        }
    };
    Probe.dir = tmp.dir;
    for ([_]bool{ false, true }) |deadline| {
        Probe.copied = 0;
        var controlled = io;
        var vtable = io.vtable.*;
        if (deadline) vtable.now = Probe.now else vtable.checkCancel = Probe.stop;
        controlled.vtable = &vtable;
        const argv = [_][*:0]const u8{ source.ptr, "--out", target.ptr, "--replace", "--deadline-ms", "1" };
        const count: usize = if (deadline) argv.len else 4;
        var args = std.process.Args.Iterator.init(.{ .vector = argv[0..count] });
        try std.testing.expectError(if (deadline) error.DeadlineExceeded else error.Canceled, snapshot(null, a, controlled, &args));
        try std.testing.expect(Probe.copied > 0 and Probe.copied < source_size);
        try std.testing.expect(try Probe.pendingSize() == null);
        try backup_files.verifySourcePath(io, target, original);
    }
}

test "lite snapshot copies stable aflite prefix without source tail" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const src_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/snapshot-source.aflite", .{tmp.sub_path});
    defer allocator.free(src_path);
    const snapshot_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/snapshot-copy.aflite", .{tmp.sub_path});
    defer allocator.free(snapshot_path);

    {
        var source = try LiteDb.create(allocator, src_path, true);
        const json = try batchJson(allocator, &source.db, "{\"inserts\":{\"doc:lite-snapshot\":{\"title\":\"stable snapshot\"}}}");
        defer allocator.free(json);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"inserted\":1") != null);
        // Close (and sync) before measuring the file so the default
        // full-text index's own indexing work for this insert -- which
        // `close` flushes -- is already durable. Otherwise the size
        // captured here undercounts the final checkpoint's prefix and the
        // "tail" bytes appended below land on live pages instead of past
        // them, corrupting the file instead of appending harmless tail data.
        source.close();
    }
    const source_size = blk: {
        var source_file = try std.Io.Dir.cwd().openFile(io, src_path, .{ .mode = .read_only });
        defer source_file.close(io);
        break :blk (try source_file.stat(io)).size;
    };

    {
        var file = try std.Io.Dir.cwd().openFile(io, src_path, .{ .mode = .read_write });
        defer file.close(io);
        try file.writePositionalAll(io, "tail", source_size);
    }

    const source_report = try antfly.lite.backend.checkFile(allocator, src_path);
    try std.testing.expect(!source_report.valid);
    try std.testing.expectEqualStrings("tail_bytes", source_report.issue.?);

    try snapshotStableAflite(null, allocator, io, src_path, .{ .out_path = snapshot_path });

    const snapshot_report = try antfly.lite.backend.checkFile(allocator, snapshot_path);
    try std.testing.expect(snapshot_report.valid);
    try std.testing.expectEqual(@as(u64, 0), snapshot_report.tail_bytes);

    var snapshot_db = try LiteDb.open(allocator, snapshot_path, .query_readonly);
    defer snapshot_db.close();
    const json = try lookupJson(allocator, &snapshot_db.db, "doc:lite-snapshot", "");
    defer allocator.free(json);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"stable snapshot\"") != null);
}

test "lite promote stages portable afb and table manifest" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const src_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/promote-src.aflite", .{tmp.sub_path});
    defer allocator.free(src_path);
    const cwd_tmp = try std.Io.Dir.cwd().realPathFileAlloc(io, ".zig-cache/tmp", allocator);
    defer allocator.free(cwd_tmp);
    const backup_root = try std.fmt.allocPrint(allocator, "{s}/{s}/promote-backups", .{ cwd_tmp, tmp.sub_path });
    defer allocator.free(backup_root);
    const location = try std.fmt.allocPrint(allocator, "file://{s}", .{backup_root});
    defer allocator.free(location);

    const schema_json =
        \\{"version":0,"default_type":"doc","enforce_types":false,"document_schemas":{"doc":{"schema":{"type":"object","additionalProperties":true}}}}
    ;
    const enrichment_json = "{\"name\":\"promote_chunks_v1\",\"kind\":\"chunk\",\"field\":\"body\",\"chunk_size\":192,\"chunk_overlap\":24}";
    const index_json = "{\"name\":\"promote_ft_body\",\"kind\":\"full_text\",\"config_json\":\"{\\\"chunk_name\\\":\\\"promote_chunks_v1\\\"}\"}";

    {
        var source = try LiteDb.create(allocator, src_path, true);
        defer source.close();

        try source.db.setSchemaJson(allocator, schema_json);

        var enrichment = try std.json.parseFromSlice(db_types.EnrichmentConfig, allocator, enrichment_json, .{
            .ignore_unknown_fields = true,
        });
        defer enrichment.deinit();
        try source.db.addEnrichment(enrichment.value);

        var index = try std.json.parseFromSlice(db_types.IndexConfig, allocator, index_json, .{
            .ignore_unknown_fields = true,
        });
        defer index.deinit();
        try source.db.addIndex(index.value);

        const json = try batchJson(allocator, &source.db, "{\"inserts\":{\"doc:promote\":{\"title\":\"portable promote\"}}}");
        defer allocator.free(json);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"inserted\":1") != null);
    }

    var staged = try lite_restore_staging.stageAfliteRestoreBackup(allocator, src_path, "docs", "lite-promote-test", location);
    defer staged.deinit(allocator);
    try std.testing.expectEqualStrings("lite-promote-test", staged.backup_id);
    try std.testing.expectEqualStrings("lite-promote-test.afb", staged.snapshot_path);

    var backup_location = try antfly.public_api.backups.openBackupLocation(allocator, location);
    defer backup_location.deinit(allocator);
    var manifest = try antfly.public_api.backups.readManifestFromLocation(allocator, &backup_location, "lite-promote-test");
    defer manifest.deinit(allocator);
    try std.testing.expectEqualStrings("docs", manifest.table_name);
    try std.testing.expectEqualStrings(schema_json, manifest.schema_json);
    try std.testing.expectEqual(@as(usize, 1), manifest.shards.len);
    try std.testing.expectEqualStrings("lite-promote-test.afb", manifest.shards[0].snapshot_path);
    try std.testing.expect(std.mem.indexOf(u8, manifest.indexes_json, "\"promote_ft_body\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest.indexes_json, "\"enrichments\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest.indexes_json, "\"promote_chunks_v1\"") != null);

    var parsed_indexes = try std.json.parseFromSlice(std.json.Value, allocator, manifest.indexes_json, .{});
    defer parsed_indexes.deinit();
    try std.testing.expect(parsed_indexes.value == .object);
    try std.testing.expect(parsed_indexes.value.object.get("promote_ft_body") != null);
    const enrichments = parsed_indexes.value.object.get("enrichments") orelse return error.TestExpectedEqual;
    try std.testing.expect(enrichments == .array);
    try std.testing.expectEqual(@as(usize, 1), enrichments.array.items.len);

    const afb_path = try std.fmt.allocPrint(allocator, "{s}/lite-promote-test.afb", .{backup_root});
    defer allocator.free(afb_path);
    const portable = try std.Io.Dir.cwd().readFileAlloc(io, afb_path, allocator, .limited(max_afb_file_bytes));
    defer allocator.free(portable);
    try std.testing.expect(portable.len > 0);
}

test "lite promote helper stages backup then submits normal restore request" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const src_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/promote-command-src.aflite", .{tmp.sub_path});
    defer allocator.free(src_path);
    const cwd_tmp = try std.Io.Dir.cwd().realPathFileAlloc(io, ".zig-cache/tmp", allocator);
    defer allocator.free(cwd_tmp);
    const backup_root = try std.fmt.allocPrint(allocator, "{s}/{s}/promote-command-backups", .{ cwd_tmp, tmp.sub_path });
    defer allocator.free(backup_root);
    const location = try std.fmt.allocPrint(allocator, "file://{s}", .{backup_root});
    defer allocator.free(location);

    {
        var source = try LiteDb.create(allocator, src_path, true);
        defer source.close();

        const json = try batchJson(allocator, &source.db, "{\"inserts\":{\"doc:promote-command\":{\"title\":\"restore request\"}}}");
        defer allocator.free(json);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"inserted\":1") != null);
    }

    const location_z = try allocator.dupeSentinel(u8, location, 0);
    defer allocator.free(location_z);
    const argv = [_][*:0]const u8{ "--target", "http://restore.test", "--table", "docs", "--connection", "local-reader", "--backup-id", "lite-promote-command", "--location", location_z.ptr, "--deadline-ms", "1", "--wait-timeout", "17" };
    var args = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    var opts = try parsePromoteOptions(allocator, src_path, &args);
    defer opts.deinit(allocator);
    try std.testing.expectEqual(@as(u64, 1), opts.deadline_ms.?);
    try std.testing.expectEqual(@as(u64, 17000), opts.wait_timeout_ms);

    const Capture = struct {
        called: bool = false,
        table: []const u8 = "",
        backup_id: []const u8 = "",
        location: []const u8 = "",
        connection: []const u8 = "",

        pub fn restore(ctx: *anyopaque, allocator_inner: Allocator, table: []const u8, request: antfly_client.types.RestoreRequest, _: ?[]const u8) !PromoteRestoreAcceptance {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.called = true;
            self.table = table;
            self.backup_id = request.backup_id;
            self.location = request.location;
            self.connection = request.connection;
            const job: antfly_client.types.RestoreJob = .{
                .job_id = "9223372036854775807",
                .attempt_id = 1,
                .scope = "table",
                .table_name = table,
                .backup_id = request.backup_id,
                .table_manifest_sha256 = request.table_manifest_sha256,
                .phase = "queued",
                .cancel_requested = false,
                .durability_pending_table_count = 0,
                .published_table_count = 0,
                .completed_table_count = 0,
                .created_at_ms = 1,
                .updated_at_ms = 1,
            };
            const encoded = try std.json.Stringify.valueAlloc(allocator_inner, job, .{});
            defer allocator_inner.free(encoded);
            return .{
                .status_code = 202,
                .allocator = allocator_inner,
                .data = try std.json.parseFromSlice(antfly_client.types.RestoreJob, allocator_inner, encoded, .{ .allocate = .alloc_always }),
            };
        }
    };

    var capture = Capture{};
    const Probe = struct {
        threadlocal var expire_at: []const u8 = "";
        threadlocal var canceled: bool = false;
        fn now(_: ?*anyopaque, clock: std.Io.Clock) std.Io.Timestamp {
            if (clock != .awake) return clock.now(std.testing.io);
            return .{ .nanoseconds = if (pathExists(std.testing.io, expire_at)) std.time.ns_per_ms else 0 };
        }
        fn stop(_: ?*anyopaque) std.Io.Cancelable!void {
            if (canceled) return error.Canceled;
        }
    };
    const manifest_path = try antfly.public_api.backups.metadataPath(allocator, backup_root, opts.backup_id);
    defer allocator.free(manifest_path);
    const lock_path = try std.fmt.allocPrint(allocator, "{s}.publish.lock", .{manifest_path});
    defer allocator.free(lock_path);
    var controlled = io;
    var vtable = io.vtable.*;
    vtable.now = Probe.now;
    vtable.checkCancel = Probe.stop;
    controlled.vtable = &vtable;
    Probe.expire_at = lock_path;
    const pending = try backup_files.LocalBudget.init(controlled, opts.deadline_ms);
    Probe.canceled = true;
    try std.testing.expectError(error.Canceled, promoteWithRestore(null, allocator, src_path, opts, &pending, &capture, Capture.restore));
    Probe.canceled = false;
    try std.testing.expect(!capture.called);
    try std.testing.expectError(error.DeadlineExceeded, promoteWithRestore(null, allocator, src_path, opts, &pending, &capture, Capture.restore));
    try std.testing.expect(!capture.called);
    try std.testing.expect(!pathExists(io, manifest_path));

    // Retry with an expiry at the first observable instant after commit.
    // The admitted request must still include the committed manifest pin.
    Probe.expire_at = manifest_path;
    const retry = try backup_files.LocalBudget.init(controlled, opts.deadline_ms);
    var submission = try promoteWithRestore(null, allocator, src_path, opts, &retry, &capture, Capture.restore);
    defer submission.deinit(allocator);
    try std.testing.expectError(error.DeadlineExceeded, retry.check());
    const staged = submission.staged;

    try std.testing.expect(capture.called);
    const admitted = submission.accepted.data.?.value;
    try std.testing.expectEqualStrings("9223372036854775807", admitted.job_id);
    try std.testing.expectEqualStrings("queued", admitted.phase);
    try std.testing.expectEqualStrings(staged.backup_id, admitted.backup_id);
    const pin = std.fmt.bytesToHex(staged.table_manifest_sha256, .lower);
    try std.testing.expectEqualStrings(&pin, admitted.table_manifest_sha256.?);
    try std.testing.expectEqualStrings("docs", capture.table);
    try std.testing.expectEqualStrings(staged.backup_id, capture.backup_id);
    try std.testing.expectEqualStrings(staged.location, capture.location);
    try std.testing.expectEqualStrings("local-reader", capture.connection);
    try std.testing.expectEqualStrings("lite-promote-command.afb", staged.snapshot_path);

    var backup_location = try antfly.public_api.backups.openBackupLocation(allocator, location);
    defer backup_location.deinit(allocator);
    var manifest = try antfly.public_api.backups.readManifestFromLocation(allocator, &backup_location, capture.backup_id);
    defer manifest.deinit(allocator);
    try std.testing.expectEqualStrings("docs", manifest.table_name);
    try std.testing.expectEqualStrings(staged.snapshot_path, manifest.shards[0].snapshot_path);
}

// Test-only authenticated key wrapping; never a production provider.
const TestSecretKeyProvider = struct {
    const Record = antfly.common.secret_record;
    const DataKey = Record.DataKey;
    const Identity = Record.Identity;
    const KeyProvider = Record.KeyProvider;
    const WrappedKey = Record.WrappedKey;
    const Aead = std.crypto.aead.chacha_poly.XChaCha20Poly1305;

    key: DataKey = @as([32]u8, @splat(7)),
    unavailable: bool = false,
    unwrap_calls: usize = 0,
    fn provider(self: *@This()) KeyProvider {
        return .{ .ptr = self, .vtable = &.{ .wrap = wrap, .unwrap = unwrap } };
    }
    fn wrap(ptr: *anyopaque, alloc: std.mem.Allocator, identity: Identity, key: *const DataKey) !WrappedKey {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.unavailable) return error.Unavailable;
        const id = try alloc.dupe(u8, "test-key-1");
        errdefer alloc.free(id);
        const bytes = try alloc.alloc(u8, 24 + 32 + 16);
        errdefer alloc.free(bytes);
        try std.Options.debug_io.randomSecure(bytes[0..24]);
        var tag: [16]u8 = undefined;
        Aead.encrypt(bytes[24..56], &tag, key, identity.scope, bytes[0..24].*, self.key);
        @memcpy(bytes[56..72], &tag);
        return .{ .key_id = id, .bytes = bytes };
    }
    fn unwrap(ptr: *anyopaque, identity: Identity, key_id: []const u8, bytes: []const u8, key: *DataKey) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.unwrap_calls += 1;
        if (self.unavailable) return error.Unavailable;
        if (!std.mem.eql(u8, key_id, "test-key-1") or bytes.len != 72) return error.CorruptInput;
        Aead.decrypt(key, bytes[24..56], bytes[56..72].*, identity.scope, bytes[0..24].*, self.key) catch return error.CorruptInput;
    }
};

test "lite import without replace preserves live secrets and deleted scope revisions" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const source_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/secret-source.aflite", .{tmp.sub_path});
    defer alloc.free(source_path);
    const backup_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/secret-backup.afb", .{tmp.sub_path});
    defer alloc.free(backup_path);
    var portable: std.ArrayList(u8) = .empty;
    defer portable.deinit(alloc);
    {
        var source = try LiteDb.create(alloc, source_path, true);
        defer source.close();
        try source.db.batch(.{ .writes = &.{.{ .key = "document", .value = "{}" }} });
        try portable_backup.exportPortable(alloc, source.db.core.store, &portable);
    }
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = backup_path, .data = portable.items });
    for ([_]bool{ false, true }) |deleted| {
        const target_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/secret-target-{s}.aflite", .{ tmp.sub_path, if (deleted) "deleted" else "live" });
        defer alloc.free(target_path);
        var provider = TestSecretKeyProvider{};
        const expected_revision: u64 = if (deleted) 2 else 1;
        {
            var target = try LiteDb.create(alloc, target_path, true);
            defer target.close();
            var secrets = try target.backend.secretStore(alloc, "scope", provider.provider());
            defer secrets.deinit();
            const writer = secrets.nativeStore().?.writer;
            _ = try writer.put("scope", "token", "credential", .absent);
            if (deleted) _ = try writer.removeOverride("scope", "token", .{ .exact = 1 });
        }
        // CLI dispatch, explicitly without --replace, must reject before staging.
        try std.testing.expectError(error.LiteImportTargetNotEmpty, importFromSourceFile(.{}, alloc, io, backup_path, target_path, false));
        const staged = try restoreTempPathAlloc(alloc, target_path);
        defer alloc.free(staged);
        try std.testing.expect(!pathExists(io, staged));
        {
            var target = try LiteDb.open(alloc, target_path, .status_only);
            defer target.close();
            var secrets = try target.backend.secretStore(alloc, "scope", provider.provider());
            defer secrets.deinit();
            var found = try secrets.source().resolve(alloc, "scope", "token", .{});
            defer found.deinit(alloc);
            try std.testing.expectEqual(expected_revision, found.revision);
            if (deleted) {
                try std.testing.expect(found.value == null);
            } else {
                try std.testing.expectEqualStrings("credential", found.value.?.secret.bytes);
            }
            try std.testing.expect((try target.db.lookup(alloc, "document", .{})) == null);
        }
        // Deliberate whole-file replacement retains its existing CLI semantics.
        try importFromSourceFile(.{}, alloc, io, backup_path, target_path, true);
        var replaced = try LiteDb.open(alloc, target_path, .status_only);
        defer replaced.close();
        try std.testing.expect(!try replaced.backend.native_docstore.?.file.hasSecretState());
        var document = (try replaced.db.lookup(alloc, "document", .{})).?;
        defer document.deinit(alloc);
    }
}
