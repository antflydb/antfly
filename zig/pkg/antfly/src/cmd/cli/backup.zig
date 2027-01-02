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
const antfly = @import("../../cli_root.zig");
const antfly_client = @import("antfly-client");
const cli = @import("mod.zig");
const backup_wait = @import("antfly_local_sources").cmd_cli_backup_wait;

const lite_restore_staging = @import("../../standalone/restore_staging_bridge.zig");
const portable_backup = antfly.portable_backup;
const backup_bundle_io = antfly.backup_bundle_io;
const backups_api = antfly.public_api.backups;
const fs_paths = antfly.common.fs_paths;
const encrypted = @import("antfly_local_sources").common_backup_files;

const default_restore_wait_timeout_ms: u64 = 30 * 60 * 1000;
const restore_poll_ambiguous_grace_polls = backup_wait.restore_poll_ambiguous_grace_polls;
const max_restore_tables: usize = 256;
const default_backup_list_limit: usize = 100;
const max_backup_list_limit: usize = 1000;

const RestorePollDisposition = backup_wait.RestorePollDisposition;
const RestorePollState = backup_wait.RestorePollState;

const BackupArgs = struct {
    help: bool = false,
    table_name: ?[]const u8 = null,
    tables_str: ?[]const u8 = null,
    backup_id: ?[]const u8 = null,
    location: []const u8 = "",
    format: ?[]const u8 = null,
    url: ?[]const u8 = null,
    output: ?[]const u8 = null,
    bundle_out: ?[]const u8 = null,
    keyring: ?[]const u8 = null,
    cipher: ?encrypted.Cipher = null,
    export_existing: bool = false,
    deadline_ms: ?u64 = null,
    connection: ?[]const u8 = null,
    location_explicit: bool = false,
    list_backups: bool = false,
    list_limit: usize = default_backup_list_limit,
    list_limit_explicit: bool = false,
    list_cursor: ?[]const u8 = null,
};

const InspectArgs = struct {
    file_keyring: ?[]const u8 = null,
    native_primary_keyring: ?[]const u8 = null,
    native_primary_owners: ?[]const u8 = null,
    help: bool = false,
    input_path: ?[]const u8 = null,
    keyring: ?[]const u8 = null,
    staging_dir: ?[]const u8 = null,
    destination_capabilities: ?[]const u8 = null,
    max_input_bytes: u64 = 64 * 1024 * 1024 * 1024,
    max_expanded_bytes: u64 = 128 * 1024 * 1024 * 1024,
};

pub const EncryptionCommand = enum { encrypt, rewrap, rekey };

pub fn runArchiveEncryption(command: EncryptionCommand, allocator: std.mem.Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    var input: ?[]const u8 = null;
    var output: ?[]const u8 = null;
    var keyring: ?[]const u8 = null;
    var new_keyring: ?[]const u8 = null;
    var cipher: ?encrypted.Cipher = null;
    var source_sha256: ?[32]u8 = null;
    var deadline_ms: ?u64 = null;
    while (args.next()) |arg| {
        if (cli.isHelpArg(arg)) {
            switch (command) {
                .encrypt => cli.output.notice("usage: antfly backup encrypt --input FILE.afb --out FILE.afe --keyring FILE [--cipher CIPHER] [--source-sha256 HEX] [--deadline-ms MS]\n", .{}),
                .rewrap => cli.output.notice("usage: antfly backup rewrap --input FILE.afe --out NEW.afe --keyring OLD --new-keyring NEW [--source-sha256 HEX] [--deadline-ms MS]\n", .{}),
                .rekey => cli.output.notice("usage: antfly backup rekey --input FILE.afe --out NEW.afe --keyring OLD --new-keyring NEW [--cipher CIPHER] [--source-sha256 HEX] [--deadline-ms MS]\n", .{}),
            }
            if (command != .rewrap) cli.output.notice("Cipher: aes256-gcm\n", .{});
            return;
        }
        if (std.mem.eql(u8, arg, "--deadline-ms")) {
            if (deadline_ms != null) return error.DuplicateArgument;
            deadline_ms = try encrypted.LocalBudget.parseMillis(try nextRequired(args));
            continue;
        }
        if (std.mem.eql(u8, arg, "--source-sha256")) {
            if (source_sha256 != null) return error.DuplicateArgument;
            source_sha256 = try encrypted.parseSourceSha256(try nextRequired(args));
            continue;
        }
        if (command != .rewrap and std.mem.eql(u8, arg, "--cipher")) {
            if (cipher != null) return error.DuplicateArgument;
            cipher = try encrypted.Cipher.parse(try nextRequired(args));
            continue;
        }
        const dest = if (std.mem.eql(u8, arg, "--input")) &input else if (std.mem.eql(u8, arg, "--out")) &output else if (std.mem.eql(u8, arg, "--keyring")) &keyring else if (command != .encrypt and std.mem.eql(u8, arg, "--new-keyring")) &new_keyring else return error.UnknownArgument;
        if (dest.* != null) return error.DuplicateArgument;
        dest.* = try nextRequired(args);
    }
    const source = input orelse return error.MissingArgument;
    const destination = output orelse return error.MissingArgument;
    const recovery = keyring orelse return error.BackupKeyRequired;
    const operation: encrypted.ArchiveTransform = switch (command) {
        .encrypt => .{ .encrypt = cipher },
        .rewrap => .{ .rewrap = new_keyring orelse return error.BackupKeyRequired },
        .rekey => .{ .rekey = .{ .new_keyring = new_keyring orelse return error.BackupKeyRequired, .cipher = cipher } },
    };
    const budget = try encrypted.LocalBudget.init(io, deadline_ms);
    try encrypted.transformArchiveControlled(allocator, io, source, destination, recovery, operation, source_sha256, budget.token());
    try cli.output.acknowledge("backup");
}

/// Offline inspection has no server client, restore target or admission side effects.
pub fn runInspect(allocator: std.mem.Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const opts = parseInspectArgs(args) catch cli.argumentError("invalid backup inspect arguments; use antfly backup inspect --help", .{});
    if (opts.help) {
        cli.output.notice("usage: antfly backup inspect --input FILE [--file-keyring FILE] [--keyring FILE] [--native-primary-keyring FILE --native-primary-owners FILE] [--staging-dir DIR] [--destination-capabilities FILE] [--max-input-bytes N] [--max-expanded-bytes N]\nEmits a JSON report; command success does not imply restore compatibility.\n", .{});
        return;
    }
    validateInspectArgs(opts) catch cli.argumentError("backup inspect requires --input FILE, positive size limits, and both native-primary arguments if either is supplied", .{});
    const capabilities = if (opts.destination_capabilities) |path| try cli.readFileAlloc(io, allocator, path, 1024 * 1024) else null;
    defer if (capabilities) |bytes| allocator.free(bytes);
    const native_owners = if (opts.native_primary_owners) |path| try cli.readFileAlloc(io, allocator, path, 1024 * 1024) else null;
    defer if (native_owners) |bytes| allocator.free(bytes);
    const json = try lite_restore_staging.inspectInputWithOptionsJsonAlloc(allocator, opts.input_path.?, capabilities, .{
        .max_input_bytes = opts.max_input_bytes,
        .max_expanded_bytes = opts.max_expanded_bytes,
        .file_keyring = opts.file_keyring,
        .staging_dir = opts.staging_dir,
        .archive_keyring = opts.keyring,
        .native_primary_keys = if (native_owners) |bytes| .{ .keyring = opts.native_primary_keyring.?, .owners_json = bytes } else null,
    });
    defer allocator.free(json);
    // The inspection report is a portable JSON artifact. Presentation policy
    // must not summarize, envelope, fingerprint or truncate its inventory.
    try cli.output.writeJsonArtifact(allocator, io, json);
}

pub fn runVerify(allocator: std.mem.Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    const opts = parseInspectArgs(args) catch cli.argumentError("invalid backup verify arguments; use antfly backup verify --help", .{});
    if (opts.help) {
        cli.output.notice("usage: antfly backup verify --input FILE.afe --keyring FILE [--max-input-bytes N] [--max-expanded-bytes N]\n", .{});
        return;
    }
    if (opts.input_path == null or opts.keyring == null or opts.max_input_bytes == 0 or opts.max_expanded_bytes == 0 or
        opts.staging_dir != null or opts.destination_capabilities != null or opts.file_keyring != null or
        opts.native_primary_keyring != null or opts.native_primary_owners != null)
        cli.argumentError("backup verify requires an encrypted archive, its keyring and positive size limits; use antfly backup verify --help", .{});
    const result = try encrypted.verify(allocator, io, opts.input_path.?, opts.keyring.?, opts.max_input_bytes, opts.max_expanded_bytes);
    defer result.archive.deinit(allocator);
    const json = try result.reportJson(allocator);
    defer allocator.free(json);
    try cli.output.writeJsonArtifact(allocator, io, json);
}

pub const ManifestCommand = enum { statement, verify };

/// Offline commands parse the canonical manifest and independently provisioned
/// policy without opening an archive, a keyring or a server connection.
pub fn runManifestCommand(command: ManifestCommand, alloc: std.mem.Allocator, io: std.Io, args: *std.process.Args.Iterator) !void {
    var manifest_path: ?[]const u8 = null;
    var policy_path: ?[]const u8 = null;
    var digest: ?[]const u8 = null;
    var provider_path: ?[]const u8 = null;
    var set_path: ?[]const u8 = null;
    var mldsa_path: ?[]const u8 = null;
    var slhdsa_path: ?[]const u8 = null;
    var output_path: ?[]const u8 = null;
    var install_root: ?[]const u8 = null;
    while (args.next()) |arg| {
        if (cli.isHelpArg(arg)) {
            switch (command) {
                .statement => cli.output.notice("usage: antfly backup manifest-statement --manifest FILE --policy FILE --manifest-sha256 HEX --out FILE\n", .{}),
                .verify => cli.output.notice("usage: antfly backup verify-manifest --manifest FILE --policy FILE --manifest-sha256 HEX --openssl-library PATH (--signature-set FILE | --mldsa-signature FILE --slhdsa-signature FILE) [--out FILE | --install-repository DIR]\n", .{}),
            }
            return;
        }
        const dest = if (std.mem.eql(u8, arg, "--manifest"))
            &manifest_path
        else if (std.mem.eql(u8, arg, "--policy"))
            &policy_path
        else if (std.mem.eql(u8, arg, "--manifest-sha256"))
            &digest
        else if (std.mem.eql(u8, arg, "--out"))
            &output_path
        else if (command == .verify and std.mem.eql(u8, arg, "--install-repository"))
            &install_root
        else if (command == .verify and std.mem.eql(u8, arg, "--openssl-library"))
            &provider_path
        else if (command == .verify and std.mem.eql(u8, arg, "--signature-set"))
            &set_path
        else if (command == .verify and std.mem.eql(u8, arg, "--mldsa-signature"))
            &mldsa_path
        else if (command == .verify and std.mem.eql(u8, arg, "--slhdsa-signature"))
            &slhdsa_path
        else
            return error.UnknownArgument;
        if (dest.* != null) return error.DuplicateArgument;
        dest.* = try nextRequired(args);
    }

    const repository = antfly.backup_repository;
    const attestation = repository.manifest_attestation;
    const expected_digest = digest orelse return error.MissingArgument;
    try antfly.backup_bundle.validateSha256(expected_digest);
    const policy = try attestation.loadPolicy(alloc, io, policy_path orelse return error.MissingArgument);
    const manifest = try cli.readFileAlloc(io, alloc, manifest_path orelse return error.MissingArgument, repository.max_manifest_bytes + 1);
    defer alloc.free(manifest);
    const actual_digest = try repository.manifestDigestHexAlloc(alloc, manifest);
    defer alloc.free(actual_digest);
    if (!std.mem.eql(u8, actual_digest, expected_digest)) return error.BackupArtifactIntegrityMismatch;
    const parsed = try repository.parseManifestCanonical(alloc, manifest);
    defer parsed.deinit();
    switch (command) {
        .statement => {
            const statement = try policy.statement(manifest);
            try writeManifestArtifact(io, output_path orelse return error.MissingArgument, &statement);
        },
        .verify => {
            var encoded: [attestation.signature_set_bytes]u8 = undefined;
            if (set_path) |path| {
                if (mldsa_path != null or slhdsa_path != null) return error.ConflictingArguments;
                try readManifestSignature(alloc, io, path, &encoded);
            } else {
                var mldsa: [attestation.mldsa_signature_bytes]u8 = undefined;
                var slhdsa: [attestation.slhdsa_signature_bytes]u8 = undefined;
                try readManifestSignature(alloc, io, mldsa_path orelse return error.MissingArgument, &mldsa);
                try readManifestSignature(alloc, io, slhdsa_path orelse return error.MissingArgument, &slhdsa);
                encoded = attestation.encodeSignatureSet(&mldsa, &slhdsa);
            }
            var provider = try attestation.OpenSslVerifier.open(provider_path orelse return error.MissingArgument);
            defer provider.close();
            if (install_root) |root| {
                if (output_path != null) return error.ConflictingArguments;
                try installRepositorySignatures(alloc, io, root, parsed.value.backup_id, actual_digest, manifest, &encoded, .{
                    .policy = &policy,
                    .verifier = provider.verifier(),
                });
            } else {
                try attestation.verify(&policy, manifest, &encoded, provider.verifier());
                if (output_path) |path| try writeManifestArtifact(io, path, &encoded);
            }
            // Bind the receipt to the exact policy and detached bytes that
            // passed verification, including the split-signature import path.
            const pin = policy.pin();
            var signature_digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(&encoded, &signature_digest, .{});
            const json = try std.json.Stringify.valueAlloc(alloc, .{
                .manifest_sha256 = actual_digest,
                .backup_id = parsed.value.backup_id,
                .policy_generation = pin.generation,
                .manifest_trust = .{
                    .repository_id = &std.fmt.bytesToHex(pin.repository_id, .lower),
                    .generation = pin.generation,
                    .mldsa_key_sha256 = &std.fmt.bytesToHex(pin.mldsa_key_sha256, .lower),
                    .slhdsa_key_sha256 = &std.fmt.bytesToHex(pin.slhdsa_key_sha256, .lower),
                    .signature_set_sha256 = &std.fmt.bytesToHex(signature_digest, .lower),
                },
            }, .{});
            defer alloc.free(json);
            try cli.output.writeJsonArtifact(alloc, io, json);
        },
    }
}

fn installRepositorySignatures(
    alloc: std.mem.Allocator,
    io: std.Io,
    root: []const u8,
    backup_id: []const u8,
    manifest_sha256: []const u8,
    manifest: []const u8,
    signatures: []const u8,
    authentication: antfly.backup_repository.ManifestAuthentication,
) !void {
    const repository = antfly.backup_repository;
    var adapter: backups_api.LocalManifestRepository = .{ .alloc = alloc, .io = io, .root = root };
    var backend = adapter.access();
    try repository.requirePublishedManifestDigest(alloc, backend, backup_id, manifest_sha256);
    backend.attestation = authentication;
    try repository.installManifestAttestation(alloc, backend, manifest, signatures);
    // A concurrent ref replacement must never make this report success for a
    // different generation. The installed object is immutable and digest-keyed.
    var after = try repository.resolveSnapshotWithManifestAccess(alloc, backend, backup_id);
    defer after.deinit();
    if (!std.mem.eql(u8, after.ref.value.manifest_sha256, manifest_sha256))
        return error.BackupRefConflict;
}

fn readManifestSignature(alloc: std.mem.Allocator, io: std.Io, path: []const u8, destination: []u8) !void {
    const bytes = cli.readFileAlloc(io, alloc, path, destination.len + 1) catch |err| switch (err) {
        error.StreamTooLong => return error.InvalidBackupAttestation,
        else => return err,
    };
    defer alloc.free(bytes);
    if (bytes.len != destination.len) return error.InvalidBackupAttestation;
    @memcpy(destination, bytes);
}

fn writeManifestArtifact(io: std.Io, path: []const u8, bytes: []const u8) !void {
    try encrypted.Publication.writeControlFile(io, path, bytes);
}

fn parseInspectArgs(args: *std.process.Args.Iterator) !InspectArgs {
    var out: InspectArgs = .{};
    while (args.next()) |arg| {
        if (cli.isHelpArg(arg) or std.mem.eql(u8, arg, "help")) {
            out.help = true;
        } else if (std.mem.eql(u8, arg, "--file-keyring")) {
            if (out.file_keyring != null) return error.DuplicateArgument;
            out.file_keyring = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--native-primary-keyring")) {
            if (out.native_primary_keyring != null) return error.DuplicateArgument;
            out.native_primary_keyring = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--native-primary-owners")) {
            if (out.native_primary_owners != null) return error.DuplicateArgument;
            out.native_primary_owners = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--keyring")) {
            if (out.keyring != null) return error.DuplicateArgument;
            out.keyring = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--staging-dir")) {
            if (out.staging_dir != null) return error.DuplicateArgument;
            out.staging_dir = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--input") or std.mem.eql(u8, arg, "-i")) {
            if (out.input_path != null) return error.DuplicateArgument;
            out.input_path = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--destination-capabilities")) {
            if (out.destination_capabilities != null) return error.DuplicateArgument;
            out.destination_capabilities = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--max-input-bytes")) {
            out.max_input_bytes = try std.fmt.parseUnsigned(u64, try nextRequired(args), 10);
        } else if (std.mem.eql(u8, arg, "--max-expanded-bytes")) {
            out.max_expanded_bytes = try std.fmt.parseUnsigned(u64, try nextRequired(args), 10);
        } else return error.UnknownArgument;
    }
    return out;
}

fn validateInspectArgs(opts: InspectArgs) !void {
    if (opts.input_path == null or opts.input_path.?.len == 0 or opts.max_input_bytes == 0 or opts.max_expanded_bytes == 0 or
        (opts.native_primary_keyring == null) != (opts.native_primary_owners == null) or
        (opts.native_primary_keyring != null and opts.file_keyring != null)) return error.InvalidInspectArguments;
}

const RestoreArgs = struct {
    stage_only: bool = false,
    deadline_ms: ?u64 = null,
    table_manifest_sha256: ?[]const u8 = null,
    source_sha256: ?[32]u8 = null,
    job_id: ?[]const u8 = null,
    help: bool = false,
    table_name: ?[]const u8 = null,
    tables_str: ?[]const u8 = null,
    backup_id: ?[]const u8 = null,
    location: []const u8 = "",
    location_explicit: bool = false,
    restore_mode: ?[]const u8 = null,
    url: ?[]const u8 = null,
    input_path: ?[]const u8 = null,
    keyring: ?[]const u8 = null,
    staging_dir: ?[]const u8 = null,
    connection: ?[]const u8 = null,
    idempotency_key: ?[]const u8 = null,
    destination_primary_key_policy_id: ?[]const u8 = null,
    wait: bool = false,
    wait_timeout_ms: u64 = default_restore_wait_timeout_ms,
};

pub const InputRestorePlan = struct {
    staged: lite_restore_staging.StagedRestore,
    request: antfly_client.types.RestoreRequest,

    pub fn tableName(self: InputRestorePlan) []const u8 {
        return self.staged.table_name;
    }

    pub fn deinit(self: *InputRestorePlan, allocator: std.mem.Allocator) void {
        self.staged.deinit(allocator);
        self.* = undefined;
    }
};

pub fn runBackup(allocator: std.mem.Allocator, io: std.Io, client: *antfly_client.AntflyClient, args: *std.process.Args.Iterator) !void {
    const opts = parseBackupArgs(args) catch cli.argumentError("invalid backup arguments", .{});
    if (opts.help) {
        printBackupUsage();
        return;
    }
    validateBackupArgs(opts) catch |err| switch (err) {
        error.BackupLocationRequired => cli.argumentError("--location is required", .{}),
        error.InvalidBackupListLimit => cli.argumentError("--limit must be between 1 and {d}", .{max_backup_list_limit}),
        error.InvalidBackupCursor => cli.argumentError("--cursor is invalid", .{}),
        error.BackupPaginationRequiresList => cli.argumentError("--limit and --cursor require --list", .{}),
        error.BackupExportDeadlineRequiresOutput => cli.argumentError("--deadline-ms requires --out for local export", .{}),
        else => cli.argumentError("invalid backup arguments", .{}),
    };

    if (opts.export_existing) {
        try writeBundleFromLocalBackup(allocator, io, opts.location, opts.backup_id.?, opts.bundle_out.?, opts.keyring, opts.cipher, opts.deadline_ms);
        try cli.output.acknowledge("backup");
        return;
    }

    const connection = opts.connection orelse cli.argumentError("--connection is required", .{});
    if (opts.url) |value| try client.setBaseUrl(value);

    if (opts.list_backups) {
        if (opts.output) |value| {
            if (!std.mem.eql(u8, value, "json")) {
                cli.argumentError("only JSON output is supported for backup --list", .{});
            }
            try cli.output.selectFormat(.json);
        }
        var limit_buf: [20]u8 = undefined;
        const limit = try std.fmt.bufPrint(&limit_buf, "{d}", .{opts.list_limit});
        var resp = try client.listBackups(.{
            .location = opts.location,
            .connection = connection,
            .limit = limit,
            .cursor = opts.list_cursor,
        });
        defer resp.deinit();
        const result = if (resp.data) |*data| data.value else cli.fatal("invalid backup-list response", .{});
        try cli.writeJson(allocator, io, result);
        return;
    }

    if (opts.table_name) |tbl| {
        const selected_format = opts.format orelse "portable";
        if (!std.mem.eql(u8, selected_format, "native") and !std.mem.eql(u8, selected_format, "portable")) {
            cli.argumentError("unsupported backup format: {s}", .{selected_format});
        }
        const bid = opts.backup_id orelse cli.argumentError("--backup-id is required", .{});
        if (opts.bundle_out) |output_path| {
            try ensureExportPathAvailable(io, output_path);
            if (opts.keyring == null and std.mem.eql(u8, selected_format, "portable")) {
                const companion_path = try std.fmt.allocPrint(allocator, "{s}.manifest.json", .{output_path});
                defer allocator.free(companion_path);
                try ensureExportPathAvailable(io, companion_path);
            }
        }
        try client.backupTable(tbl, .{ .backup_id = bid, .location = opts.location, .connection = connection, .format = selected_format });
        if (opts.bundle_out) |output_path| {
            writeBundleFromLocalBackup(allocator, io, opts.location, bid, output_path, opts.keyring, opts.cipher, opts.deadline_ms) catch |err| {
                if (!cli.isAgent() and (err == error.Canceled or err == error.DeadlineExceeded))
                    cli.output.notice("The repository backup completed. Retry the local export with --export-existing.\n", .{});
                return err;
            };
        }
        try cli.output.acknowledge("backup");
        if (!cli.isAgent()) cli.output.notice("Backup command successful.\n", .{});
        return;
    }

    const bid = opts.backup_id orelse cli.argumentError("--backup-id is required", .{});

    var names = std.ArrayListUnmanaged([]const u8).empty;
    defer names.deinit(allocator);
    var table_names: ?[]const []const u8 = null;
    if (opts.tables_str) |ts| {
        parseTableNames(allocator, &names, ts) catch |err| tableListFatal(err);
        table_names = names.items;
    }

    var resp = try client.clusterBackup(.{
        .backup_id = bid,
        .location = opts.location,
        .connection = connection,
        .format = opts.format orelse "portable",
        .table_names = table_names,
    });
    defer resp.deinit();
    const result = if (resp.data) |*data| data.value else cli.fatal("invalid cluster backup response", .{});
    try cli.writeJson(allocator, io, result);
    validateClusterBackupResult(result.status, result.tables) catch |err| switch (err) {
        error.ClusterBackupIncomplete => cli.fatal("cluster backup incomplete; inspect the result above", .{}),
        error.InvalidBackupResponse => cli.fatal("invalid or internally inconsistent cluster backup response", .{}),
    };
    try cli.output.acknowledge("backup");
    if (!cli.isAgent()) cli.output.notice("Backup command successful.\n", .{});
}

fn validateClusterBackupResult(status: []const u8, tables: []const antfly_client.types.TableBackupStatus) !void {
    var completed: usize = 0;
    var incomplete: usize = 0;
    for (tables) |table| {
        if (std.mem.eql(u8, table.status, "completed")) {
            completed += 1;
        } else if (std.mem.eql(u8, table.status, "failed") or std.mem.eql(u8, table.status, "skipped")) {
            incomplete += 1;
        } else {
            return error.InvalidBackupResponse;
        }
    }
    const expected = if (completed == 0) "failed" else if (incomplete > 0) "partial" else "completed";
    if (!std.mem.eql(u8, status, expected)) return error.InvalidBackupResponse;
    if (!std.mem.eql(u8, expected, "completed")) return error.ClusterBackupIncomplete;
}

fn ensureExportPathAvailable(io: std.Io, output_path: []const u8) !void {
    if (std.Io.Dir.cwd().statFile(io, output_path, .{ .follow_symlinks = false })) |_| {
        return error.PathAlreadyExists;
    } else |err| switch (err) {
        error.FileNotFound => {},
        else => return err,
    }
}

fn writeBundleFromLocalBackup(
    allocator: std.mem.Allocator,
    io: std.Io,
    location_uri: []const u8,
    backup_id: []const u8,
    output_path: []const u8,
    keyring_path: ?[]const u8,
    archive_cipher: ?encrypted.Cipher,
    deadline_ms: ?u64,
) !void {
    // The repository commit (if requested) has already succeeded. A retry
    // reads that snapshot with --export-existing and a fresh local budget.
    const budget = try encrypted.LocalBudget.init(io, deadline_ms);
    try budget.check();
    try ensureExportPathAvailable(io, output_path);
    const backup_root = try backups_api.parseFileLocation(location_uri);
    const local_backups = @import("antfly_local_sources").api_local_backups;
    const source_manifest_path = try backups_api.metadataPath(allocator, backup_root, backup_id);
    defer allocator.free(source_manifest_path);
    const manifest_stat = try std.Io.Dir.cwd().statFile(io, source_manifest_path, .{});
    const source_manifest_bytes = try cli.readFileAlloc(io, allocator, source_manifest_path, backups_api.max_backup_manifest_bytes);
    defer allocator.free(source_manifest_bytes);
    try budget.check();
    try encrypted.verifySourcePath(io, source_manifest_path, manifest_stat);
    var manifest = try local_backups.parseTableBackupManifest(allocator, source_manifest_bytes, backup_id);
    defer manifest.deinit(allocator);
    try budget.check();
    // The authorized backup endpoint binds the logical request to an immutable
    // physical identity. Preserve that identity in the bundle; a logical name
    // can change after capture and is not an artifact format check.

    if (manifest.format == .portable and manifest.shards.len == 1) {
        const source_path = try std.fmt.allocPrint(allocator, "{s}/{s}", .{ backup_root, manifest.shards[0].snapshot_path });
        defer allocator.free(source_path);
        if (keyring_path) |keyring| {
            if (std.fs.path.dirname(output_path)) |parent| try fs_paths.createDirPathPortable(io, parent);
            try encrypted.encryptArchiveWithCipher(allocator, io, source_path, output_path, keyring, source_manifest_bytes, .{
                .size = manifest.shards[0].artifact_size_bytes,
                .sha256 = manifest.shards[0].artifact_sha256,
            }, archive_cipher, budget.token());
        } else try publishPortableBackup(allocator, io, source_path, output_path, &manifest, &budget);
        return;
    }

    var selected = std.ArrayListUnmanaged([]const u8).empty;
    defer selected.deinit(allocator);
    const metadata_path = try std.fmt.allocPrint(allocator, "{s}-metadata.json", .{backup_id});
    defer allocator.free(metadata_path);
    if (manifest.format == .native) try selected.append(allocator, metadata_path);
    const verified_trees = try allocator.alloc(backup_bundle_io.VerifiedNativeTree, if (manifest.format == .native and manifest.content_policy == .complete) manifest.shards.len else 0);
    defer allocator.free(verified_trees);
    const portable_files = try allocator.alloc(backup_bundle_io.PortableShardFile, if (manifest.format == .portable) manifest.shards.len else 0);
    defer allocator.free(portable_files);
    for (manifest.shards, 0..) |shard, index| {
        try budget.check();
        if (manifest.format == .portable) {
            portable_files[index] = .{ .path = shard.snapshot_path, .size = shard.artifact_size_bytes, .digest = shard.artifact_sha256 };
            continue;
        }
        if (manifest.content_policy == .schema_only) continue;
        try selected.append(allocator, shard.snapshot_path);
        const verified = &verified_trees[index];
        const path = try std.fs.path.join(allocator, &.{ backup_root, shard.snapshot_path });
        defer allocator.free(path);
        var identity = std.crypto.hash.sha2.Sha256.init(.{});
        var actual = try local_backups.directoryArtifactIntegrityAllocWithIdentityAndCancellation(allocator, io, path, &identity, budget.token());
        defer actual.deinit(allocator);
        if (actual.size_bytes != shard.artifact_size_bytes or !std.mem.eql(u8, actual.sha256, shard.artifact_sha256))
            return error.BackupArtifactIntegrityMismatch;
        verified.path = shard.snapshot_path;
        identity.final(&verified.stat_digest);
    }
    var manifest_digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(source_manifest_bytes, &manifest_digest, .{});

    var writer_buffer: [256 * 1024]u8 = undefined;
    try budget.check();
    const keyring_stat = if (keyring_path) |path| try encrypted.keyringStat(io, path) else null;
    var ring: @import("antfly_local_sources").common_secret_keyring.Keyring = .{ .alloc = allocator, .io = io, .path = keyring_path orelse "" };
    const protection: encrypted.ArchiveOutput.Protection = if (keyring_path != null)
        .{ .sealed = .{ .provider = ring.provider(), .cipher = archive_cipher } }
    else if (archive_cipher != null)
        return error.BackupKeyRequired
    else
        .plaintext;
    var archive: encrypted.ArchiveOutput = undefined;
    const writer = try archive.begin(allocator, io, output_path, protection, &writer_buffer, .{ .cancellation = budget.token() });
    defer archive.deinit();
    try backup_bundle_io.packFilePathsToWriter(
        allocator,
        io,
        backup_root,
        selected.items,
        writer,
        .{
            .backup_id = backup_id,
            .table_name = manifest.table_name,
            .verified_trees = verified_trees,
            .portable_shards = portable_files,
            .verified_manifest = .{ .path = metadata_path, .sha256 = manifest_digest },
            .cancellation = budget.token(),
        },
    );
    try budget.check();
    try encrypted.verifySourcePath(io, source_manifest_path, manifest_stat);
    if (keyring_stat) |selected_ring| try encrypted.verifySourcePath(io, keyring_path.?, selected_ring);
    _ = try archive.commit();
}

fn publishPortableBackup(
    allocator: std.mem.Allocator,
    io: std.Io,
    source_path: []const u8,
    output_path: []const u8,
    manifest: *const backups_api.TableBackupManifest,
    budget: *const encrypted.LocalBudget,
) !void {
    try budget.check();
    if (std.fs.path.dirname(output_path)) |parent| try fs_paths.createDirPathPortable(io, parent);
    const companion_path = try std.fmt.allocPrint(allocator, "{s}.manifest.json", .{output_path});
    defer allocator.free(companion_path);
    const companion = try std.json.Stringify.valueAlloc(allocator, manifest.*, .{});
    defer allocator.free(companion);
    if (companion.len > backups_api.max_backup_manifest_bytes) return error.BackupManifestTooLarge;
    try budget.check();
    // Fail before staging the archive when an incompatible companion already
    // exists. Publication repeats the comparison in case another export wins.
    if (cli.readFileAlloc(io, allocator, companion_path, backups_api.max_backup_manifest_bytes)) |existing| {
        defer allocator.free(existing);
        if (!std.mem.eql(u8, existing, companion)) return error.PathAlreadyExists;
    } else |err| switch (err) {
        error.FileNotFound => {},
        else => return err,
    }
    const shard = manifest.shards[0];
    try encrypted.copyPlainArchive(allocator, io, source_path, output_path, .{
        .size = shard.artifact_size_bytes,
        .sha256 = shard.artifact_sha256,
    }, companion, budget.token());
}

pub fn runRestore(allocator: std.mem.Allocator, io: std.Io, client: *antfly_client.AntflyClient, args: *std.process.Args.Iterator) !void {
    const opts = parseRestoreArgs(args) catch cli.argumentError("invalid restore arguments", .{});
    if (opts.help) {
        printRestoreUsage();
        return;
    }
    if (opts.job_id == null and opts.connection == null) cli.argumentError("--connection is required", .{});
    validateRestoreArgs(opts) catch |err| switch (err) {
        error.InvalidRestoreStage => cli.argumentError("--stage-only requires --input and cannot submit or wait for a restore job", .{}),
        error.RestoreInputDeadlineRequiresInput => cli.argumentError("--deadline-ms bounds staging for --input only", .{}),
        error.InvalidTableManifestDigest => cli.argumentError("--table-manifest-sha256 requires a single independent --backup-id and 64 lowercase hexadecimal characters", .{}),
        error.ArchiveInputRequired => cli.argumentError("--source-sha256 requires an AFB or AFE archive with --input", .{}),
        error.RestoreJobLookupConflict => cli.argumentError("--job-id cannot be combined with restore submission options", .{}),
        error.InvalidRestoreJobId => cli.argumentError("--job-id must be an opaque restore job ID of 1 to 19 digits with no leading zero", .{}),
        error.RestoreLocationRequired => cli.argumentError("--location is required", .{}),
        error.RestoreInputModeUnsupported => cli.argumentError("--input restore targets one table; omit --mode", .{}),
        error.RestoreDestinationKeyPolicyRequiresTable => cli.argumentError("--destination-primary-key-policy-id requires --table and a published backup", .{}),
        error.InvalidRestoreDestinationKeyPolicy => cli.argumentError("--destination-primary-key-policy-id must be a nonzero 32-character lowercase hexadecimal ID", .{}),
        else => cli.argumentError("invalid restore arguments", .{}),
    };

    if (opts.url) |value| try client.setBaseUrl(value);

    if (opts.job_id) |job_id| {
        const budget = if (opts.wait) backup_wait.WaitBudget.start(opts.wait_timeout_ms) else null;
        var response = if (budget) |wait| try wait.lookup(client, io, job_id) else try client.getRestoreJobResponse(job_id);
        defer response.deinit();
        try writeRestoreResponse(allocator, io, client, &response, budget);
        return;
    }

    const connection = opts.connection.?;
    if (opts.input_path) |input| {
        if (opts.tables_str != null) cli.argumentError("--input restore supports exactly one --table", .{});
        const tbl = opts.table_name orelse cli.argumentError("--table is required with --input", .{});
        const budget = try encrypted.LocalBudget.init(io, opts.deadline_ms);
        const location = try restoreInputLocationAlloc(allocator, input, opts);
        defer allocator.free(location);
        var plan = try prepareInputRestorePlanWithOptions(allocator, input, tbl, opts.backup_id, location, connection, .{
            .staging_dir = opts.staging_dir,
            .archive_keyring = opts.keyring,
            .source_sha256 = opts.source_sha256,
            .replay_manifest = opts.stage_only and opts.source_sha256 != null,
            .cancellation = budget.token(),
        });
        defer plan.deinit(allocator);
        // Publication is durable. From here the receipt and any submitted job
        // must remain observable even if the staging budget has expired.
        const pin = std.fmt.bytesToHex(plan.staged.table_manifest_sha256, .lower);
        if (opts.stage_only) {
            const receipt = try std.json.Stringify.valueAlloc(allocator, .{
                .table_name = plan.tableName(),
                .backup_id = plan.request.backup_id,
                .table_manifest_sha256 = pin[0..],
            }, .{});
            defer allocator.free(receipt);
            return cli.output.writeJsonArtifact(allocator, io, receipt);
        }
        plan.request.table_manifest_sha256 = &pin;
        var resp = try client.restoreTableWithOptions(plan.tableName(), plan.request, .{ .idempotency_key = opts.idempotency_key });
        defer resp.deinit();
        try writeRestoreResponse(allocator, io, client, &resp, if (opts.wait) backup_wait.WaitBudget.start(opts.wait_timeout_ms) else null);
        return;
    }

    const bid = opts.backup_id orelse cli.argumentError("--backup-id is required", .{});

    if (opts.table_name) |tbl| {
        var resp = client.restoreTableWithOptions(tbl, .{
            .backup_id = bid,
            .location = opts.location,
            .connection = connection,
            .table_manifest_sha256 = opts.table_manifest_sha256,
            .destination_primary_key_policy_id = opts.destination_primary_key_policy_id,
        }, .{ .idempotency_key = opts.idempotency_key }) catch |err| {
            if (opts.destination_primary_key_policy_id != null) switch (err) {
                error.InvalidRestoreResponse, error.RestoreDestinationKeyPolicyMismatch, error.RestoreManifestPolicyMismatch => std.log.err("Native restore admission is uncertain. Reconcile the original job using its idempotency key before submitting a new restore.", .{}),
                else => {},
            };
            return err;
        };
        defer resp.deinit();
        try writeRestoreResponse(allocator, io, client, &resp, if (opts.wait) backup_wait.WaitBudget.start(opts.wait_timeout_ms) else null);
        return;
    }

    var names = std.ArrayListUnmanaged([]const u8).empty;
    defer names.deinit(allocator);
    var table_names: ?[]const []const u8 = null;
    if (opts.tables_str) |ts| {
        parseTableNames(allocator, &names, ts) catch |err| tableListFatal(err);
        table_names = names.items;
    }

    var resp = try client.clusterRestoreWithOptions(.{
        .backup_id = bid,
        .location = opts.location,
        .connection = connection,
        .table_names = table_names,
        .restore_mode = opts.restore_mode,
    }, .{ .idempotency_key = opts.idempotency_key });
    defer resp.deinit();
    try writeRestoreResponse(allocator, io, client, &resp, if (opts.wait) backup_wait.WaitBudget.start(opts.wait_timeout_ms) else null);
}

const writeRestoreResponse = backup_wait.writeRestoreResponse;

pub fn prepareInputRestorePlan(
    allocator: std.mem.Allocator,
    input_path: []const u8,
    table_name: []const u8,
    backup_id: ?[]const u8,
    location: []const u8,
    connection: []const u8,
    staging_dir: ?[]const u8,
) !InputRestorePlan {
    return prepareInputRestorePlanWithOptions(allocator, input_path, table_name, backup_id, location, connection, .{ .staging_dir = staging_dir });
}

fn prepareInputRestorePlanWithOptions(allocator: std.mem.Allocator, input_path: []const u8, table_name: []const u8, backup_id: ?[]const u8, location: []const u8, connection: []const u8, options: lite_restore_staging.StageOptions) !InputRestorePlan {
    const staged = lite_restore_staging.stageInputRestoreBackupWithOptions(allocator, input_path, table_name, backup_id orelse "", location, options) catch |err| {
        if (err == error.UnsupportedBackupMigrationState) {
            std.log.err("the backup contains an active schema migration; finish the migration on the source server and take a new backup", .{});
        } else if (err == error.UnsupportedEmbeddedLiteIndex) {
            std.log.err("the backup contains an index without a server catalog equivalent; restore to Lite, or for a server backup use its original repository manifest with --backup-id", .{});
        }
        return err;
    };
    errdefer {
        var owned_staged = staged;
        owned_staged.deinit(allocator);
    }

    return .{
        .staged = staged,
        .request = .{
            .backup_id = staged.backup_id,
            .location = staged.location,
            .connection = connection,
        },
    };
}

fn parseBackupArgs(args: *std.process.Args.Iterator) !BackupArgs {
    var out = BackupArgs{};
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--help") or std.mem.eql(u8, arg, "-h") or std.mem.eql(u8, arg, "help")) {
            out.help = true;
        } else if (std.mem.eql(u8, arg, "--table") or std.mem.eql(u8, arg, "-t")) {
            out.table_name = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--tables")) {
            out.tables_str = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--backup-id")) {
            out.backup_id = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--location")) {
            out.location = try nextRequired(args);
            out.location_explicit = true;
        } else if (std.mem.eql(u8, arg, "--connection")) {
            out.connection = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--format")) {
            out.format = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--url")) {
            out.url = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--output") or std.mem.eql(u8, arg, "-o")) {
            if (out.output != null) return error.DuplicateArgument;
            out.output = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--keyring")) {
            if (out.keyring != null) return error.DuplicateArgument;
            out.keyring = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--cipher")) {
            if (out.cipher != null) return error.DuplicateArgument;
            out.cipher = try encrypted.Cipher.parse(try nextRequired(args));
        } else if (std.mem.eql(u8, arg, "--out")) {
            out.bundle_out = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--export-existing")) {
            out.export_existing = true;
        } else if (std.mem.eql(u8, arg, "--deadline-ms")) {
            if (out.deadline_ms != null) return error.DuplicateArgument;
            out.deadline_ms = try encrypted.LocalBudget.parseMillis(try nextRequired(args));
        } else if (std.mem.eql(u8, arg, "--list")) {
            out.list_backups = true;
        } else if (std.mem.eql(u8, arg, "--limit")) {
            out.list_limit = try std.fmt.parseUnsigned(usize, try nextRequired(args), 10);
            out.list_limit_explicit = true;
        } else if (std.mem.eql(u8, arg, "--cursor")) {
            out.list_cursor = try nextRequired(args);
        } else {
            return error.UnknownArgument;
        }
    }
    return out;
}

fn parseRestoreArgs(args: *std.process.Args.Iterator) !RestoreArgs {
    var out = RestoreArgs{};
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--help") or std.mem.eql(u8, arg, "-h") or std.mem.eql(u8, arg, "help")) {
            out.help = true;
        } else if (std.mem.eql(u8, arg, "--job-id")) {
            if (out.job_id != null) return error.DuplicateArgument;
            out.job_id = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--table") or std.mem.eql(u8, arg, "-t")) {
            out.table_name = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--tables")) {
            out.tables_str = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--backup-id")) {
            out.backup_id = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--location")) {
            out.location = try nextRequired(args);
            out.location_explicit = true;
        } else if (std.mem.eql(u8, arg, "--connection")) {
            out.connection = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--mode")) {
            out.restore_mode = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--keyring")) {
            if (out.keyring != null) return error.DuplicateArgument;
            out.keyring = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--staging-dir")) {
            if (out.staging_dir != null) return error.DuplicateArgument;
            out.staging_dir = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--input") or std.mem.eql(u8, arg, "-i")) {
            if (out.input_path != null) return error.DuplicateArgument;
            out.input_path = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--stage-only")) {
            if (out.stage_only) return error.DuplicateArgument;
            out.stage_only = true;
        } else if (std.mem.eql(u8, arg, "--deadline-ms")) {
            if (out.deadline_ms != null) return error.DuplicateArgument;
            out.deadline_ms = try encrypted.LocalBudget.parseMillis(try nextRequired(args));
        } else if (std.mem.eql(u8, arg, "--table-manifest-sha256")) {
            if (out.table_manifest_sha256 != null) return error.DuplicateArgument;
            out.table_manifest_sha256 = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--source-sha256")) {
            if (out.source_sha256 != null) return error.DuplicateArgument;
            out.source_sha256 = try encrypted.parseSourceSha256(try nextRequired(args));
        } else if (std.mem.eql(u8, arg, "--url")) {
            out.url = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--idempotency-key")) {
            out.idempotency_key = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--destination-primary-key-policy-id")) {
            if (out.destination_primary_key_policy_id != null) return error.DuplicateArgument;
            out.destination_primary_key_policy_id = try nextRequired(args);
        } else if (std.mem.eql(u8, arg, "--wait")) {
            out.wait = true;
        } else if (std.mem.eql(u8, arg, "--wait-timeout")) {
            const seconds = try std.fmt.parseUnsigned(u64, try nextRequired(args), 10);
            out.wait_timeout_ms = try std.math.mul(u64, seconds, 1000);
            out.wait = true;
        } else {
            return error.UnknownArgument;
        }
    }
    return out;
}

fn validateBackupArgs(opts: BackupArgs) !void {
    if (opts.deadline_ms != null and opts.bundle_out == null) return error.BackupExportDeadlineRequiresOutput;
    if (opts.cipher != null and opts.keyring == null) return error.BackupKeyRequired;
    if (opts.keyring != null and opts.bundle_out == null) return error.UnsupportedBundleOutput;
    if (opts.bundle_out) |path| if (std.mem.endsWith(u8, path, ".afe") and opts.keyring == null) return error.BackupKeyRequired;
    if (!opts.location_explicit) return error.BackupLocationRequired;
    if (opts.export_existing) {
        if (opts.backup_id == null or opts.bundle_out == null or opts.table_name != null or
            opts.tables_str != null or opts.list_backups or opts.list_limit_explicit or
            opts.list_cursor != null or opts.format != null or opts.url != null or
            opts.connection != null or opts.output != null or
            !std.mem.startsWith(u8, opts.location, "file://")) return error.UnsupportedBundleOutput;
        try backups_api.validateBackupId(opts.backup_id.?);
        return;
    }

    if (opts.table_name != null and opts.tables_str != null) return error.ConflictingTableSelection;
    if (opts.list_backups and (opts.table_name != null or opts.tables_str != null or opts.backup_id != null or opts.format != null or opts.bundle_out != null))
        return error.ConflictingBackupListArguments;
    if (!opts.list_backups and (opts.list_limit_explicit or opts.list_cursor != null)) return error.BackupPaginationRequiresList;
    if (opts.list_limit == 0 or opts.list_limit > max_backup_list_limit) return error.InvalidBackupListLimit;
    if (opts.list_cursor) |cursor| try validateBackupCursor(cursor);
    if (opts.format) |format| {
        if (!std.mem.eql(u8, format, "native") and !std.mem.eql(u8, format, "portable")) return error.UnsupportedBackupFormat;
    }
    if (opts.bundle_out != null and
        (opts.table_name == null or opts.tables_str != null or
            !std.mem.startsWith(u8, opts.location, "file://")))
        return error.UnsupportedBundleOutput;
}

fn validateBackupCursor(cursor: []const u8) !void {
    if (cursor.len == 0 or cursor.len > 128 or std.mem.eql(u8, cursor, ".") or std.mem.eql(u8, cursor, "..")) return error.InvalidBackupCursor;
    for (cursor) |c| if (!std.ascii.isAlphanumeric(c) and c != '-' and c != '_' and c != '.') return error.InvalidBackupCursor;
}

fn validateRestoreArgs(opts: RestoreArgs) !void {
    if (opts.deadline_ms != null and opts.input_path == null) return error.RestoreInputDeadlineRequiresInput;
    if (opts.stage_only and (opts.input_path == null or opts.job_id != null or opts.wait or
        opts.idempotency_key != null or opts.destination_primary_key_policy_id != null))
        return error.InvalidRestoreStage;
    if (opts.table_manifest_sha256) |digest| {
        if (opts.table_name == null or opts.backup_id == null or opts.input_path != null or
            opts.destination_primary_key_policy_id != null or opts.restore_mode != null or
            digest.len != 64 or std.mem.indexOfNone(u8, digest, "0123456789abcdef") != null)
            return error.InvalidTableManifestDigest;
    }
    if (opts.source_sha256 != null) {
        const input = opts.input_path orelse return error.ArchiveInputRequired;
        if (std.mem.endsWith(u8, input, ".aflite")) return error.ArchiveInputRequired;
    }
    if (opts.job_id) |job_id| {
        if (opts.table_name != null or opts.tables_str != null or opts.backup_id != null or opts.location_explicit or
            opts.restore_mode != null or opts.input_path != null or opts.keyring != null or opts.staging_dir != null or
            opts.connection != null or opts.idempotency_key != null or opts.destination_primary_key_policy_id != null)
            return error.RestoreJobLookupConflict;
        if (!antfly_client.AntflyClient.validRestoreJobId(job_id)) return error.InvalidRestoreJobId;
        return;
    }
    if (opts.input_path == null and (opts.keyring != null or opts.staging_dir != null)) return error.RestoreInputRequired;
    if (opts.table_name != null and opts.tables_str != null) return error.ConflictingTableSelection;
    if (opts.input_path) |input| {
        if (opts.tables_str != null or opts.table_name == null) return error.InvalidRestoreInputTarget;
        if (opts.restore_mode != null) return error.RestoreInputModeUnsupported;
        if (!isPortableRestoreInputPath(input)) return error.InvalidRestoreInputPath;
    }
    if (opts.destination_primary_key_policy_id) |value| {
        if (opts.table_name == null or opts.input_path != null or opts.restore_mode != null)
            return error.RestoreDestinationKeyPolicyRequiresTable;
        const id = @import("antfly_local_sources").common_table_storage.PrimaryKeyPolicyId.parse(value) catch
            return error.InvalidRestoreDestinationKeyPolicy;
        if (std.mem.allEqual(u8, &id.bytes, 0)) return error.InvalidRestoreDestinationKeyPolicy;
    }
    if (!opts.location_explicit) return error.RestoreLocationRequired;
}

fn isPortableRestoreInputPath(path: []const u8) bool {
    return std.mem.endsWith(u8, path, ".afe") or std.mem.endsWith(u8, path, ".aflite") or std.mem.endsWith(u8, path, ".afb") or std.mem.endsWith(u8, path, ".afb2");
}

fn restoreInputLocationAlloc(allocator: std.mem.Allocator, input_path: []const u8, opts: RestoreArgs) ![]u8 {
    _ = input_path;
    if (!opts.location_explicit) return error.RestoreInputLocationRequired;
    return try allocator.dupe(u8, opts.location);
}

fn parseTableNames(allocator: std.mem.Allocator, out: *std.ArrayListUnmanaged([]const u8), raw: []const u8) !void {
    var it = std.mem.splitScalar(u8, raw, ',');
    while (it.next()) |candidate| {
        const name = std.mem.trim(u8, candidate, " \t\r\n");
        if (name.len == 0) return error.InvalidTableName;
        if (out.items.len >= max_restore_tables) return error.TooManyRestoreTables;
        for (out.items) |existing| if (std.mem.eql(u8, existing, name)) return error.DuplicateTableName;
        try out.append(allocator, name);
    }
    if (out.items.len == 0) return error.InvalidTableName;
}

fn tableListFatal(err: anyerror) noreturn {
    switch (err) {
        error.InvalidTableName => cli.argumentError("--tables contains an empty table name", .{}),
        error.DuplicateTableName => cli.argumentError("--tables contains a duplicate table name", .{}),
        error.TooManyRestoreTables => cli.argumentError("--tables supports at most {d} table names", .{max_restore_tables}),
        else => cli.argumentError("invalid --tables value: {s}", .{@errorName(err)}),
    }
}

pub const usage =
    \\usage:
    \\  antfly backup --table <name> --backup-id <id> --connection <id> --location <uri> [--format native|portable] [--out <backup.afb|backup.afe> [--keyring FILE [--cipher CIPHER]] [--deadline-ms MS]] [--url <url>]
    \\  antfly backup --tables <a,b> --backup-id <id> --connection <id> --location <uri> [--format native|portable] [--url <url>]
    \\  antfly backup --list --connection <id> --location <uri> [--limit <1-1000>] [--cursor <cursor>] [--output json] [--url <url>]
    \\
    \\  antfly backup encrypt --input FILE.afb --out FILE.afe --keyring FILE [--cipher CIPHER] [--source-sha256 HEX] [--deadline-ms MS]
    \\  antfly backup manifest-statement --help
    \\  antfly backup verify-manifest --help
    \\  antfly backup verify --input FILE.afe --keyring FILE [--max-input-bytes N] [--max-expanded-bytes N]
    \\  antfly backup rewrap --input FILE.afe --out NEW.afe --keyring OLD --new-keyring NEW [--source-sha256 HEX] [--deadline-ms MS]
    \\  antfly backup rekey --input FILE.afe --out NEW.afe --keyring OLD --new-keyring NEW [--cipher CIPHER] [--source-sha256 HEX] [--deadline-ms MS]
    \\  antfly backup inspect --input FILE [--file-keyring FILE] [--keyring FILE] [--native-primary-keyring FILE --native-primary-owners FILE] [--staging-dir DIR] [--destination-capabilities FILE] [--max-input-bytes N] [--max-expanded-bytes N]
    \\
    \\notes:
    \\  Network backups are written by the server through the named connection.
    \\  --connection names an entry in the server's connections configuration.
    \\  It must grant backup.write (and restore.read to restore). For example:
    \\    {"connections":{"bk":{"kind":"external_io","capabilities":["backup.write","restore.read"],"external_io":{"protocol":"filesystem","root":"/srv/backups"}}}}
    \\  Use --connection bk --location file:///srv/backups with this configuration.
    \\  file:// paths are absolute and must be inside the connection root.
    \\  Table and cluster backups default to the portable format.
    \\  Backup listing returns one page and includes next_cursor when more results remain.
    \\  Plaintext portable exports also write <archive>.manifest.json. Keep both files together.
    \\  With --out, --deadline-ms limits local export after the server completes the backup.
    \\  Resume local export: antfly backup --export-existing --backup-id <id> --location <file-uri> --out <path> [--keyring FILE [--cipher CIPHER]] [--deadline-ms MS]
    \\  Use `antfly lite backup <db.aflite> --out <backup.afb>` for a local portable AFB2 artifact.
    \\
;

fn printBackupUsage() void {
    cli.output.notice("{s}", .{usage});
}

pub const restore_usage =
    \\usage:
    \\  antfly restore --job-id <id> [--wait] [--wait-timeout <seconds>] [--url <url>]
    \\  antfly restore --table <name> --backup-id <id> --connection <id> --location <uri> [--destination-primary-key-policy-id <id>] [--idempotency-key <key>] [--wait] [--wait-timeout <seconds>] [--url <url>]
    \\  antfly restore --tables <a,b> --backup-id <id> --connection <id> --location <uri> [--mode <mode>] [--idempotency-key <key>] [--wait] [--wait-timeout <seconds>] [--url <url>]
    \\  antfly restore --input FILE --table NAME --connection ID --location URI --stage-only [--keyring FILE] [--source-sha256 HEX] [--deadline-ms MS]
    \\  antfly restore --backup-id ID --table NAME --connection ID --location URI --table-manifest-sha256 HEX [--idempotency-key KEY]
    \\  antfly restore --input <db.aflite|backup.afb|backup.afb2|backup.afe> [--source-sha256 HEX] [--keyring FILE] [--staging-dir DIR] [--deadline-ms MS] --table <name> --connection <id> --location <shared-uri> [--backup-id <id>] [--idempotency-key <key>] [--wait] [--wait-timeout <seconds>] [--url <url>]
    \\
    \\notes:
    \\  --job-id reads an existing restore without submitting a new request.
    \\  --deadline-ms limits client-side input staging through manifest publication.
    \\  --wait-timeout separately limits job lookup and polling in seconds.
    \\  If waiting fails after admission, the known job is printed before exit.
    \\  `--input` auto-detects AFB1 portable, AFB2 portable, or AFB2 native.
    \\  Native input must be a self-contained full bundle.
    \\  Input restore requires a location writable by this client and readable
    \\  by the target's named connection. These may use different credentials.
    \\
;

fn printRestoreUsage() void {
    cli.output.notice("{s}", .{restore_usage});
}

fn nextRequired(args: *std.process.Args.Iterator) ![]const u8 {
    return args.next() orelse error.MissingArgument;
}

test "backup cli parser accepts help flag" {
    var argv = [_][*:0]const u8{"--help"};
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    const opts = try parseBackupArgs(&iter);
    try std.testing.expect(opts.help);
}

test "cluster backup CLI fails closed on incomplete and unknown results" {
    const completed = [_]antfly_client.types.TableBackupStatus{.{ .name = "docs", .status = "completed" }};
    const failed = [_]antfly_client.types.TableBackupStatus{.{ .name = "docs", .status = "failed" }};
    const partial = [_]antfly_client.types.TableBackupStatus{
        .{ .name = "docs", .status = "completed" },
        .{ .name = "events", .status = "failed" },
    };
    const unknown = [_]antfly_client.types.TableBackupStatus{.{ .name = "docs", .status = "queued" }};
    try validateClusterBackupResult("completed", &completed);
    try std.testing.expectError(error.ClusterBackupIncomplete, validateClusterBackupResult("partial", &partial));
    try std.testing.expectError(error.ClusterBackupIncomplete, validateClusterBackupResult("failed", &failed));
    try std.testing.expectError(error.InvalidBackupResponse, validateClusterBackupResult("completed", &failed));
    try std.testing.expectError(error.InvalidBackupResponse, validateClusterBackupResult("queued", &unknown));
}

test "backup cli parser rejects unknown arguments" {
    var argv = [_][*:0]const u8{ "--backup-id", "daily", "--bogus" };
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    try std.testing.expectError(error.UnknownArgument, parseBackupArgs(&iter));
}

test "backup cli accepts native AFB2 output from a shared local repository" {
    var argv = [_][*:0]const u8{
        "--table",
        "docs",
        "--format",
        "native",
        "--location",
        "file:///tmp/backups",
        "--out",
        "docs.afb",
        "--deadline-ms",
        "5000",
    };
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    const opts = try parseBackupArgs(&iter);
    try validateBackupArgs(opts);
    try std.testing.expectEqualStrings("docs.afb", opts.bundle_out.?);
    try std.testing.expectEqual(@as(u64, 5000), opts.deadline_ms.?);
    try std.testing.expect(opts.keyring == null);
}

test "backup export deadline is restricted to local archive output" {
    const existing = [_][*:0]const u8{ "--export-existing", "--backup-id", "daily", "--location", "file:///srv/backups", "--out", "docs.afe", "--keyring", "keys", "--deadline-ms", "100" };
    var iter = std.process.Args.Iterator.init(.{ .vector = &existing });
    const opts = try parseBackupArgs(&iter);
    try validateBackupArgs(opts);
    try std.testing.expectEqual(@as(u64, 100), opts.deadline_ms.?);
    const remote = [_][*:0]const u8{ "--table", "docs", "--location", "file:///srv/backups", "--connection", "writer", "--deadline-ms", "1" };
    var remote_args = std.process.Args.Iterator.init(.{ .vector = &remote });
    try std.testing.expectError(error.BackupExportDeadlineRequiresOutput, validateBackupArgs(try parseBackupArgs(&remote_args)));
    const duplicate = [_][*:0]const u8{ "--deadline-ms", "5", "--deadline-ms", "10" };
    var duplicate_args = std.process.Args.Iterator.init(.{ .vector = &duplicate });
    try std.testing.expectError(error.DuplicateArgument, parseBackupArgs(&duplicate_args));
    const invalid = [_][*:0]const u8{ "--deadline-ms", "0" };
    var invalid_args = std.process.Args.Iterator.init(.{ .vector = &invalid });
    try std.testing.expectError(error.InvalidArguments, parseBackupArgs(&invalid_args));
}

test "network backup requires explicit location" {
    var argv = [_][*:0]const u8{ "--backup-id", "daily", "--connection", "archive-writer" };
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    const opts = try parseBackupArgs(&iter);
    try std.testing.expectError(error.BackupLocationRequired, validateBackupArgs(opts));
}

test "backup rejects conflicting table selectors" {
    var argv = [_][*:0]const u8{ "--table", "one", "--tables", "two,three", "--location", "s3://archive/backups" };
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    const opts = try parseBackupArgs(&iter);
    try std.testing.expectError(error.ConflictingTableSelection, validateBackupArgs(opts));
}

test "backup list CLI exposes bounded cursor pagination" {
    var argv = [_][*:0]const u8{ "--list", "--location", "s3://archive/backups", "--limit", "250", "--cursor", "snap-024" };
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    const opts = try parseBackupArgs(&iter);
    try validateBackupArgs(opts);
    try std.testing.expectEqual(@as(usize, 250), opts.list_limit);
    try std.testing.expectEqualStrings("snap-024", opts.list_cursor.?);

    var invalid_argv = [_][*:0]const u8{ "--location", "s3://archive/backups", "--limit", "10" };
    var invalid_iter = std.process.Args.Iterator.init(.{ .vector = invalid_argv[0..] });
    try std.testing.expectError(error.BackupPaginationRequiresList, validateBackupArgs(try parseBackupArgs(&invalid_iter)));
}

test "restore cli parser accepts aflite input shape" {
    var argv = [_][*:0]const u8{
        "--input",
        "app.aflite",
        "--table",
        "docs",
        "--location",
        "file:///tmp/backups",
        "--backup-id",
        "lite-app",
    };
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    const opts = try parseRestoreArgs(&iter);
    try std.testing.expectEqualStrings("app.aflite", opts.input_path.?);
    try std.testing.expectEqualStrings("docs", opts.table_name.?);
    try std.testing.expectEqualStrings("file:///tmp/backups", opts.location);
    try std.testing.expect(opts.location_explicit);
    try std.testing.expectEqualStrings("lite-app", opts.backup_id.?);
}

test "restore CLI rejects ignored format selection" {
    var argv = [_][*:0]const u8{ "--table", "docs", "--format", "portable" };
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    try std.testing.expectError(error.UnknownArgument, parseRestoreArgs(&iter));
}

test "restore input location requires explicit shared staging" {
    const allocator = std.testing.allocator;

    var argv = [_][*:0]const u8{
        "--input",
        "app.aflite",
        "--table",
        "docs",
    };
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    const opts = try parseRestoreArgs(&iter);
    try std.testing.expect(!opts.location_explicit);

    try std.testing.expectError(error.RestoreInputLocationRequired, restoreInputLocationAlloc(allocator, opts.input_path.?, opts));
}

test "restore afb2 input is accepted and requires explicit shared staging" {
    const allocator = std.testing.allocator;

    var argv = [_][*:0]const u8{
        "--input",
        "app.afb2",
        "--table",
        "docs",
    };
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    const opts = try parseRestoreArgs(&iter);
    try std.testing.expect(!opts.location_explicit);
    try std.testing.expectError(error.RestoreLocationRequired, validateRestoreArgs(opts));

    try std.testing.expectError(error.RestoreInputLocationRequired, restoreInputLocationAlloc(allocator, opts.input_path.?, opts));
}

test "restore input deadline is positive and independent of job polling" {
    const argv = [_][*:0]const u8{ "--input", "input.afe", "--keyring", "keys", "--table", "docs", "--connection", "shared", "--location", "file:///repo", "--deadline-ms", "250", "--wait", "--wait-timeout", "3" };
    var args = std.process.Args.Iterator.init(.{ .vector = &argv });
    const opts = try parseRestoreArgs(&args);
    try validateRestoreArgs(opts);
    try std.testing.expectEqual(@as(u64, 250), opts.deadline_ms.?);
    try std.testing.expectEqual(@as(u64, 3000), opts.wait_timeout_ms);
    try std.testing.expectError(error.RestoreInputDeadlineRequiresInput, validateRestoreArgs(.{ .deadline_ms = 250, .job_id = "123" }));
    try std.testing.expectError(error.RestoreInputDeadlineRequiresInput, validateRestoreArgs(.{ .deadline_ms = 250, .backup_id = "snapshot" }));
    const duplicate = [_][*:0]const u8{ "--deadline-ms", "1", "--deadline-ms", "2" };
    var repeated = std.process.Args.Iterator.init(.{ .vector = &duplicate });
    try std.testing.expectError(error.DuplicateArgument, parseRestoreArgs(&repeated));
    const zero = [_][*:0]const u8{ "--deadline-ms", "0" };
    var invalid = std.process.Args.Iterator.init(.{ .vector = &zero });
    try std.testing.expectError(error.InvalidArguments, parseRestoreArgs(&invalid));
    try validateRestoreArgs(.{ .stage_only = true, .input_path = "input.aflite", .table_name = "docs", .location_explicit = true, .deadline_ms = 1 });
}

test "restore input staging checkpoint preserves cancellation and deadline status across the private bridge" {
    const Probe = struct {
        failure: ?anyerror = null,
        fn check(raw: *const anyopaque) !void {
            const self: *const @This() = @ptrCast(@alignCast(raw));
            if (self.failure) |err| return err;
        }
    };
    var probe: Probe = .{};
    const options: lite_restore_staging.StageOptions = .{ .cancellation = .{ .ptr = &probe, .check_fn = Probe.check } };
    const bridge = lite_restore_staging.StageCheckpoint.fromToken(&options.cancellation);
    const token = bridge.token();
    try token.check();
    probe.failure = error.DeadlineExceeded;
    try std.testing.expectError(error.DeadlineExceeded, token.check());
    probe.failure = error.Canceled;
    try std.testing.expectError(error.Canceled, token.check());
}

test "restore cli parser accepts help flag" {
    var argv = [_][*:0]const u8{"help"};
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    const opts = try parseRestoreArgs(&iter);
    try std.testing.expect(opts.help);
}

test "network restore requires explicit location" {
    var argv = [_][*:0]const u8{ "--backup-id", "daily", "--connection", "archive-reader" };
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    const opts = try parseRestoreArgs(&iter);
    try std.testing.expectError(error.RestoreLocationRequired, validateRestoreArgs(opts));
}

test "restore rejects conflicting table selectors" {
    var argv = [_][*:0]const u8{ "--table", "one", "--tables", "two,three", "--location", "s3://archive/backups" };
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    const opts = try parseRestoreArgs(&iter);
    try std.testing.expectError(error.ConflictingTableSelection, validateRestoreArgs(opts));
}

test "restore cli parser keeps mode visible for input validation" {
    var argv = [_][*:0]const u8{
        "--input",
        "app.aflite",
        "--table",
        "docs",
        "--mode",
        "replace",
    };
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    const opts = try parseRestoreArgs(&iter);
    try std.testing.expectEqualStrings("app.aflite", opts.input_path.?);
    try std.testing.expectEqualStrings("replace", opts.restore_mode.?);
}

test "restore cli validation rejects mode with input restore" {
    var argv = [_][*:0]const u8{
        "--input",
        "app.aflite",
        "--table",
        "docs",
        "--mode",
        "replace",
    };
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    const opts = try parseRestoreArgs(&iter);
    try std.testing.expectError(error.RestoreInputModeUnsupported, validateRestoreArgs(opts));
}

test "restore cli validation rejects unsupported input extension" {
    var argv = [_][*:0]const u8{
        "--input",
        "app.db",
        "--table",
        "docs",
    };
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    const opts = try parseRestoreArgs(&iter);
    try std.testing.expectError(error.InvalidRestoreInputPath, validateRestoreArgs(opts));
}

test "restore wait shares a strict deadline across lookup and polling" {
    const budget: backup_wait.WaitBudget = .{ .started_ns = 3, .timeout_ns = 100 };
    try std.testing.expectEqual(100, try budget.remainingNsAt(3));
    try std.testing.expectEqual(1, try budget.remainingNsAt(102));
    try std.testing.expectError(error.RestoreWaitTimeout, budget.remainingNsAt(103));
    try std.testing.expectError(error.RestoreWaitTimeout, budget.remainingNsAt(104));
    const immediate = backup_wait.WaitBudget.start(0);
    try std.testing.expectError(error.RestoreWaitTimeout, immediate.remainingNsAt(immediate.started_ns));
    const saturated = backup_wait.WaitBudget.start(std.math.maxInt(u64));
    try std.testing.expectEqual(std.math.maxInt(u64), try saturated.remainingNsAt(saturated.started_ns));
}

test "restore polling response classification retries transient statuses" {
    var raw_status: u32 = 0;
    while (raw_status <= std.math.maxInt(u16)) : (raw_status += 1) {
        const status: u16 = @intCast(raw_status);
        var state = RestorePollState{};
        const initial_expected: RestorePollDisposition = switch (status) {
            404, 408, 429, 500, 502, 503, 504 => .retry,
            else => .invalid,
        };
        try std.testing.expectEqual(initial_expected, state.observe(status, false));
    }

    var success_state = RestorePollState{ .consecutive_ambiguous_polls = restore_poll_ambiguous_grace_polls };
    try std.testing.expectEqual(.use_data, success_state.observe(200, true));
    try std.testing.expectEqual(@as(u8, 0), success_state.consecutive_ambiguous_polls);
    try std.testing.expectEqual(.invalid, success_state.observe(200, false));
}

test "restore polling response classification bounds consecutive ambiguity" {
    for ([_]u16{ 404, 500 }) |status| {
        var state = RestorePollState{};
        for (0..restore_poll_ambiguous_grace_polls) |_| {
            try std.testing.expectEqual(.retry, state.observe(status, false));
        }
        try std.testing.expectEqual(.invalid, state.observe(status, false));
    }
}

test "restore polling response classification resets ambiguity after recovery" {
    var state = RestorePollState{};
    for (0..restore_poll_ambiguous_grace_polls) |_| {
        try std.testing.expectEqual(.retry, state.observe(404, false));
    }

    // A long-running restore can produce many healthy observations before a
    // follower or upstream briefly becomes ambiguous again.
    try std.testing.expectEqual(.use_data, state.observe(200, true));
    for (0..32) |_| try std.testing.expectEqual(.use_data, state.observe(200, true));
    for (0..restore_poll_ambiguous_grace_polls) |_| {
        try std.testing.expectEqual(.retry, state.observe(500, false));
    }

    // Explicitly transient statuses also break an ambiguous streak.
    try std.testing.expectEqual(.retry, state.observe(503, false));
    try std.testing.expectEqual(.retry, state.observe(404, false));
}

test "restore cli accepts a destination key policy only for published table backups" {
    const policy_id = "1234567890abcdef1234567890abcdef";
    var argv = [_][*:0]const u8{ "--table", "docs", "--backup-id", "daily", "--location", "file:///backups", "--connection", "reader", "--destination-primary-key-policy-id", policy_id };
    var iter = std.process.Args.Iterator.init(.{ .vector = &argv });
    const opts = try parseRestoreArgs(&iter);
    try validateRestoreArgs(opts);
    try std.testing.expectEqualStrings(policy_id, opts.destination_primary_key_policy_id.?);

    var invalid = opts;
    invalid.destination_primary_key_policy_id = "00000000000000000000000000000000";
    try std.testing.expectError(error.InvalidRestoreDestinationKeyPolicy, validateRestoreArgs(invalid));
    invalid = opts;
    invalid.input_path = "backup.afe";
    try std.testing.expectError(error.RestoreDestinationKeyPolicyRequiresTable, validateRestoreArgs(invalid));
    invalid = opts;
    invalid.table_name = null;
    try std.testing.expectError(error.RestoreDestinationKeyPolicyRequiresTable, validateRestoreArgs(invalid));
}

test "restore cli parser rejects unknown arguments" {
    var argv = [_][*:0]const u8{ "--input", "app.aflite", "--table", "docs", "--bogus" };
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    try std.testing.expectError(error.UnknownArgument, parseRestoreArgs(&iter));
}

test "restore table list trims names and rejects ambiguous input" {
    var names = std.ArrayListUnmanaged([]const u8).empty;
    defer names.deinit(std.testing.allocator);
    try parseTableNames(std.testing.allocator, &names, " alpha, beta ");
    try std.testing.expectEqual(@as(usize, 2), names.items.len);
    try std.testing.expectEqualStrings("alpha", names.items[0]);
    try std.testing.expectEqualStrings("beta", names.items[1]);

    names.clearRetainingCapacity();
    try std.testing.expectError(error.InvalidTableName, parseTableNames(std.testing.allocator, &names, "alpha,,beta"));
    names.clearRetainingCapacity();
    try std.testing.expectError(error.DuplicateTableName, parseTableNames(std.testing.allocator, &names, "alpha,alpha"));
}

test "backup inspect requires a source and rejects restore options" {
    var args = [_][*:0]const u8{ "--input", "snapshot.bin", "--destination-capabilities", "destination.json", "--max-input-bytes", "1024" };
    var iter = std.process.Args.Iterator.init(.{ .vector = &args });
    const opts = try parseInspectArgs(&iter);
    try validateInspectArgs(opts);
    try std.testing.expectEqualStrings("snapshot.bin", opts.input_path.?);
    try std.testing.expectEqual(@as(u64, 1024), opts.max_input_bytes);
    try std.testing.expectError(error.InvalidInspectArguments, validateInspectArgs(.{}));
    try std.testing.expectError(error.InvalidInspectArguments, validateInspectArgs(.{ .input_path = "db", .max_expanded_bytes = 0 }));
    for ([_][]const u8{ "--table", "--connection", "--location", "--url", "--wait", "--dry-run", "--preflight" }) |flag| {
        var invalid = [_][*:0]const u8{try std.testing.allocator.dupeSentinel(u8, flag, 0)};
        defer std.testing.allocator.free(std.mem.span(invalid[0]));
        var bad = std.process.Args.Iterator.init(.{ .vector = &invalid });
        try std.testing.expectError(error.UnknownArgument, parseInspectArgs(&bad));
    }
    var old = [_][*:0]const u8{"--preflight"};
    var old_iter = std.process.Args.Iterator.init(.{ .vector = &old });
    try std.testing.expectError(error.UnknownArgument, parseRestoreArgs(&old_iter));
}

// Snapshot synchronization has its own offline command; backup restore must not
// silently accept its narrower schema policy or destination-file arguments.
test "restore rejects offline sync options" {
    for ([_][*:0]const u8{ "--data-only", "--out", "--definition", "--max-input-bytes", "--max-expanded-bytes" }) |flag| {
        var argv = [_][*:0]const u8{flag};
        var args = std.process.Args.Iterator.init(.{ .vector = &argv });
        try std.testing.expectError(error.UnknownArgument, parseRestoreArgs(&args));
    }
}
