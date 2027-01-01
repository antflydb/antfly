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

//! Storage migration operator: drive online HTTP jobs or migrate a stopped
//! table under the catalog lock shared with standalone startup. Offline mode
//! must not run alongside an older binary that does not acquire that lock.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const antfly = struct {
    const vector_migration = @import("antfly_local_sources").common_vector_migration;
    const migration_files = @import("../common/migration_files.zig");
    const metadata = @import("../metadata/mod.zig");
    const vector_migration_offline = @import("../storage/vector_migration_offline.zig");
};
const migration = antfly.vector_migration;
const catalog_checkpoint = @import("../metadata/quepaxa_catalog_checkpoint.zig");

const lsm = @import("antfly_local_sources").storage_lsm_backend_mod;

const doctor_usage =
    \\Usage: antfly doctor --data-dir <offline-directory>
    \\  Read-only validation of local LSM manifests, checkpoints and journals.
    \\  Use a stopped server's directory or a consistent offline copy.
    \\  Does not check WAL, table contents, or the completeness of a backup.
    \\
;

pub fn runDoctor(init: std.process.Init, args: *std.process.Args.Iterator) !void {
    const option = args.next() orelse "";
    if (std.mem.eql(u8, option, "--help") or std.mem.eql(u8, option, "-h")) {
        std.debug.print("{s}", .{doctor_usage});
        return;
    }
    const root = args.next() orelse "";
    if (!std.mem.eql(u8, option, "--data-dir") or root.len == 0 or args.next() != null) {
        std.debug.print("{s}", .{doctor_usage});
        return error.CliDiagnosticReported;
    }
    inspectDirectory(init.gpa, init.io, root) catch |err| {
        if (err != error.CliDiagnosticReported)
            std.debug.print("antfly doctor: incomplete scan root={s} err={s}\n", .{ root, @errorName(err) });
        return error.CliDiagnosticReported;
    };
}

// Check all potential dependencies before replay opens any of them. The
// walk order is unspecified and a FIFO can block even a read-only open.
// Use an independent directory stream so we don't advance the walker.
fn regularManifestFiles(io: std.Io, dir: std.Io.Dir, parent: []const u8) !bool {
    const scan = try dir.openDir(io, ".", .{ .iterate = true });
    defer scan.close(io);
    var it = scan.iterate();
    while (try it.next(io)) |child| {
        if (child.kind == .file or lsm.repository.manifest_set.identify(child.name) == null) continue;
        std.debug.print("FAIL {s} file={s} expected regular file\n", .{ parent, child.name });
        return false;
    }
    return true;
}

fn inspectDirectory(alloc: std.mem.Allocator, io: std.Io, root: []const u8) !void {
    const directory = try std.Io.Dir.cwd().openDir(io, root, .{ .iterate = true, .follow_symlinks = false });
    defer directory.close(io);
    var walker = try directory.walk(alloc);
    defer walker.deinit();
    var native = try lsm.NativeStorage.init(alloc, .threaded);
    defer native.deinit();
    var checked: usize = 0;
    var failures: usize = 0;
    while (try walker.next(io)) |entry| {
        if (!std.mem.eql(u8, entry.basename, "manifest.bin")) {
            // A lost descriptor would otherwise make an entire store invisible
            // to a scan, even when sibling generations are still present.
            if (lsm.repository.manifest_set.identify(entry.basename) != null) {
                entry.dir.access(io, "manifest.bin", .{}) catch |err| {
                    std.debug.print("FAIL {s} cannot locate sibling manifest.bin err={s}\n", .{ entry.path, @errorName(err) });
                    failures += 1;
                };
            }
            continue;
        }
        if (entry.kind != .file) {
            std.debug.print("FAIL {s} expected regular file\n", .{entry.path});
            failures += 1;
            continue;
        }
        const parent = std.fs.path.dirname(entry.path) orelse ".";
        if (!try regularManifestFiles(io, entry.dir, parent)) {
            failures += 1;
            continue;
        }
        const store = try std.fs.path.join(alloc, &.{ root, parent });
        defer alloc.free(store);
        checked += 1;
        var diagnostic: lsm.repository.manifest_set.Diagnostic = .{};
        const tail = lsm.repository.inspectManifest(native.storage(), alloc, store, &diagnostic) catch |err| {
            std.debug.print("FAIL {s} {f} err={s}\n", .{ parent, diagnostic, @errorName(err) });
            failures += 1;
            continue;
        };
        if (tail != 0) {
            std.debug.print("WARN {s} incomplete active journal tail bytes={d}, ignored during replay\n", .{ parent, tail });
        } else std.debug.print("PASS {s}\n", .{parent});
    }
    std.debug.print("Checked {d} local manifests, {d} failures. WAL and table contents were not checked.\n", .{ checked, failures });
    if (checked == 0 or failures != 0) return error.CliDiagnosticReported;
}

pub fn runFromIterator(init: std.process.Init, iterator: *std.process.Args.Iterator) !void {
    const kind = iterator.next() orelse {
        printUsage();
        return;
    };
    if (std.mem.eql(u8, kind, "--help") or std.mem.eql(u8, kind, "-h")) {
        printUsage();
        return;
    }
    if (std.mem.eql(u8, kind, "managed-checkpoint")) return @import("managed_checkpoint.zig").run(init, iterator);
    const rewrap_snapshot = std.mem.eql(u8, kind, "rewrap-raft-snapshot");
    if (rewrap_snapshot or std.mem.eql(u8, kind, "verify-raft-snapshot")) {
        const rotation = @import("../raft/storage/snapshot_rotation.zig");
        const first = iterator.next() orelse return error.InvalidArguments;
        const inner_only = std.mem.eql(u8, first, "--inner-only");
        if (rewrap_snapshot and inner_only) return error.InvalidArguments;
        const path = if (inner_only) iterator.next() orelse return error.InvalidArguments else first;
        const Binding = union(enum) {
            group: u64,
            journal: struct { owner: []const u8, keyring: []const u8, replacement: ?[]const u8 },
        };
        const binding: Binding = if (inner_only)
            .{ .group = try readPositiveId(iterator) }
        else
            .{ .journal = .{
                .owner = iterator.next() orelse return error.InvalidArguments,
                .keyring = iterator.next() orelse return error.InvalidArguments,
                .replacement = if (rewrap_snapshot) iterator.next() orelse return error.InvalidArguments else null,
            } };
        const index = try readPositiveId(iterator);
        const term = try readPositiveId(iterator);
        var limit: ?u64 = null;
        var ring: ?[]const u8 = null;
        var scope: ?[16]u8 = null;
        while (iterator.next()) |flag| {
            if (std.mem.eql(u8, flag, "--max-input-bytes") and limit == null) {
                limit = try readPositiveId(iterator);
            } else if (std.mem.eql(u8, flag, "--transfer-keyring") and ring == null) {
                ring = iterator.next() orelse return error.InvalidArguments;
                if (ring.?.len == 0) return error.InvalidArguments;
            } else if (std.mem.eql(u8, flag, "--transfer-scope") and scope == null) {
                const hex = iterator.next() orelse return error.InvalidArguments;
                var raw: [16]u8 = undefined;
                if (hex.len != 32) return error.InvalidArguments;
                _ = std.fmt.hexToBytes(&raw, hex) catch return error.InvalidArguments;
                if (std.mem.allEqual(u8, &raw, 0) or !std.mem.eql(u8, hex, &std.fmt.bytesToHex(raw, .lower))) return error.InvalidArguments;
                scope = raw;
            } else return error.InvalidArguments;
        }
        if ((ring == null) != (scope == null)) return error.InvalidArguments;
        const transfer: ?rotation.Transfer = if (ring) |path_ring| .{ .keyring = path_ring, .scope = scope.? } else null;
        const max_bytes = limit orelse @import("antfly_local_sources").common_backup_files.default_input_limit;
        const report = switch (binding) {
            .group => |group| try rotation.verifyInner(init.gpa, init.io, .{
                .path = path,
                .group = group,
                .index = index,
                .term = term,
                .max_bytes = max_bytes,
                .transfer = transfer orelse return error.InvalidArguments,
            }),
            .journal => |journal| try rotation.run(init.gpa, init.io, .{
                .path = path,
                .owner = journal.owner,
                .keyring = journal.keyring,
                .replacement = journal.replacement,
                .index = index,
                .term = term,
                .max_bytes = max_bytes,
                .transfer = transfer,
            }),
        };
        defer init.gpa.free(report);
        return printVerification(init.io, report);
    }
    if (std.mem.eql(u8, kind, "verify-native-return-bundle")) {
        const inventory = @import("../data/native_return_inventory.zig");
        const input: inventory.Input = .{
            .directory = iterator.next() orelse return error.InvalidArguments,
            .keyring = iterator.next() orelse return error.InvalidArguments,
            .group = try readPositiveId(iterator),
            .index = try readPositiveId(iterator),
            .source_epoch = try readPositiveId(iterator),
            .scope = try readHexIdentity(16, iterator),
            .image_sha256 = try readHexIdentity(32, iterator),
        };
        if (iterator.next() != null) return error.InvalidArguments;
        const report = try inventory.verify(init.gpa, init.io, input);
        defer init.gpa.free(report);
        return printVerification(init.io, report);
    }
    if (std.mem.eql(u8, kind, "verify-native-return-lineage")) {
        const lineage = @import("../data/native_return_inventory.zig").lineage;
        var input: lineage.Input = .{
            .directory = iterator.next() orelse return error.InvalidArguments,
            .keyring = iterator.next() orelse return error.InvalidArguments,
            .envelope = try readHexIdentity(32, iterator),
            .incarnation = try readHexIdentity(32, iterator),
            .node = try readPositiveId(iterator),
            .group = try readPositiveId(iterator),
            .epoch = try readPositiveId(iterator),
            .activation_path = iterator.next() orelse return error.InvalidArguments,
            .activation = try readHexIdentity(32, iterator),
            .cutover_path = iterator.next() orelse return error.InvalidArguments,
            .cutover = try readHexIdentity(32, iterator),
            .authorized = try readHexIdentity(32, iterator),
        };
        if (iterator.next()) |flag| {
            if (!std.mem.eql(u8, flag, "--archive-manifest")) return error.InvalidArguments;
            input.archive = try readHexIdentity(32, iterator);
        }
        if (iterator.next() != null) return error.InvalidArguments;
        const report = try lineage.verify(init.gpa, init.io, input);
        defer init.gpa.free(report);
        return printVerification(init.io, report);
    }
    if (std.mem.eql(u8, kind, "rewrap-quepaxa-catalog")) {
        const path = iterator.next() orelse return error.InvalidArguments;
        const incarnation = try readHexIdentity(32, iterator);
        const id = try readHexIdentity(16, iterator);
        const current = iterator.next() orelse return error.InvalidArguments;
        const replacement = iterator.next() orelse return error.InvalidArguments;
        return runCatalogCheckpoint(init, iterator, path, incarnation, .{
            .rewrap = .{ .id = id, .current = current, .replacement = replacement },
        });
    }
    if (std.mem.eql(u8, kind, "verify-quepaxa-compaction")) {
        const path = iterator.next() orelse return error.InvalidArguments;
        const incarnation = try readHexIdentity(32, iterator);
        const application = try readPositiveId(iterator);
        const group = try readPositiveId(iterator);
        const epoch = try readPositiveId(iterator);
        if (application == catalog_checkpoint.application or group == catalog_checkpoint.group) {
            if (application != catalog_checkpoint.application or group != catalog_checkpoint.group or
                epoch != catalog_checkpoint.epoch) return error.InvalidArguments;
            return runCatalogCheckpoint(init, iterator, path, incarnation, .{ .verify = null });
        }
        const limit = if (iterator.next()) |flag| blk: {
            if (!std.mem.eql(u8, flag, "--max-input-bytes")) return error.InvalidArguments;
            break :blk try readPositiveId(iterator);
        } else @import("antfly_local_sources").common_backup_files.default_input_limit;
        if (path.len == 0 or iterator.next() != null) return error.InvalidArguments;
        const report = try @import("../data/quepaxa_history_archives.zig").verifyCompaction(init.gpa, init.io, path, incarnation, application, group, epoch, limit);
        defer init.gpa.free(report);
        return printVerification(init.io, report);
    }
    if (std.mem.eql(u8, kind, "verify-quepaxa-history")) {
        const path = iterator.next() orelse return error.InvalidArguments;
        const ring = iterator.next() orelse return error.InvalidArguments;
        const manifest_hash = try readHexIdentity(32, iterator);
        if (path.len == 0 or ring.len == 0 or iterator.next() != null) return error.InvalidArguments;
        var buffer: [4096]u8 = undefined;
        var reader = std.Io.File.stdin().readerStreaming(init.io, &buffer);
        const json = try reader.interface.allocRemaining(init.gpa, .limited(4096));
        defer init.gpa.free(json);
        const history = @import("../data/quepaxa_history_archives.zig");
        const report = try history.verifyRetained(init.gpa, init.io, path, ring, manifest_hash, json);
        defer init.gpa.free(report);
        return printVerification(init.io, report);
    }
    const evidence = @import("../raft/storage/retained_cohort_evidence.zig");
    if (std.mem.eql(u8, kind, "verify-raft-cohort-selection")) {
        const path = iterator.next() orelse return error.InvalidArguments;
        const keyring = iterator.next() orelse return error.InvalidArguments;
        const group = try readPositiveId(iterator);
        const enrollment = try readHexIdentity(32, iterator);
        const cohort = try readHexIdentity(32, iterator);
        const file_id = try readHexIdentity(16, iterator);
        const report = try evidence.verifySelection(init.gpa, init.io, .{
            .path = path,
            .keyring = keyring,
            .binding = .{ .group = group, .enrollment = enrollment, .cohort = cohort, .file_id = file_id },
            .max_bytes = try parseInputLimit(iterator),
        });
        defer init.gpa.free(report);
        return printVerification(init.io, report);
    }
    if (std.mem.eql(u8, kind, "verify-raft-rotation-capture")) {
        const path = iterator.next() orelse return error.InvalidArguments;
        const keyring = iterator.next() orelse return error.InvalidArguments;
        const cut = try readCohortCut(iterator);
        const scope = try readHexIdentity(16, iterator);
        const sequence = try readPositiveId(iterator);
        const report = try evidence.verifyCapture(init.gpa, init.io, .{
            .path = path,
            .keyring = keyring,
            .cut = cut,
            .scope = scope,
            .sequence = sequence,
            .max_bytes = try parseInputLimit(iterator),
        });
        defer init.gpa.free(report);
        return printVerification(init.io, report);
    }
    if (std.mem.eql(u8, kind, "verify-raft-cohort-snapshot")) {
        const path = iterator.next() orelse return error.InvalidArguments;
        const owner = iterator.next() orelse return error.InvalidArguments;
        const keyring = iterator.next() orelse return error.InvalidArguments;
        const transfer_keyring = iterator.next() orelse return error.InvalidArguments;
        const cut = try readCohortCut(iterator);
        const scope = try readHexIdentity(16, iterator);
        const report = try evidence.verify(init.gpa, init.io, .{
            .path = path,
            .owner = owner,
            .keyring = keyring,
            .transfer_keyring = transfer_keyring,
            .cut = cut,
            .scope = scope,
            .max_bytes = try parseInputLimit(iterator),
        });
        defer init.gpa.free(report);
        return printVerification(init.io, report);
    }
    if (std.mem.eql(u8, kind, "verify-raft-managed-primary")) {
        const physical = @import("../raft/storage/retained_physical_generation.zig");
        const path = iterator.next() orelse return error.InvalidArguments;
        const directory_keyring = iterator.next() orelse return error.InvalidArguments;
        const field_keyring = iterator.next() orelse return error.InvalidArguments;
        const primary_kind = std.meta.stringToEnum(physical.PrimaryKind, iterator.next() orelse return error.InvalidArguments) orelse return error.InvalidArguments;
        const binding = try readHexIdentity(32, iterator);
        const file_id = try readHexIdentity(16, iterator);
        const report = try physical.verifyPrimary(init.gpa, init.io, .{
            .path = path,
            .primary_binding = binding,
            .file_id = file_id,
            .kind = primary_kind,
            .directory_keyring = directory_keyring,
            .field_keyring = field_keyring,
            .max_bytes = try parseInputLimit(iterator),
        });
        defer init.gpa.free(report);
        return printVerification(init.io, report);
    }
    const verify_ordinary_raft = std.mem.eql(u8, kind, "verify-raft-ordinary-state");
    if (verify_ordinary_raft or std.mem.eql(u8, kind, "verify-raft-physical-generation")) {
        const physical = @import("../raft/storage/retained_physical_generation.zig");
        const path = iterator.next() orelse return error.InvalidArguments;
        const directory_keyring = iterator.next() orelse return error.InvalidArguments;
        const field_keyring = if (verify_ordinary_raft) null else iterator.next() orelse return error.InvalidArguments;
        const transfer_keyring = iterator.next() orelse return error.InvalidArguments;
        const options = try parseRaftAuditOptions(iterator);
        var buffer: [4096]u8 = undefined;
        var reader = std.Io.File.stdin().readerStreaming(init.io, &buffer);
        const json = try reader.interface.allocRemaining(init.gpa, .limited(physical.descriptor_limit));
        defer init.gpa.free(json);
        const report = if (verify_ordinary_raft) report: {
            const parsed = try record_reader.parseFromSlice(physical.OrdinaryDescriptor, init.gpa, json, .{});
            defer parsed.deinit();
            break :report try physical.verifyOrdinary(init.gpa, init.io, .{
                .path = path,
                .descriptor = parsed.value,
                .directory_keyring = directory_keyring,
                .transfer_keyring = if (std.mem.eql(u8, transfer_keyring, "-")) null else transfer_keyring,
                .max_bytes = options.limit,
                .audit_wal_ciphers = options.audit_wal_ciphers,
                .audit_manifest_ciphers = options.audit_manifest_ciphers,
                .audit_run_ciphers = options.audit_run_ciphers,
            });
        } else report: {
            const parsed = try record_reader.parseFromSlice(physical.Descriptor, init.gpa, json, .{});
            defer parsed.deinit();
            break :report try physical.verify(init.gpa, init.io, .{
                .path = path,
                .descriptor = parsed.value,
                .directory_keyring = directory_keyring,
                .field_keyring = field_keyring.?,
                .transfer_keyring = transfer_keyring,
                .max_bytes = options.limit,
                .audit_wal_ciphers = options.audit_wal_ciphers,
                .audit_manifest_ciphers = options.audit_manifest_ciphers,
                .audit_run_ciphers = options.audit_run_ciphers,
            });
        };
        defer init.gpa.free(report);
        return printVerification(init.io, report);
    }
    if (std.mem.eql(u8, kind, "verify-restore-spool-key")) {
        const path = iterator.next() orelse return error.InvalidArguments;
        const owner = iterator.next() orelse return error.InvalidArguments;
        const hex = iterator.next() orelse return error.InvalidArguments;
        const keyring = iterator.next() orelse return error.InvalidArguments;
        if (iterator.next() != null or owner.len == 0 or hex.len != 64) return error.InvalidArguments;
        var scope: [32]u8 = undefined;
        _ = std.fmt.hexToBytes(&scope, hex) catch return error.InvalidArguments;
        const report = try @import("../api/restore_spool.zig").verifyEnvelope(init.gpa, init.io, path, owner, scope, keyring);
        defer init.gpa.free(report);
        return printVerification(init.io, report);
    }
    if (std.mem.eql(u8, kind, "export-encrypted-directory")) {
        return exportEncryptedDirectory(init, iterator);
    }
    if (std.mem.eql(u8, kind, "restore-encrypted-directory")) {
        const db = @import("antfly_local_sources").capi_db;
        var options = db.EncryptedDirectoryRestore{
            .backup_path = iterator.next() orelse return error.InvalidArguments,
            .dest_path = iterator.next() orelse return error.InvalidArguments,
            .archive_keyring = iterator.next() orelse return error.InvalidArguments,
            .owner = iterator.next() orelse return error.InvalidArguments,
            .directory_keyring = iterator.next() orelse return error.InvalidArguments,
        };
        var config: ?[]u8 = null;
        defer if (config) |bytes| init.gpa.free(bytes);
        var secret: [4097]u8 = undefined;
        defer std.crypto.secureZero(u8, &secret);
        var authority_path: ?[]const u8 = null;
        while (iterator.next()) |flag| {
            const value = iterator.next() orelse return error.InvalidArguments;
            if (std.mem.eql(u8, flag, "--source-sha256")) {
                if (options.source_sha256 != null) return error.DuplicateArgument;
                options.source_sha256 = try @import("antfly_local_sources").common_backup_files.parseSourceSha256(value);
            } else if (std.mem.eql(u8, flag, "--protected-authority")) {
                if (authority_path != null) return error.DuplicateArgument;
                authority_path = value;
            } else return error.InvalidArguments;
        }
        if (authority_path) |config_path| {
            config = try std.Io.Dir.cwd().readFileAlloc(init.io, config_path, init.gpa, .limited(64 * 1024));
            const input = std.Io.File.stdin();
            if (try input.isTty(init.io)) return error.InteractiveSigningSecret;
            var buffer: [4096]u8 = undefined;
            defer std.crypto.secureZero(u8, &buffer);
            var reader = input.readerStreaming(init.io, &buffer);
            const len = try reader.interface.readSliceShort(&secret);
            if (len < 32 or len > 4096) return error.InvalidArguments;
            options.authority = .{ .config_json = config.?, .signing_secret = secret[0..len] };
        }
        const report = try std.json.Stringify.valueAlloc(init.gpa, db.RestoreReport{ .format = "directory", .path = options.dest_path }, .{});
        defer init.gpa.free(report);
        try db.restoreEncryptedDatabasePathToDirectory(init.gpa, init.io, options);
        return printVerification(init.io, report);
    }
    if (std.mem.eql(u8, kind, "migrate-quepaxa-metadata")) {
        const metadata_migration = @import("../storage/quepaxa_metadata_migration.zig");
        const path = iterator.next() orelse return error.InvalidArguments;
        const role = std.meta.stringToEnum(metadata_migration.Kind, iterator.next() orelse return error.InvalidArguments) orelse return error.InvalidArguments;
        const node = try readPositiveId(iterator);
        const group = try readPositiveId(iterator);
        const identity = iterator.next() orelse return error.InvalidArguments;
        if (identity.len != 32) return error.InvalidArguments;
        var words = std.mem.splitScalar(u8, iterator.next() orelse return error.InvalidArguments, ',');
        var members: [5]u64 = undefined;
        var count: usize = 0;
        while (words.next()) |word| {
            if (count == members.len) return error.InvalidArguments;
            members[count] = std.fmt.parseUnsigned(u64, word, 10) catch return error.InvalidArguments;
            count += 1;
        }
        const wal_keyring = iterator.next() orelse return error.InvalidArguments;
        const metadata_keyring = iterator.next() orelse return error.InvalidArguments;
        if (iterator.next() != null) return error.InvalidArguments;
        const report = try metadata_migration.migrate(init.gpa, init.io, .{
            .path = path,
            .kind = role,
            .node = node,
            .group = group,
            .incarnation = identity[0..32].*,
            .members = members[0..count],
            .wal_keyring = wal_keyring,
            .metadata_keyring = metadata_keyring,
        });
        const json = try std.json.Stringify.valueAlloc(init.gpa, report, .{});
        defer init.gpa.free(json);
        return printVerification(init.io, json);
    }
    if (std.mem.eql(u8, kind, "recover-vector-block")) {
        const damaged = iterator.next() orelse return error.InvalidArguments;
        const references = iterator.next() orelse return error.InvalidArguments;
        const donors = iterator.next() orelse return error.InvalidArguments;
        const output = iterator.next() orelse return error.InvalidArguments;
        if (iterator.next() != null) return error.InvalidArguments;
        const recovery = @import("antfly_local_sources").storage_vector_block_store.recovery;
        const repaired = try recovery.recover(init.gpa, init.io, damaged, references, donors, output);
        std.debug.print("Recovered {d} authenticated source vectors. Output: {s}\n", .{ repaired, output });
        return;
    }
    if (!std.mem.eql(u8, kind, "migrate")) return runLocalStorage(init, kind, iterator);
    const alloc = init.arena.allocator();
    var arguments: std.ArrayListUnmanaged([]const u8) = .empty;
    while (iterator.next()) |arg| try arguments.append(alloc, arg);
    const args = arguments.items;
    var url: ?[]const u8 = null;
    var action: []const u8 = "run";
    var catalog_path: ?[]const u8 = null;
    var replicas: ?[]const u8 = null;
    var table_name: ?[]const u8 = null;
    var job_id: ?[]const u8 = null;
    var target: ?[]const u8 = null;
    var budget: migration.Budget = .{};
    var once = false;
    var cancelling = false;
    var i: usize = 0;
    while (i < args.len) : (i += 1) {
        if (std.mem.eql(u8, args[i], "--help") or std.mem.eql(u8, args[i], "-h")) {
            printUsage();
            return;
        }
        if (std.mem.eql(u8, args[i], "--cancel")) {
            cancelling = true;
            continue;
        }
        if (std.mem.eql(u8, args[i], "--once")) {
            once = true;
            continue;
        }
        if (i + 1 == args.len) return error.MissingOptionValue;
        const value = args[i + 1];
        if (std.mem.eql(u8, args[i], "--to")) target = value else if (std.mem.eql(u8, args[i], "--url")) url = value else if (std.mem.eql(u8, args[i], "--action")) action = value else if (std.mem.eql(u8, args[i], "--catalog")) catalog_path = value else if (std.mem.eql(u8, args[i], "--replica-root")) replicas = value else if (std.mem.eql(u8, args[i], "--table")) table_name = value else if (std.mem.eql(u8, args[i], "--job")) job_id = value else if (std.mem.eql(u8, args[i], "--batch-bytes")) budget.batch_bytes = try std.fmt.parseInt(u64, value, 10) else if (std.mem.eql(u8, args[i], "--batch-rows")) budget.batch_rows = try std.fmt.parseInt(u32, value, 10) else if (std.mem.eql(u8, args[i], "--temporary-bytes")) budget.temporary_bytes = try std.fmt.parseInt(u64, value, 10) else if (std.mem.eql(u8, args[i], "--disk-reserve-bytes")) budget.disk_reserve_bytes = try std.fmt.parseInt(u64, value, 10) else return error.UnknownOption;
        i += 1;
    }
    if (!std.mem.eql(u8, target orelse return error.InvalidArguments, "vector-store")) return error.InvalidArguments;
    if (url) |base| {
        if (catalog_path != null or replicas != null or once or cancelling) return error.InvalidArguments;
        return runOnline(init, base, table_name orelse return error.InvalidArguments, .{
            .job_id = job_id orelse return error.InvalidArguments,
            .mode = .online,
            .budget = budget,
        }, action);
    }
    const status_only = std.mem.eql(u8, action, "status");
    if ((!std.mem.eql(u8, action, "run") and !status_only) or (once and cancelling) or (status_only and (once or cancelling))) return error.InvalidArguments;
    const path = catalog_path orelse return error.ExpectedCatalogReplicaRootTableAndJob;
    const root = replicas orelse return error.ExpectedCatalogReplicaRootTableAndJob;
    const name = table_name orelse return error.ExpectedCatalogReplicaRootTableAndJob;
    const request = migration.Request{ .job_id = job_id orelse return error.ExpectedCatalogReplicaRootTableAndJob, .mode = .offline, .budget = budget };
    try request.validate();
    var catalog = try @import("../standalone/offline_catalog.zig").Catalog.open(alloc, init.io, path);
    defer catalog.deinit();
    const json_alloc = catalog.document.arena.allocator();
    const table_value = try catalog.findTable(name);
    const table_json = try std.json.Stringify.valueAlloc(alloc, table_value.*, .{});
    if (status_only) {
        std.debug.print("{s}\n", .{table_json});
        return;
    }
    var table = try record_reader.parseFromSlice(antfly.metadata.TableRecord, alloc, table_json, .{ .ignore_unknown_fields = true });
    defer table.deinit();
    try table.value.storage.requireServerPrimaryAvailable();
    if (table.value.desired_replica_count != 1 or table.value.min_ranges != 1 or
        table.value.read_schema_json.len != 0 or table.value.restore_backup_id.len != 0) return error.VectorStoreRequiresLocalSingleShardTable;
    var replication = try std.json.parseFromSlice(std.json.Value, alloc, table.value.replication_sources_json, .{});
    defer replication.deinit();
    if (replication.value != .array or replication.value.array.items.len != 0) return error.VectorStoreRequiresLocalSingleShardTable;
    const ranges_json = try std.json.Stringify.valueAlloc(alloc, catalog.document.value.object.get("ranges") orelse return error.InvalidCatalog, .{});
    var ranges = try record_reader.parseFromSlice([]const antfly.metadata.RangeRecord, alloc, ranges_json, .{ .ignore_unknown_fields = true });
    defer ranges.deinit();
    const range = blk: {
        var selected: ?antfly.metadata.RangeRecord = null;
        for (ranges.value) |entry| if (entry.table_id == table.value.table_id) {
            if (selected != null or entry.start_key.len != 0 or (entry.end_key != null and entry.end_key.?.len != 0) or entry.restore_backup_id.len != 0)
                return error.VectorStoreRequiresLocalSingleShardTable;
            selected = entry;
        };
        break :blk selected orelse return error.TableNotFound;
    };
    if (table.value.storage_migration) |admitted| {
        if (!admitted.eql(.{ .request = request })) return error.VectorMigrationIdempotencyConflict;
    } else if (!cancelling and table.value.storage.dense_embeddings == .primary_lsm) {
        const admission_json = try std.json.Stringify.valueAlloc(alloc, migration.Admission{ .request = request }, .{});
        const admitted = try std.json.parseFromSliceLeaky(std.json.Value, json_alloc, admission_json, .{ .allocate = .alloc_always });
        try table_value.object.put(json_alloc, "storage_migration", admitted);
        try catalog.publish(table_value.*);
    }
    const db_path = try antfly.metadata.groupDbPathFromReplicaRoot(alloc, root, range.group_id);
    if (cancelling) {
        try antfly.vector_migration_offline.cancel(std.heap.smp_allocator, init.io, db_path, request, .{ .identity_namespace = .{
            .table_id = table.value.table_id,
            .shard_id = antfly.metadata.table_manager.rangeDocIdentityShardId(range),
            .range_id = antfly.metadata.table_manager.rangeDocIdentityRangeId(range),
        } });
        _ = table_value.object.swapRemove("storage_migration");
        try catalog.publish(table_value.*);
        std.debug.print("offline vector migration cancelled\n", .{});
        return;
    }
    const result = antfly.vector_migration_offline.run(std.heap.smp_allocator, init.io, db_path, request, .{
        .open = .{
            .identity_namespace = .{
                .table_id = table.value.table_id,
                .shard_id = antfly.metadata.table_manager.rangeDocIdentityShardId(range),
                .range_id = antfly.metadata.table_manager.rangeDocIdentityRangeId(range),
            },
        },
        .max_steps = if (once) 1 else 0,
        .progress_fn = printProgress,
    }) catch |err| {
        // An exact retry can briefly readmit a terminal cancelled job. Its
        // durable receipt proves no migration remains; do not strand the
        // stopped server behind the marker installed by this invocation.
        if (err == error.VectorMigrationCancelled) {
            _ = table_value.object.swapRemove("storage_migration");
            try catalog.publish(table_value.*);
        }
        return err;
    };
    if (result == .complete) {
        var storage = std.json.ObjectMap{};
        try storage.put(json_alloc, "dense_embeddings", .{ .string = "vector_store" });
        try table_value.object.put(json_alloc, "storage", .{ .object = storage });
        _ = table_value.object.swapRemove("storage_migration");
        try catalog.publish(table_value.*);
    }
    std.debug.print("offline vector migration {s}\n", .{@tagName(result)});
}
fn printProgress(_: ?*anyopaque, raw: []const u8) !void {
    std.debug.print("{s}\n", .{raw});
}

fn readCohortCut(iterator: *std.process.Args.Iterator) !@import("../data/storage/managed_apply_snapshot.zig").CohortCut {
    const group = try readPositiveId(iterator);
    const term = try readPositiveId(iterator);
    const index = try readPositiveId(iterator);
    const donor = try readPositiveId(iterator);
    return .{ .group = group, .term = term, .index = index, .donor = donor, .cohort = try readHexIdentity(32, iterator) };
}

/// Local directory and artifact operations do not require the server runtime.
pub fn runLocalStorage(init: std.process.Init, kind: []const u8, iterator: *std.process.Args.Iterator) !void {
    const restore_verifiers = std.mem.eql(u8, kind, "restore-checkpoint-verifiers");
    const verify_verifiers = std.mem.eql(u8, kind, "verify-checkpoint-verifiers");
    if (restore_verifiers or verify_verifiers or std.mem.eql(u8, kind, "archive-checkpoint-verifiers")) {
        const input = iterator.next() orelse return error.InvalidArguments;
        const archive = if (restore_verifiers or verify_verifiers) iterator.next() orelse return error.InvalidArguments else null;
        const output = if (verify_verifiers) null else iterator.next() orelse return error.InvalidArguments;
        const digest = iterator.next() orelse return error.InvalidArguments;
        if (iterator.next() != null) return error.InvalidArguments;
        const expected = @import("../metadata/store_root_enrollment.zig").decodeHex(32, digest) catch return error.InvalidArguments;
        const verifiers = @import("../metadata/verifier_archive.zig");
        const report = if (output) |dest|
            try verifiers.run(init.gpa, init.io, input, archive, dest, expected)
        else
            try verifiers.verify(init.gpa, init.io, input, archive.?, expected);
        const json = try std.json.Stringify.valueAlloc(init.gpa, report, .{});
        defer init.gpa.free(json);
        return printVerification(init.io, json);
    }
    const verify_checkpoint = std.mem.eql(u8, kind, "verify-directory-checkpoint");
    const verify_index_checkpoint = std.mem.eql(u8, kind, "verify-directory-index-checkpoint");
    const verify_wal = std.mem.eql(u8, kind, "verify-directory-wal-segment");
    const verify_index_wal = std.mem.eql(u8, kind, "verify-directory-index-wal");
    const verify_index_control = std.mem.eql(u8, kind, "verify-directory-index-control");
    const verify_source_artifact = std.mem.eql(u8, kind, "verify-directory-source-artifact");
    const verify_source_control = std.mem.eql(u8, kind, "verify-directory-source-control");
    const verify_manifest = std.mem.eql(u8, kind, "verify-directory-manifest");
    const verify_index = std.mem.eql(u8, kind, "verify-directory-index-artifact");
    if (verify_checkpoint or verify_index_checkpoint or verify_wal or verify_index_wal or verify_index_control or verify_source_control or verify_source_artifact or verify_manifest or verify_index) {
        const path = iterator.next() orelse return error.InvalidArguments;
        const envelope_path = if (verify_index_checkpoint or verify_wal or verify_index_wal or verify_index_control or verify_source_control or verify_source_artifact or verify_manifest or verify_index) iterator.next() orelse return error.InvalidArguments else null;
        const owner = iterator.next() orelse return error.InvalidArguments;
        const keyring = iterator.next() orelse return error.InvalidArguments;
        if (path.len == 0 or owner.len == 0 or keyring.len == 0) return error.InvalidArguments;
        const local = @import("antfly_local_sources");
        const json = if (verify_checkpoint or verify_index_checkpoint) checkpoint: {
            var ring: local.common_secret_keyring.Keyring = .{ .alloc = init.gpa, .io = init.io, .path = keyring };
            const managed: local.storage_lsm_backend.DirectoryKey = .{ .io = init.io, .owner = owner, .provider = ring.provider() };
            if (verify_index_checkpoint) {
                const options = try parseArtifactOptions(iterator);
                const scope = options.lsm_scope orelse return error.InvalidArguments;
                const name = options.index_name orelse return error.InvalidArguments;
                if (envelope_path.?.len == 0) return error.InvalidArguments;
                break :checkpoint try local.storage_db_native_backup.verifyManagedIndexCheckpoint(init.gpa, init.io, path, managed, options.limit, .{
                    .envelope = envelope_path.?,
                    .lsm_scope = scope,
                    .index_name = name,
                });
            }
            const limit = try parseInputLimit(iterator);
            break :checkpoint try local.storage_db_native_backup.verifyManagedPrimaryCheckpoint(init.gpa, init.io, path, managed, limit);
        } else artifact: {
            const envelope = envelope_path orelse return error.InvalidArguments;
            const variant = iterator.next() orelse return error.InvalidArguments;
            if (verify_source_artifact) {
                if (envelope.len == 0 or variant.len != 64) return error.InvalidArguments;
                var pin: [32]u8 = undefined;
                _ = std.fmt.hexToBytes(&pin, variant) catch return error.InvalidArguments;
                if (std.mem.allEqual(u8, &pin, 0) or !std.mem.eql(u8, variant, &std.fmt.bytesToHex(pin, .lower))) return error.InvalidArguments;
                break :artifact try local.common_backup_files.verifyDirectorySourceArtifact(init.gpa, init.io, .{
                    .path = path,
                    .envelope = envelope,
                    .owner = owner,
                    .keyring = keyring,
                    .source_pin = pin,
                }, try parseInputLimit(iterator));
            }
            if (verify_source_control) {
                const name = std.meta.stringToEnum(local.common_backup_files.DirectorySourceControl.Name, variant) orelse return error.InvalidArguments;
                if (envelope.len == 0) return error.InvalidArguments;
                break :artifact try local.common_backup_files.verifyDirectorySourceControl(init.gpa, init.io, .{
                    .path = path,
                    .envelope = envelope,
                    .owner = owner,
                    .keyring = keyring,
                    .control_name = name,
                }, try parseInputLimit(iterator));
            }
            if (verify_index_control) {
                const control_kind = std.meta.stringToEnum(local.common_backup_files.DirectoryIndexWal.Kind, variant) orelse return error.InvalidArguments;
                const options = try parseArtifactOptions(iterator);
                if (options.lsm_scope != null or envelope.len == 0) return error.InvalidArguments;
                break :artifact try local.common_backup_files.verifyDirectoryIndexControl(init.gpa, init.io, .{
                    .path = path,
                    .envelope = envelope,
                    .owner = owner,
                    .keyring = keyring,
                    .kind = control_kind,
                    .index_name = options.index_name,
                }, options.limit);
            }
            const identity = std.fmt.parseInt(u64, iterator.next() orelse return error.InvalidArguments, 10) catch return error.InvalidArguments;
            const manifest_kind = if (verify_manifest)
                std.meta.stringToEnum(local.common_backup_files.DirectoryManifestArtifact.Kind, variant) orelse return error.InvalidArguments
            else
                null;
            const zero_id_manifest = if (manifest_kind) |tag| switch (tag) {
                .sealed, .wal_protection, .unlogged_protection, .wal_current, .wal_checkpoint, .wal_replay => true,
                .journal, .checkpoint, .descriptor, .next => false,
            } else false;
            if (envelope.len == 0 or (!verify_index and (identity == 0) != zero_id_manifest)) return error.InvalidArguments;
            if (verify_index_wal) {
                const wal_kind = std.meta.stringToEnum(local.common_backup_files.DirectoryIndexWal.Kind, variant) orelse return error.InvalidArguments;
                const boundary = iterator.next() orelse return error.InvalidArguments;
                const prefix: ?usize = if (std.mem.eql(u8, boundary, "--checkpoint-prefix"))
                    std.fmt.parseInt(usize, iterator.next() orelse return error.InvalidArguments, 10) catch return error.InvalidArguments
                else
                    null;
                if (prefix == 0) return error.InvalidArguments;
                const committed: ?usize = if (prefix != null or std.mem.eql(u8, boundary, "--frames-only")) null else std.fmt.parseInt(usize, boundary, 10) catch return error.InvalidArguments;
                const options = try parseArtifactOptions(iterator);
                if (options.lsm_scope != null) return error.InvalidArguments;
                break :artifact try local.common_backup_files.verifyDirectoryIndexWal(init.gpa, init.io, .{
                    .path = path,
                    .envelope = envelope,
                    .owner = owner,
                    .keyring = keyring,
                    .kind = wal_kind,
                    .generation = identity,
                    .committed_bytes = committed,
                    .checkpoint_prefix = prefix,
                    .index_name = options.index_name,
                }, options.limit);
            }
            if (verify_index) {
                const artifact_kind = std.meta.stringToEnum(local.common_backup_files.DirectoryIndexArtifact.Kind, variant) orelse return error.InvalidArguments;
                const selector = if (artifact_kind == .directory_run or artifact_kind == .index_repair) null else iterator.next() orelse return error.InvalidArguments;
                const shard = if (artifact_kind.usesShard())
                    std.fmt.parseInt(u32, selector.?, 10) catch return error.InvalidArguments
                else
                    null;
                const options = try parseArtifactOptions(iterator);
                if (options.index_name != null) return error.InvalidArguments;
                break :artifact try local.common_backup_files.verifyDirectoryIndexArtifact(init.gpa, init.io, .{
                    .path = path,
                    .envelope = envelope,
                    .owner = owner,
                    .keyring = keyring,
                    .kind = artifact_kind,
                    .artifact_id = identity,
                    .index_name = if (shard == null) selector else null,
                    .shard = shard,
                    .lsm_scope = options.lsm_scope,
                }, options.limit);
            }
            if (manifest_kind) |artifact_kind| {
                const sequence = std.fmt.parseInt(u64, iterator.next() orelse return error.InvalidArguments, 10) catch return error.InvalidArguments;
                const options = try parseArtifactOptions(iterator);
                break :artifact try local.common_backup_files.verifyDirectoryManifestArtifact(init.gpa, init.io, .{
                    .path = path,
                    .envelope = envelope,
                    .owner = owner,
                    .keyring = keyring,
                    .kind = artifact_kind,
                    .manifest_id = identity,
                    .sequence = sequence,
                    .lsm_scope = options.lsm_scope,
                    .index_name = options.index_name,
                }, options.limit);
            }
            const lane = std.meta.stringToEnum(local.storage_lsm_backend_wal.Lane, variant) orelse return error.InvalidArguments;
            const options = try parseArtifactOptions(iterator);
            break :artifact try local.common_backup_files.verifyDirectoryWalSegment(init.gpa, init.io, .{
                .path = path,
                .envelope = envelope,
                .owner = owner,
                .keyring = keyring,
                .lane = lane,
                .segment = identity,
                .lsm_scope = options.lsm_scope,
                .index_name = options.index_name,
            }, options.limit);
        };
        defer init.gpa.free(json);
        return printVerification(init.io, json);
    }
    if (std.mem.eql(u8, kind, "verify-metadata-seed")) {
        const path = iterator.next() orelse return error.InvalidArguments;
        const generation = iterator.next() orelse return error.InvalidArguments;
        const keyring = iterator.next() orelse return error.InvalidArguments;
        const report = try @import("../storage/hot_standby/metadata_checkpoint.zig").verify(init.gpa, init.io, path, generation, keyring, try parseInputLimit(iterator));
        defer init.gpa.free(report);
        return printVerification(init.io, report);
    }
    if (std.mem.eql(u8, kind, "verify-auth-seed")) {
        const path = iterator.next() orelse return error.InvalidArguments;
        const generation = iterator.next() orelse return error.InvalidArguments;
        const keyring = iterator.next() orelse return error.InvalidArguments;
        const report = try @import("antfly_local_sources").common_backup_files.verifyAuthSeed(@import("../usermgr/portable_seed_contract.zig").validateStream, init.gpa, init.io, path, generation, keyring, try parseInputLimit(iterator));
        defer init.gpa.free(report);
        return printVerification(init.io, report);
    }
    const migrate_auth = std.mem.eql(u8, kind, "encrypt-auth-store");
    if (migrate_auth or std.mem.eql(u8, kind, "verify-auth-store")) {
        const auth = @import("../storage/auth_directory.zig");
        const source = if (migrate_auth) iterator.next() orelse return error.InvalidArguments else null;
        const path = iterator.next() orelse return error.InvalidArguments;
        const keyring = iterator.next() orelse return error.InvalidArguments;
        if (iterator.next() != null or path.len == 0 or keyring.len == 0) return error.InvalidArguments;
        if (source) |plain| try auth.migrate(init.gpa, init.io, plain, path, keyring);
        const report = try auth.verify(init.gpa, init.io, path, keyring);
        defer init.gpa.free(report);
        return printVerification(init.io, report);
    }
    if (std.mem.eql(u8, kind, "verify-directory-key")) {
        const path = iterator.next() orelse return error.InvalidArguments;
        const owner = iterator.next() orelse return error.InvalidArguments;
        const keyring = iterator.next() orelse return error.InvalidArguments;
        if (path.len == 0 or owner.len == 0 or keyring.len == 0) return error.InvalidArguments;
        var derived: [64]u8 = undefined;
        const identity = try readDirectoryOwner(iterator, owner, &derived);
        const report = try @import("antfly_local_sources").common_backup_files.verifyDirectoryKey(init.gpa, init.io, path, identity, keyring);
        defer init.gpa.free(report);
        return printVerification(init.io, report);
    }
    if (std.mem.eql(u8, kind, "rewrap-directory-primary")) {
        const path = iterator.next() orelse return error.InvalidArguments;
        const owner = iterator.next() orelse return error.InvalidArguments;
        const current_path = iterator.next() orelse return error.InvalidArguments;
        const replacement_path = iterator.next() orelse return error.InvalidArguments;
        if (path.len == 0 or owner.len == 0 or current_path.len == 0 or replacement_path.len == 0)
            return error.InvalidArguments;
        var derived: [64]u8 = undefined;
        const identity = try readDirectoryOwner(iterator, owner, &derived);
        const local = @import("antfly_local_sources");
        const Keyring = local.common_secret_keyring.Keyring;
        var current: Keyring = .{ .alloc = init.gpa, .io = init.io, .path = current_path };
        var replacement: Keyring = .{ .alloc = init.gpa, .io = init.io, .path = replacement_path };
        const absolute = try std.Io.Dir.cwd().realPathFileAlloc(init.io, path, init.gpa);
        defer init.gpa.free(absolute);
        const recipient_id = try replacement.activeIdAlloc(init.gpa);
        defer init.gpa.free(recipient_id);
        try local.storage_lsm_backend.Backend.rewrapClosedDirectoryKeyTo(init.gpa, absolute, .{
            .io = init.io,
            .provider = current.provider(),
            .owner = identity,
        }, replacement.provider(), recipient_id);
        std.debug.print("Verified the directory primary wrapping key. Retained backups keep their original wrapping keys.\n", .{});
        return;
    }
    const rotate_workflows = std.mem.eql(u8, kind, "rewrap-standalone-workflows");
    if (rotate_workflows or std.mem.eql(u8, kind, "encrypt-standalone-workflows")) {
        const root = iterator.next() orelse return error.InvalidArguments;
        const keyring = iterator.next() orelse return error.InvalidArguments;
        const next = if (rotate_workflows) iterator.next() orelse return error.InvalidArguments else null;
        var lite = false;
        var dry_run = false;
        while (iterator.next()) |flag| {
            if (!lite and std.mem.eql(u8, flag, "--lite")) {
                lite = true;
            } else if (rotate_workflows and !dry_run and std.mem.eql(u8, flag, "--dry-run")) {
                dry_run = true;
            } else return error.InvalidArguments;
        }
        const report = try @import("../storage/workflow_directory.zig").manageStandalone(init.gpa, init.io, root, keyring, next, lite, dry_run);
        defer init.gpa.free(report);
        return printVerification(init.io, report);
    }
    if (std.mem.eql(u8, kind, "encrypt-workflow-store")) {
        const workflow = @import("../storage/workflow_directory.zig");
        const path = iterator.next() orelse return error.InvalidArguments;
        const session = iterator.next() orelse return error.InvalidArguments;
        const role = std.meta.stringToEnum(workflow.Role, iterator.next() orelse return error.InvalidArguments) orelse return error.InvalidArguments;
        const keyring = iterator.next() orelse return error.InvalidArguments;
        if (iterator.next() != null) return error.InvalidArguments;
        const report = try workflow.encrypt(init.gpa, init.io, path, session, role, keyring);
        defer init.gpa.free(report);
        return printVerification(init.io, report);
    }
    if (std.mem.eql(u8, kind, "encrypt-session-store")) {
        const replica = iterator.next() orelse return error.InvalidArguments;
        const keyring = iterator.next() orelse return error.InvalidArguments;
        if (iterator.next() != null) return error.InvalidArguments;
        const json = try @import("../storage/session_directory.zig").encrypt(init.gpa, init.io, replica, keyring);
        defer init.gpa.free(json);
        return printVerification(init.io, json);
    }
    const spool_copy = std.mem.eql(u8, kind, "encrypt-pgwire-spool") or std.mem.eql(u8, kind, "rekey-pgwire-spool");
    const document_copy = std.mem.eql(u8, kind, "encrypt-workflow-artifacts") or std.mem.eql(u8, kind, "rekey-workflow-artifacts");
    if (document_copy or spool_copy or std.mem.eql(u8, kind, "encrypt-artifacts") or std.mem.eql(u8, kind, "rekey-artifacts")) {
        const copy = @import("../serverless/artifacts/root_copy.zig");
        const source = iterator.next() orelse return error.InvalidArguments;
        const owner = if (document_copy) try readDocumentOwner(iterator) else null;
        const pin = if (spool_copy) try readHexIdentity(32, iterator) else null;
        const origin: copy.Source = if (std.mem.startsWith(u8, kind, "encrypt-")) .plaintext else protected: {
            const namespace = pin orelse try readHexIdentity(32, iterator);
            const current = iterator.next() orelse return error.InvalidArguments;
            if (!std.fs.path.isAbsolute(current)) return error.InvalidArguments;
            break :protected .{ .protected = .{ .namespace = namespace, .keyring = current } };
        };
        const output = iterator.next() orelse return error.InvalidArguments;
        const keyring = iterator.next() orelse return error.InvalidArguments;
        const target: copy.Target = if (owner) |id| .{ .documents = id } else if (pin) |id| .{ .spool = id } else .objects;
        const report = try copy.run(init.gpa, init.io, source, origin, target, output, keyring, try parseInputLimit(iterator));
        defer init.gpa.free(report);
        return printVerification(init.io, report);
    }
    const rewrap_cache = std.mem.eql(u8, kind, "rewrap-lake-cache-key");
    if (rewrap_cache or std.mem.eql(u8, kind, "verify-lake-cache-key")) {
        const root = iterator.next() orelse return error.InvalidArguments;
        const current = iterator.next() orelse return error.InvalidArguments;
        const replacement: ?[]const u8 = if (rewrap_cache) iterator.next() orelse return error.InvalidArguments else null;
        if (!std.fs.path.isAbsolute(root) or !std.fs.path.isAbsolute(current) or iterator.next() != null) return error.InvalidArguments;
        if (replacement) |path| if (!std.fs.path.isAbsolute(path)) return error.InvalidArguments;
        const report = try @import("antfly_local_sources").common_lake_cache_key.audit(init.gpa, init.io, root, current, replacement);
        defer init.gpa.free(report);
        return printVerification(init.io, report);
    }
    const audit = @import("../serverless/artifacts/root_audit.zig");
    if (std.mem.eql(u8, kind, "verify-workflow-artifacts")) {
        const directory = iterator.next() orelse return error.InvalidArguments;
        const owner = try readDocumentOwner(iterator);
        const keyring = iterator.next() orelse return error.InvalidArguments;
        const report = try audit.run(init.gpa, init.io, directory, null, keyring, .{ .documents = owner }, try parseInputLimit(iterator));
        defer init.gpa.free(report);
        return printVerification(init.io, report);
    }
    if (std.mem.eql(u8, kind, "verify-artifacts") or std.mem.eql(u8, kind, "verify-pgwire-spool")) {
        const directory = iterator.next() orelse return error.InvalidArguments;
        const namespace = try readHexIdentity(32, iterator);
        const keyring = iterator.next() orelse return error.InvalidArguments;
        const limit = try parseInputLimit(iterator);
        const report = try audit.run(init.gpa, init.io, directory, namespace, keyring, if (std.mem.eql(u8, kind, "verify-pgwire-spool")) .spool else .objects, limit);
        defer init.gpa.free(report);
        return printVerification(init.io, report);
    }
    const ArtifactFiles = @import("../serverless/artifacts/fs_store.zig").FsStore;
    const document_rewrap = std.mem.eql(u8, kind, "rewrap-workflow-artifacts");
    if (document_rewrap or std.mem.eql(u8, kind, "rewrap-pgwire-spool") or std.mem.eql(u8, kind, "rewrap-artifacts")) {
        const directory = iterator.next() orelse return error.InvalidArguments;
        const owner = if (document_rewrap) try readDocumentOwner(iterator) else null;
        const namespace = try readHexIdentity(32, iterator);
        const current = iterator.next() orelse return error.InvalidArguments;
        const replacement = iterator.next() orelse return error.InvalidArguments;
        if (!std.fs.path.isAbsolute(directory) or !std.fs.path.isAbsolute(current) or !std.fs.path.isAbsolute(replacement) or iterator.next() != null)
            return error.InvalidArguments;
        if (owner) |id| return audit.rewrapDocuments(init.gpa, init.io, directory, id, namespace, current, replacement);
        if (std.mem.eql(u8, kind, "rewrap-artifacts")) return ArtifactFiles.rewrapArtifacts(init.gpa, directory, namespace, current, replacement);
        return ArtifactFiles.rewrapReplicationSpool(init.gpa, directory, namespace, current, replacement);
    }
    if (std.mem.eql(u8, kind, "provision-pgwire-spool") or std.mem.eql(u8, kind, "provision-artifacts")) {
        const directory = iterator.next() orelse return error.InvalidArguments;
        if (!std.fs.path.isAbsolute(directory)) return error.InvalidArguments;
        const keyring: ?[]const u8 = if (iterator.next()) |flag| key: {
            if (!std.mem.eql(u8, flag, "--keyring")) return error.InvalidArguments;
            const path = iterator.next() orelse return error.InvalidArguments;
            if (!std.fs.path.isAbsolute(path) or iterator.next() != null) return error.InvalidArguments;
            break :key path;
        } else null;
        const namespace = if (std.mem.eql(u8, kind, "provision-artifacts")) try ArtifactFiles.provisionArtifacts(init.gpa, directory, keyring orelse return error.InvalidArguments) else try ArtifactFiles.provisionReplicationSpool(init.gpa, directory, keyring);
        var buffer: [128]u8 = undefined;
        var stdout = std.Io.File.stdout().writer(init.io, &buffer);
        try stdout.interface.print("{s}\n", .{std.fmt.bytesToHex(&namespace, .lower)});
        try stdout.interface.flush();
        return;
    }
    return error.InvalidArguments;
}

fn runCatalogCheckpoint(init: std.process.Init, iterator: *std.process.Args.Iterator, path: []const u8, incarnation: [32]u8, operation: catalog_checkpoint.Operation) !void {
    var voters: [5]u64 = undefined;
    var input: catalog_checkpoint.Input = .{
        .path = path,
        .incarnation = incarnation,
        .node = 0,
        .voters = &.{},
        .operation = operation,
    };
    var limited = false;
    while (iterator.next()) |flag| {
        if (std.mem.eql(u8, flag, "--catalog-node") and input.node == 0) {
            input.node = try readPositiveId(iterator);
        } else if (std.mem.eql(u8, flag, "--catalog-voters") and input.voters.len == 0) {
            var parts = std.mem.splitScalar(u8, iterator.next() orelse return error.InvalidArguments, ',');
            var count: usize = 0;
            while (parts.next()) |part| {
                if (count == voters.len or part.len == 0) return error.InvalidArguments;
                for (part) |digit| if (!std.ascii.isDigit(digit)) return error.InvalidArguments;
                voters[count] = std.fmt.parseUnsigned(u64, part, 10) catch return error.InvalidArguments;
                count += 1;
            }
            input.voters = voters[0..count];
        } else if (std.mem.eql(u8, flag, "--voter-generation") and input.voter_generation == null) {
            const value = iterator.next() orelse return error.InvalidArguments;
            if (value.len != 32) return error.InvalidArguments;
            input.voter_generation = value[0..32].*;
        } else if (std.mem.eql(u8, flag, "--catalog-keyring") and input.operation == .verify and input.operation.verify == null) {
            input.operation.verify = iterator.next() orelse return error.InvalidArguments;
        } else if (std.mem.eql(u8, flag, "--max-input-bytes") and !limited) {
            input.max_bytes = try readPositiveId(iterator);
            limited = true;
        } else return error.InvalidArguments;
    }
    if (input.node == 0 or input.voters.len == 0) return error.InvalidArguments;
    const report = try catalog_checkpoint.run(init.gpa, init.io, input);
    defer init.gpa.free(report);
    return printVerification(init.io, report);
}

fn readHexIdentity(comptime len: usize, iterator: *std.process.Args.Iterator) ![len]u8 {
    const encoded = iterator.next() orelse return error.InvalidArguments;
    if (encoded.len != len * 2) return error.InvalidArguments;
    var result: [len]u8 = undefined;
    _ = std.fmt.hexToBytes(&result, encoded) catch return error.InvalidArguments;
    return result;
}

fn readPositiveId(iterator: *std.process.Args.Iterator) !u64 {
    const id = std.fmt.parseUnsigned(u64, iterator.next() orelse return error.InvalidArguments, 10) catch return error.InvalidArguments;
    if (id == 0) return error.InvalidArguments;
    return id;
}

fn readDocumentOwner(iterator: *std.process.Args.Iterator) ![64]u8 {
    const session = iterator.next() orelse return error.InvalidArguments;
    try @import("antfly_local_sources").common_secret_contract.validateName(session);
    return @import("../storage/workflow_directory.zig").Role.document.owner(session);
}

fn readDirectoryOwner(iterator: *std.process.Args.Iterator, owner: []const u8, derived: *[64]u8) ![]const u8 {
    const flag = iterator.next() orelse return owner;
    if (std.mem.eql(u8, flag, "--workflow")) {
        const workflow = @import("../storage/workflow_directory.zig");
        const role = std.meta.stringToEnum(workflow.Role, iterator.next() orelse return error.InvalidArguments) orelse return error.InvalidArguments;
        if (iterator.next() != null) return error.InvalidArguments;
        try @import("antfly_local_sources").common_secret_contract.validateName(owner);
        derived.* = role.owner(owner);
        return derived;
    }
    if (!std.mem.eql(u8, flag, "--table-id")) return error.InvalidArguments;
    const id = try readPositiveId(iterator);
    if (iterator.next() != null) return error.InvalidArguments;
    const local = @import("antfly_local_sources");
    local.common_secret_contract.validateName(owner) catch return error.InvalidArguments;
    derived.* = local.common_directory_key_mount.tableOwner(owner, id);
    return derived;
}

fn exportEncryptedDirectory(init: std.process.Init, iterator: *std.process.Args.Iterator) !void {
    const local = @import("antfly_local_sources");
    const db = local.capi_db;
    const source = iterator.next() orelse return error.InvalidArguments;
    const archive = iterator.next() orelse return error.InvalidArguments;
    const archive_keyring = iterator.next() orelse return error.InvalidArguments;
    if (source.len == 0 or archive_keyring.len == 0 or !std.mem.endsWith(u8, archive, ".afe"))
        return error.InvalidArguments;
    const options: local.capi_types.OpenOptions = .{ .open_mode = local.capi_types.open_mode_readonly };
    var handle: ?*anyopaque = null;
    const opened = if (iterator.next()) |flag| protected: {
        if (!std.mem.eql(u8, flag, "--source-keyring")) return error.InvalidArguments;
        const owner = iterator.next() orelse return error.InvalidArguments;
        const keyring = iterator.next() orelse return error.InvalidArguments;
        if (iterator.next() != null) return error.InvalidArguments;
        break :protected db.antfly_db_open_with_keyring(source, owner, keyring, &options, &handle);
    } else db.antfly_db_open_with_options(source, &options, &handle);
    if (opened != .ok) {
        std.debug.print("Could not open source directory ({s})\n", .{std.mem.span(db.antfly_last_error_detail())});
        return error.DirectoryExportOpenFailed;
    }
    defer db.antfly_db_close(handle);
    const report = try std.json.Stringify.valueAlloc(init.gpa, db.RestoreReport{ .format = "afe", .path = archive }, .{});
    defer init.gpa.free(report);
    if (db.antfly_db_backup_encrypted_file(handle, archive, archive_keyring, .{}) != .ok) {
        std.debug.print("Could not export source directory ({s})\n", .{std.mem.span(db.antfly_last_error_detail())});
        return error.DirectoryExportFailed;
    }
    return printVerification(init.io, report);
}

fn printVerification(io: std.Io, json: []const u8) !void {
    var buffer: [2048]u8 = undefined;
    var stdout = std.Io.File.stdout().writer(io, &buffer);
    try stdout.interface.print("{s}\n", .{json});
    try stdout.interface.flush();
}

fn parseInputLimit(iterator: *std.process.Args.Iterator) !u64 {
    const flag = iterator.next() orelse return @import("antfly_local_sources").common_backup_files.default_input_limit;
    if (!std.mem.eql(u8, flag, "--max-input-bytes")) return error.InvalidArguments;
    const limit = std.fmt.parseInt(u64, iterator.next() orelse return error.InvalidArguments, 10) catch return error.InvalidArguments;
    if (iterator.next() != null or limit == 0) return error.InvalidArguments;
    return limit;
}

const RaftAuditOptions = struct {
    limit: u64 = @import("antfly_local_sources").common_backup_files.default_input_limit,
    audit_wal_ciphers: bool = false,
    audit_manifest_ciphers: bool = false,
    audit_run_ciphers: bool = false,
};

fn parseRaftAuditOptions(iterator: *std.process.Args.Iterator) !RaftAuditOptions {
    var options: RaftAuditOptions = .{};
    var seen_limit = false;
    while (iterator.next()) |flag| {
        if (std.mem.eql(u8, flag, "--audit-wal-ciphers") and !options.audit_wal_ciphers) {
            options.audit_wal_ciphers = true;
        } else if (std.mem.eql(u8, flag, "--audit-manifest-ciphers") and !options.audit_manifest_ciphers) {
            options.audit_manifest_ciphers = true;
        } else if (std.mem.eql(u8, flag, "--audit-run-ciphers") and !options.audit_run_ciphers) {
            options.audit_run_ciphers = true;
        } else if (std.mem.eql(u8, flag, "--max-input-bytes") and !seen_limit) {
            options.limit = std.fmt.parseInt(u64, iterator.next() orelse return error.InvalidArguments, 10) catch return error.InvalidArguments;
            if (options.limit == 0) return error.InvalidArguments;
            seen_limit = true;
        } else return error.InvalidArguments;
    }
    return options;
}

const ArtifactOptions = struct {
    const files = @import("antfly_local_sources").common_backup_files;
    limit: u64 = files.default_input_limit,
    lsm_scope: ?files.IndexLsmScope = null,
    index_name: ?[]const u8 = null,
};

fn parseArtifactOptions(iterator: *std.process.Args.Iterator) !ArtifactOptions {
    var options: ArtifactOptions = .{};
    var seen_limit = false;
    while (iterator.next()) |flag| {
        const value = iterator.next() orelse return error.InvalidArguments;
        if (std.mem.eql(u8, flag, "--max-input-bytes") and !seen_limit) {
            options.limit = std.fmt.parseInt(u64, value, 10) catch return error.InvalidArguments;
            if (options.limit == 0) return error.InvalidArguments;
            seen_limit = true;
        } else if (std.mem.eql(u8, flag, "--lsm-scope") and options.lsm_scope == null) {
            options.lsm_scope = std.meta.stringToEnum(ArtifactOptions.files.IndexLsmScope, value) orelse return error.InvalidArguments;
        } else if (std.mem.eql(u8, flag, "--index-name") and options.index_name == null) {
            if (value.len == 0) return error.InvalidArguments;
            options.index_name = value;
        } else return error.InvalidArguments;
    }
    return options;
}

fn printUsage() void {
    std.debug.print("Usage: antfly storage managed-checkpoint <action> [options] (see managed-checkpoint --help)\n", .{});
    std.debug.print("Usage: antfly storage verify-raft-snapshot <snapshot> <owner> <keyring> <index> <term> [--transfer-keyring PATH --transfer-scope HEX] [--max-input-bytes N]\n", .{});
    std.debug.print("Usage: antfly storage verify-raft-snapshot --inner-only <snapshot> <group> <index> <term> --transfer-keyring PATH --transfer-scope HEX [--max-input-bytes N]\n", .{});
    std.debug.print("Usage: antfly storage rewrap-raft-snapshot <snapshot> <owner> <current-keyring> <new-keyring> <index> <term> [--transfer-keyring PATH --transfer-scope HEX] [--max-input-bytes N]\n", .{});
    std.debug.print("Usage: antfly storage verify-native-return-bundle <bundle-dir> <transfer-keyring> <group> <index> <source-epoch> <transfer-scope-hex> <image-sha256-hex>\n", .{});
    std.debug.print("Usage: antfly storage verify-native-return-lineage <wal-directory> <wal-keyring> <envelope-sha256> <catalog-incarnation-hex> <node> <group> <epoch> <activation-file> <activation-sha256> <cutover-file> <cutover-sha256> <approved-digest> [--archive-manifest <manifest-sha256>]\n", .{});
    std.debug.print("Usage: antfly storage verify-quepaxa-compaction <voter-directory> <catalog-incarnation-hex> <application> <group> <epoch> [catalog options] [--max-input-bytes <bytes>]\n", .{});
    std.debug.print("Usage: antfly storage rewrap-quepaxa-catalog <stopped-voter-directory> <catalog-incarnation-hex> <generation-id-hex> <current-keyring> <replacement-keyring> <catalog options> [--max-input-bytes <bytes>]\n", .{});
    std.debug.print("  Catalog checkpoints require --catalog-node <id> --catalog-voters <sorted-csv> [--voter-generation <32-hex>] and ANTFLY_QUEPAXA_PEER_KEY.\n", .{});
    std.debug.print("  Catalog verification takes [--catalog-keyring PATH] or ANTFLY_QUEPAXA_METADATA_KEYRING, falling back to ANTFLY_QUEPAXA_WAL_KEYRING.\n", .{});
    std.debug.print("Usage: antfly storage verify-quepaxa-history <archive-directory> <wal-keyring> <manifest-sha256> < ready-cut.json\n", .{});
    std.debug.print("Usage: antfly storage verify-raft-cohort-selection <record> <keyring> <group> <enrollment-hex> <cohort-hex> <file-id-hex> [--max-input-bytes N]\n", .{});
    std.debug.print("Usage: antfly storage verify-raft-rotation-capture <capture-dir> <transfer-keyring> <group> <term> <index> <donor> <cohort-hex> <scope-hex> <sequence> [--max-input-bytes N]\n", .{});
    std.debug.print("Usage: antfly storage verify-raft-managed-primary <file> <directory-keyring> <field-keyring> <document|relational> <primary-binding-hex> <file-id-hex> [--max-input-bytes N]\n", .{});
    std.debug.print("Usage: antfly storage verify-raft-ordinary-state <node> <directory-keyring> <transfer-keyring|-> [--audit-wal-ciphers] [--audit-manifest-ciphers] [--audit-run-ciphers] [--max-input-bytes N] < descriptor.json\n", .{});
    std.debug.print("Usage: antfly storage verify-raft-physical-generation <generation> <directory-keyring> <field-keyring> <transfer-keyring> [--audit-wal-ciphers] [--audit-manifest-ciphers] [--audit-run-ciphers] [--max-input-bytes N] < descriptor.json\n", .{});
    std.debug.print("Usage: antfly storage verify-raft-cohort-snapshot <snapshot> <owner> <keyring> <transfer-keyring> <group> <term> <index> <donor> <cohort-hex> <scope-hex> [--max-input-bytes N]\n", .{});
    std.debug.print("Usage: antfly storage archive-checkpoint-verifiers <metadata-checkpoint> <archive-out> <trusted-checkpoint-sha256>\n", .{});
    std.debug.print("Usage: antfly storage verify-checkpoint-verifiers <checkpoint> <archive> <trusted-checkpoint-sha256>\n", .{});
    std.debug.print("Usage: antfly storage restore-checkpoint-verifiers <incomplete-checkpoint> <archive> <checkpoint-out> <trusted-checkpoint-sha256>\n", .{});
    std.debug.print("Usage: antfly storage verify-restore-spool-key <source.spool.key> <primary-owner> <scope-hex> <keyring>\n", .{});
    std.debug.print("Usage: antfly storage encrypt-auth-store <stopped-plaintext-directory> <new-directory> <keyring>\n", .{});
    std.debug.print("Usage: antfly storage verify-auth-seed <file> <generation> <keyring> [--max-input-bytes BYTES]\n", .{});
    std.debug.print("Usage: antfly storage verify-metadata-seed <file> <generation> <keyring> [--max-input-bytes BYTES]\n", .{});
    std.debug.print("Usage: antfly storage verify-auth-store <stopped-encrypted-directory> <keyring>\n", .{});
    std.debug.print("Usage: antfly storage verify-directory-key <retained-directory.key> <owner-id> <keyring> [--table-id N | --workflow ROLE]\n", .{});
    std.debug.print("Usage: antfly storage verify-directory-checkpoint <sealed-primary-directory> <owner-id> <keyring> [--max-input-bytes N]\n", .{});
    std.debug.print("Usage: antfly storage verify-directory-index-checkpoint <sealed-index-directory> <parent-directory.key> <owner-id> <keyring> --lsm-scope S --index-name N [--max-input-bytes N]\n", .{});
    std.debug.print("For an inherited change journal use --lsm-scope change_journal and the fixed name change_journal with the primary envelope.\n", .{});
    std.debug.print("Usage: antfly storage verify-directory-index-wal <extent-file> <parent-directory.key> <owner-id> <keyring> <exact_vector|source_vector|hbc_posting> <generation> <committed-bytes|--frames-only|--checkpoint-prefix N> [--index-name N] [--max-input-bytes N]\n", .{});
    std.debug.print("Usage: antfly storage verify-directory-index-control <control-file> <parent-directory.key> <owner-id> <keyring> <exact_vector|source_vector|hbc_posting> [--index-name N] [--max-input-bytes N]\n", .{});
    std.debug.print("Usage: antfly storage verify-directory-source-artifact <source.afb2> <parent-directory.key> <owner-id> <keyring> <source-pin-lowercase-hex> [--max-input-bytes N]\n", .{});
    std.debug.print("Usage: antfly storage verify-directory-source-control <control-file> <parent-directory.key> <owner-id> <keyring> <SOURCE_CHECKPOINT|SOURCE_DIRECTORY|GC_DEADLINE> [--max-input-bytes N]\n", .{});
    std.debug.print("Usage: antfly storage verify-directory-wal-segment <segment-file> <directory.key> <owner-id> <keyring> <main|changefeed> <segment> [--lsm-scope S --index-name N] [--max-input-bytes BYTES]\n", .{});
    std.debug.print("Usage: antfly storage verify-directory-manifest <manifest-file> <directory.key> <owner-id> <keyring> <journal|checkpoint|descriptor|next|sealed|wal_protection|unlogged_protection|wal_current|wal_checkpoint|wal_replay> <id> <sequence-or-next-id> [--lsm-scope S --index-name N] [--max-input-bytes BYTES]\n", .{});
    std.debug.print("Usage: antfly storage verify-directory-index-artifact <artifact-file> <directory.key> <owner-id> <keyring> <kind> <id> [index-name-or-shard] [--lsm-scope S] [--max-input-bytes BYTES]\n", .{});
    std.debug.print("Usage: antfly storage export-encrypted-directory <directory> <backup.afe> <archive-keyring> [--source-keyring <owner-id> <keyring>]\n", .{});
    std.debug.print("Usage: antfly storage restore-encrypted-directory <backup.afe> <new-directory> <archive-keyring> <owner-id> <directory-keyring> [--source-sha256 HEX] [--protected-authority <config.json> < signing-secret]\n", .{});
    std.debug.print("Usage: antfly storage rewrap-directory-primary <stopped-primary-directory> <owner-id> <current-keyring> <new-keyring> [--table-id N | --workflow ROLE]\n", .{});
    std.debug.print("Usage: antfly storage rewrap-standalone-workflows <stopped-replica-root> <current-keyring> <new-keyring> [--lite] [--dry-run]\n", .{});
    std.debug.print("Usage: antfly storage encrypt-standalone-workflows <stopped-replica-root> <keyring> [--lite]\n", .{});
    std.debug.print("Usage: antfly storage encrypt-workflow-store <stopped-directory> <session-owner> <join|artifact_reprocess|document|research|retrieval|repair|restore|incoming_graph> <keyring>\n", .{});
    std.debug.print("Usage: antfly storage encrypt-workflow-artifacts <plaintext-root> <session-owner> <new-root> <new-keyring> [--max-input-bytes N]\n", .{});
    std.debug.print("Usage: antfly storage verify-workflow-artifacts <directory> <session-owner> <keyring> [--max-input-bytes N]\n", .{});
    std.debug.print("Usage: antfly storage rekey-workflow-artifacts <directory> <session-owner> <namespace> <current-keyring> <new-root> <new-keyring> [--max-input-bytes N]\n", .{});
    std.debug.print("Usage: antfly storage rewrap-workflow-artifacts <directory> <session-owner> <namespace> <current-keyring> <new-keyring>\n", .{});
    std.debug.print("Usage: antfly storage encrypt-session-store <stopped-data-replica-root> <primary-keyring>\n", .{});
    std.debug.print("Usage: antfly storage migrate-quepaxa-metadata <voter-directory> <catalog|agent> <node-id> <group-id> <incarnation> <comma-separated-voters> <wal-keyring> <metadata-keyring>\n", .{});
    std.debug.print("Usage: antfly storage recover-vector-block <damaged.afvb> <vector-blocks-dir> <source-vectors-dir> <new-output-file>\n", .{});
    std.debug.print("Usage: antfly storage verify-lake-cache-key <absolute-cache-root> <absolute-current-keyring>\n", .{});
    std.debug.print("Usage: antfly storage rewrap-lake-cache-key <absolute-cache-root> <absolute-current-keyring> <absolute-replacement-keyring>\n", .{});
    std.debug.print("Usage: antfly storage <verify-artifacts|verify-pgwire-spool> <directory> <namespace> <keyring> [--max-input-bytes N]\n", .{});
    std.debug.print("Usage: antfly storage encrypt-artifacts <plaintext-root> <new-root> <new-keyring> [--max-input-bytes N]\n", .{});
    std.debug.print("Usage: antfly storage rekey-artifacts <protected-root> <namespace> <current-keyring> <new-root> <new-keyring> [--max-input-bytes N]\n", .{});
    std.debug.print("Usage: antfly storage provision-artifacts <absolute-directory> --keyring <absolute-keyring>\n", .{});
    std.debug.print("Usage: antfly storage rewrap-artifacts <absolute-directory> <namespace> <absolute-current-keyring> <absolute-new-keyring>\n", .{});
    std.debug.print("Usage: antfly storage provision-pgwire-spool <absolute-directory> [--keyring <absolute-keyring>]\n", .{});
    std.debug.print("Usage: antfly storage encrypt-pgwire-spool <plaintext-root> <namespace> <new-root> <new-keyring> [--max-input-bytes N]\n", .{});
    std.debug.print("Usage: antfly storage rekey-pgwire-spool <protected-root> <namespace> <current-keyring> <new-root> <new-keyring> [--max-input-bytes N]\n", .{});
    std.debug.print("Usage: antfly storage rewrap-pgwire-spool <absolute-directory> <namespace> <absolute-current-keyring> <absolute-new-keyring>\n", .{});
    std.debug.print(
        \\usage: antfly storage migrate --table NAME --to vector-store --job ID [options]
        \\
        \\Online: --url http://HOST:PORT [--action run|start|step|publish|cancel|status]
        \\Offline: --catalog PATH --replica-root PATH [--once | --cancel | --action status]
        \\Budgets: --batch-bytes N --batch-rows N --temporary-bytes N --disk-reserve-bytes N
        \\
        \\Online defaults to run: advance bounded steps and publish verified coverage.
        \\ANTFLY_API_KEY supplies a Bearer token. Stop the driver to pause; capture continues.
        \\Offline requires a stopped standalone server. --once advances one bounded step.
        \\Resume with the same job ID and budgets; cancellation is prepublication only.
        \\
    , .{});
}

fn runOnline(init: std.process.Init, base: []const u8, table: []const u8, request: migration.Request, action: []const u8) !void {
    try request.validate();
    const drive = std.mem.eql(u8, action, "run");
    var next: migration.Action = if (drive) .start else std.meta.stringToEnum(migration.Action, action) orelse return error.InvalidArguments;
    const alloc = init.gpa;
    var encoded: std.Io.Writer.Allocating = .init(alloc);
    defer encoded.deinit();
    for (table) |byte| {
        if (std.ascii.isAlphanumeric(byte) or std.mem.indexOfScalar(u8, "-._~", byte) != null) {
            try encoded.writer.writeByte(byte);
        } else {
            try encoded.writer.print("%{X:0>2}", .{byte});
        }
    }
    const trimmed = std.mem.trimEnd(u8, base, "/");
    const api_root = if (std.mem.endsWith(u8, trimmed, "/db/v1")) "" else "/db/v1";
    const url = try std.fmt.allocPrint(alloc, "{s}{s}/tables/{s}/storage/migrations", .{ trimmed, api_root, encoded.written() });
    defer alloc.free(url);
    const job_url = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ url, request.job_id });
    defer alloc.free(job_url);
    const token = init.environ_map.get("ANTFLY_API_KEY");
    const authorization = if (token) |key| try std.fmt.allocPrint(alloc, "Bearer {s}", .{key}) else null;
    defer if (authorization) |value| alloc.free(value);
    const headers: [1][2][]const u8 = .{.{ "Authorization", authorization orelse "" }};
    var http = @import("httpx").Client.initWithConfig(alloc, init.io, .{
        .tls_key_exchange = try @import("antfly_local_sources").cmd_cli_io.apiTlsKeyExchange(),
        .tls_ca_file = try @import("antfly_local_sources").cmd_cli_io.apiTlsCaFile(),
    });
    defer http.deinit();
    while (true) {
        // Free each response before the next bounded step: a long migration
        // must not retain its entire progress history in the process arena.
        const body = if (next == .start)
            try std.json.Stringify.valueAlloc(alloc, migration.CreateRequest{ .job_id = request.job_id, .target = .vector_store, .budget = request.budget }, .{})
        else
            try std.json.Stringify.valueAlloc(alloc, .{ .action = next }, .{});
        defer alloc.free(body);
        var response = try http.request(if (next == .status) .GET else .POST, if (next == .start) url else job_url, .{
            .json = if (next == .status) null else body,
            .headers = if (authorization != null) &headers else null,
            .timeout_ms = 300_000,
        });
        defer response.deinit();
        const raw = response.body orelse return error.InvalidVectorMigrationState;
        if (response.status.code >= 300) {
            std.debug.print("migration HTTP {d}: {s}\nRetry with the same job ID and budgets after resolving the error.\n", .{ response.status.code, raw });
            return error.MigrationRequestFailed;
        }
        if (!drive) {
            std.debug.print("{s}\n", .{raw});
            return;
        }
        var job = try record_reader.parseFromSlice(migration.Job, alloc, raw, .{});
        defer job.deinit();
        try job.value.validate();
        std.debug.print("{s}\n", .{raw});
        if (!drive or job.value.phase == .complete or job.value.phase == .cancelled) return;
        next = if (job.value.phase == .ready) .publish else .step;
        if (job.value.phase == .serving) try init.io.sleep(.fromMilliseconds(250), .awake);
    }
}
