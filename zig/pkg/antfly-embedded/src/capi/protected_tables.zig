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

//! Trusted embedded operator mount. Logical enrollment persists only public
//! policy metadata. Both key providers and the signing secret belong to this
//! process and are released with its root database handle.
const h = @import("handles.zig");
const std = h.std;
const stable_sort = @import("../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
const A = std.mem.Allocator;
const values = @import("../storage/lite/protected_documents.zig");
const catalog = @import("../storage/lite/embedded_catalog.zig");

pub const Options = struct {
    database: []const u8,
    issuer: []const u8,
    file_keyring: []const u8,
    file_cipher: ?values.definition.FileCipherOption = null,
    field_keyring: ?[]const u8 = null,
    /// Dedicated offline handles verify a rewrap from disk while holding
    /// the root lock. Normal serving keeps its cached writer.
    offline_key_inventory: bool = false,
    sql_limits: values.SqlLimits = .{},
    document_limits: values.DocumentLimits = .{},
    auth_revision: u64,
    catalog_epoch: u64,
};
pub const Mount = struct {
    arena: std.heap.ArenaAllocator,
    io: std.Io.Threaded,
    options: Options,
    secret: []u8,
    disk: values.Keyring,
    field: ?values.Keyring,
    revision: std.atomic.Value(u64),
    epoch: std.atomic.Value(u64),

    pub fn init(a: A, json: []const u8, secret: []const u8) !*Mount {
        if (json.len > 64 * 1024 or secret.len < 32 or secret.len > 4096) return error.InvalidArgument;
        const self = try a.create(Mount);
        errdefer a.destroy(self);
        self.arena = .init(a);
        errdefer self.arena.deinit();
        const owned = self.arena.allocator();
        const opts = try record_reader.parseFromSliceLeaky(Options, owned, json, .{ .allocate = .alloc_always });
        if (opts.auth_revision == 0 or opts.catalog_epoch == 0 or opts.issuer.len == 0 or opts.issuer.len > 256 or
            opts.file_keyring.len == 0 or (opts.field_keyring != null and opts.field_keyring.?.len == 0)) return error.InvalidArgument;
        try @import("../common/secret_contract.zig").validateName(opts.database);
        try opts.sql_limits.validate();
        try opts.document_limits.validate();
        self.options = opts;
        self.secret = try owned.dupe(u8, secret);
        self.io = .init(a, .{});
        self.disk = .{ .alloc = a, .io = self.io.io(), .path = opts.file_keyring };
        self.field = if (opts.field_keyring) |path| .{ .alloc = a, .io = self.io.io(), .path = path } else null;
        self.revision = .init(opts.auth_revision);
        self.epoch = .init(opts.catalog_epoch);
        return self;
    }

    pub fn deinit(self: *Mount) void {
        const a = self.disk.alloc;
        std.crypto.secureZero(u8, self.secret);
        self.io.deinit();
        self.arena.deinit();
        a.destroy(self);
    }

    pub fn verifyCatalogEnrollment(self: *Mount, desc: catalog.Protection) !void {
        if (!std.mem.eql(u8, desc.issuer, self.options.issuer) or !std.mem.eql(u8, desc.policy.database, self.options.database)) return error.Forbidden;
        if (desc.policy.proof_binding) |binding| {
            var name: [64]u8 = undefined;
            const physical = try std.fmt.bufPrint(&name, catalog.namespace_format, .{desc.policy.table_id});
            if (!std.mem.eql(u8, binding.namespace, "public") or !std.mem.eql(u8, binding.physical_name, physical)) return error.Forbidden;
        }
        if (desc.field_rekey) |job| {
            const expected = try job.authenticate(self.disk.alloc, desc.policy.id, self.secret);
            if (!std.crypto.timing_safe.eql([32]u8, expected, job.tag)) return error.Forbidden;
        }
        if (desc.file_rewrap) |job| {
            const expected = try job.authenticate(self.disk.alloc, desc.policy.id, self.secret);
            if (!std.crypto.timing_safe.eql([32]u8, expected, job.tag)) return error.Forbidden;
        }
        if (desc.retired_generations) |history| {
            const expected = try history.authenticate(self.disk.alloc, desc.policy, desc.activeFileVersion(), self.secret);
            if (!std.crypto.timing_safe.eql([32]u8, expected, history.tag)) return error.Forbidden;
        }
        if ((desc.enrolled_file_id == null) != (desc.enrollment_tag == null)) return error.InvalidEmbeddedTableCatalog;
        if (desc.enrollment_tag) |tag| {
            const receipt: values.EnrollmentReceipt = .{ .tag = tag, .file_id = desc.enrolled_file_id orelse return error.InvalidEmbeddedTableCatalog };
            try receipt.verify(self.disk.alloc, desc.policy, desc.issuer, desc.relational_schema, self.secret);
        }
    }

    pub fn config(self: *Mount, desc: catalog.Protection) !values.Config {
        try self.verifyCatalogEnrollment(desc);
        return .{
            .policy = desc.policy,
            .issuer = desc.issuer,
            .signing_secret = self.secret,
            .auth_revision = &self.revision,
            .sql_catalog_epoch = &self.epoch,
            .sql_limits = self.options.sql_limits,
            .document_limits = self.options.document_limits,
            .file_keys = self.disk.provider(),
            .file_cipher = desc.file_cipher,
            .enrolled_file_id = desc.enrolled_file_id,
            .enrollment = if (desc.enrollment_tag) |tag| .{ .confirmed = tag } else .issue,
            .file_wrapping_key_id = if (desc.file_rotation) |v| v.wrapping_key_id else null,
            .field_keys = if (self.field) |*k| k.provider() else null,
        };
    }
};

pub const Owner = union(enum) {
    document: *values.Table,
    relational: *values.ColumnTable,

    pub fn close(self: Owner) void {
        switch (self) {
            inline else => |t| t.close(),
        }
    }
};

pub fn pathAlloc(a: A, base: []const u8, record: catalog.Record) ![]u8 {
    const version = if (record.protection.?.file_rotation) |v| v.version else null;
    return generationPath(a, base, record.id, version);
}

const GenerationVersion = [16]u8;
const CopyWork = @import("../storage/lite/protected_copy.zig").Work;
const unsuffixed_generation: GenerationVersion = @splat(0);
const GenerationPresence = enum { missing, file, unexpected_type };
const GenerationRole = enum { active, retired, pending, cancelled, untracked };
const GenerationEntry = struct {
    version: ?[]const u8,
    role: GenerationRole,
    presence: GenerationPresence,
};

fn generationPath(a: A, base: []const u8, id: u64, version: ?GenerationVersion) ![]u8 {
    if (version) |suffix| return std.fmt.allocPrint(a, "{s}/embedded/tables/{d}-{x}.aflite", .{ base, id, &suffix });
    return std.fmt.allocPrint(a, "{s}/embedded/tables/{d}.aflite", .{ base, id });
}

pub fn decodeGenerationVersion(hex: []const u8) !?GenerationVersion {
    if (hex.len == 0) return null;
    if (hex.len != 32) return error.InvalidArgument;
    for (hex) |c| {
        if (!std.ascii.isDigit(c) and (c < 'a' or c > 'f')) return error.InvalidArgument;
    }
    var version: GenerationVersion = undefined;
    _ = try std.fmt.hexToBytes(&version, hex);
    if (std.mem.eql(u8, &version, &unsuffixed_generation)) return error.InvalidArgument;
    return version;
}

fn generationVersion(stem: []const u8, name: []const u8) ?GenerationVersion {
    const suffix = ".aflite";
    if (!std.mem.startsWith(u8, name, stem) or !std.mem.endsWith(u8, name, suffix)) return null;
    if (name.len == stem.len + suffix.len) return unsuffixed_generation;
    if (name.len != stem.len + 1 + 32 + suffix.len or name[stem.len] != '-') return null;
    const hex = name[stem.len + 1 ..][0..32];
    return decodeGenerationVersion(hex) catch null;
}

/// Verify the exact retired path and the dependency record signed at cutover.
pub fn verifyRetiredGeneration(handle: *h.Handle, id: u64, protection: catalog.Protection, version: ?GenerationVersion, secret: []const u8, report: ?*values.DependencyReport, work: CopyWork) !void {
    const authority = handle.protected_authority orelse return error.Forbidden;
    const cfg = try authority.config(protection);
    const retired = try findRetiredGeneration(protection, version);
    const path = try generationPath(handle.alloc, handle.embedded_path orelse return error.InvalidArgument, id, version);
    defer handle.alloc.free(path);
    _ = try verifiedRetiredPath(handle.alloc, authority.io.io(), path, cfg, protection.relational_schema, retired, secret, report, work);
}

fn findRetiredGeneration(protection: catalog.Protection, version: ?GenerationVersion) !catalog.RetiredGeneration {
    const history = protection.retired_generations orelse return error.FileNotFound;
    for (history.files) |file| {
        if (std.meta.eql(file.version, version)) return file;
    }
    return error.FileNotFound;
}

pub fn reclaimRetiredGeneration(handle: *h.Handle, id: u64, protection: catalog.Protection, version: ?GenerationVersion, digest: ?[32]u8, secret: []const u8, work: CopyWork) !bool {
    const retired = try findRetiredGeneration(protection, version);
    if (retired.cancelled_rewrap) {
        if (digest != null) return error.InvalidArgument;
    } else {
        const recorded = retired.keys.file_envelope_sha256 orelse return error.InvalidProtectedFieldPolicy;
        const submitted = digest orelse return error.InvalidArgument;
        if (!std.crypto.timing_safe.eql([32]u8, recorded, submitted)) return error.SourceFileChanged;
    }
    return reclaimAuthorizedGeneration(handle, id, protection, retired, secret, work);
}

pub fn reclaimCancelledRekey(handle: *h.Handle, id: u64, protection: catalog.Protection, generation: catalog.RetiredGeneration, secret: []const u8, work: CopyWork) !bool {
    const retired = try findRetiredGeneration(protection, generation.version);
    if (retired.cancelled_rekey == null or !std.meta.eql(retired.cancelled_rekey, generation.cancelled_rekey))
        return error.InvalidProtectedFieldPolicy;
    return reclaimAuthorizedGeneration(handle, id, protection, retired, secret, work);
}

fn reclaimAuthorizedGeneration(handle: *h.Handle, id: u64, protection: catalog.Protection, file: catalog.RetiredGeneration, secret: []const u8, work: CopyWork) !bool {
    try work.check();
    const authority = handle.protected_authority orelse return error.Forbidden;
    const cfg = try authority.config(protection);
    const a = handle.alloc;
    const io = authority.io.io();
    const path = try generationPath(a, handle.embedded_path orelse return error.InvalidArgument, id, file.version);
    defer a.free(path);
    // An interrupted unlink can leave the file absent before its parent is
    // synced. Establish durability on retry while retaining the signed record.
    if (std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false })) |_| {} else |err| {
        if (err != error.FileNotFound) return err;
        try @import("antfly_runtime_fs").fs_paths.syncDirPortable(io, std.fs.path.dirname(path).?);
        return false;
    }
    const verified = try verifiedRetiredPath(a, io, path, cfg, protection.relational_schema, file, secret, null, work);
    // Do not interrupt unlink and parent sync once the removal is admitted.
    try work.check();
    try native.reclaimRetiredDataFile(a, io, path, verified);
    return true;
}

const native = @import("../storage/lite/native.zig");

/// Called only while the exclusive root handle and the fleet's maintenance
/// fence are held. An idle Lite writer may checkpoint or reclaim pages even
/// after sync. Finish its work before authenticating the file for publication.
pub fn offlineKeyDependencies(a: A, handle: *h.Handle, name: []const u8, secret: []const u8) ![]u8 {
    const authority = handle.protected_authority orelse return error.Forbidden;
    try values.requireOperator(authority.secret, secret);
    if (!authority.options.offline_key_inventory or handle.open_mode == .status_only) return error.Forbidden;
    if (handle.owned_lite_backend != null) return error.UnsupportedSqlExecution;
    const id = handle.embedded_table_records.get(name) orelse return error.UndefinedTable;
    const record = handle.protected_records.get(id) orelse return error.InvalidProtectedFieldPolicy;
    const cfg = try authority.config(record.value);
    const io = authority.io.io();
    const path = try pathAlloc(handle.alloc, handle.embedded_path orelse return error.InvalidArgument, .{ .id = id, .name = name, .protection = record.value });
    defer handle.alloc.free(path);
    const previous: ?std.Io.File.Stat = if (handle.protected_owners.get(id)) |owner| prior: {
        const stat = switch (owner) {
            inline else => |table| try table.inventoryFileStat(secret),
        };
        // Retain the cached writer on a failed sync. A subsequent mutation
        // lazily reopens it after a successful close.
        _ = handle.protected_owners.remove(id);
        owner.close();
        break :prior stat;
    } else null;
    const initial = try std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false });
    if (initial.kind != .file or (previous != null and previous.?.inode != initial.inode)) return error.SourceFileChanged;
    const bytes = read: {
        const owner = try openRecordedFile(handle.alloc, io, path, cfg, record.value.relational_schema);
        defer owner.close();
        switch (owner) {
            inline else => |table| {
                if (!native.sameRetiredFile(initial, try table.inventoryFileStat(secret))) return error.SourceFileChanged;
                const result = try table.keyDependenciesJson(a, secret);
                errdefer a.free(result);
                if (!native.sameRetiredFile(initial, try table.inventoryFileStat(secret))) return error.SourceFileChanged;
                break :read result;
            },
        }
    };
    errdefer a.free(bytes);
    const final = try std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false });
    if (!native.sameRetiredFile(initial, final)) return error.SourceFileChanged;
    return bytes;
}

fn verifiedRetiredPath(a: A, io: std.Io, path: []const u8, base: values.Config, schema: ?[]const u8, file: catalog.RetiredGeneration, secret: []const u8, report: ?*values.DependencyReport, work: CopyWork) !std.Io.File.Stat {
    try work.check();
    const initial = try std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false });
    if (initial.kind != .file) return error.SourceFileChanged;
    const keys = file.keys;
    var cfg = base;
    cfg.enrolled_file_id = keys.file_id;
    cfg.file_cipher = keys.file_cipher;
    cfg.file_wrapping_key_id = keys.file_wrapping_key_id;
    const receipt = try values.EnrollmentReceipt.expectedForEmbedded(a, cfg.policy, cfg.issuer, schema, secret, keys.file_id);
    cfg.enrollment = .{ .confirmed = receipt.tag };
    try work.check();
    const owner = try openRecordedFile(a, io, path, cfg, schema);
    defer owner.close();
    try work.check();
    const opened = switch (owner) {
        inline else => |table| verified: {
            const stat = try table.verifyGenerationKeyDependencies(secret, keys, report);
            if (file.cancelled_rewrap) try table.fieldRekeyFence(secret, file.version orelse return error.InvalidProtectedFieldPolicy, .verify);
            // Inventory reads prove the dependencies only. Verification and
            // removal also require a recoverable committed image.
            if (report == null) try table.verifyFileIntegrity(secret, work);
            break :verified stat;
        },
    };
    const observed = try std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false });
    if (!native.sameRetiredFile(initial, opened) or !native.sameRetiredFile(opened, observed)) return error.SourceFileChanged;
    try work.check();
    return observed;
}

pub fn openRecordedFile(a: A, io: std.Io, path: []const u8, cfg: values.Config, schema: ?[]const u8) !Owner {
    if (schema) |definition| return .{ .relational = try values.ColumnTable.open(a, io, path, cfg, definition, true) };
    return .{ .document = try values.Table.open(a, io, path, cfg, true) };
}
const ObservedGenerations = std.AutoHashMapUnmanaged(GenerationVersion, GenerationPresence);

fn generationEntry(a: A, seen: *ObservedGenerations, version: GenerationVersion, role: GenerationRole) !GenerationEntry {
    return .{
        .version = if (std.mem.eql(u8, &version, &unsuffixed_generation)) null else try std.fmt.allocPrint(a, "{x}", .{&version}),
        .role = role,
        .presence = if (seen.fetchRemove(version)) |observed| observed.value else .missing,
    };
}

/// Reconcile the writer's catalog with directory entry types. No historical
/// wrapping key, file open or filesystem mutation is needed for this report.
pub fn inventoryGenerations(handle: *h.Handle, id: u64, protection: catalog.Protection) ![]u8 {
    return inventory(handle, id, protection, null);
}

pub fn inventoryPendingMigration(handle: *h.Handle, verified: VerifiedMigration) ![]u8 {
    return inventory(handle, verified.confirmed.policy.table_id, verified.confirmed, verified.installed);
}

fn inventory(handle: *h.Handle, id: u64, protection: catalog.Protection, migration_installed: ?bool) ![]u8 {
    const authority = handle.protected_authority orelse return error.Forbidden;
    try authority.verifyCatalogEnrollment(protection);
    var arena = std.heap.ArenaAllocator.init(handle.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const io = authority.io.io();
    const base = handle.embedded_path orelse return error.InvalidArgument;
    const path = try std.fs.path.join(a, &.{ base, "embedded", "tables" });
    var stem_buffer: [20]u8 = undefined;
    const stem = try std.fmt.bufPrint(&stem_buffer, "{d}", .{id});
    var seen: ObservedGenerations = .empty;
    if (std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true, .follow_symlinks = false })) |dir| {
        defer dir.close(io);
        var entries = dir.iterate();
        while (try entries.next(io)) |entry| {
            const version = generationVersion(stem, entry.name) orelse continue;
            try seen.put(a, version, if (entry.kind == .file) .file else .unexpected_type);
        }
    } else |err| switch (err) {
        error.FileNotFound => {},
        else => return err,
    }
    var files: std.ArrayList(GenerationEntry) = .empty;
    const active = if (protection.file_rotation) |rotation| rotation.version else unsuffixed_generation;
    if (migration_installed) |installed| {
        if (installed) {
            try files.append(a, try generationEntry(a, &seen, active, .pending));
        } else {
            try files.append(a, .{ .version = null, .role = .pending, .presence = .file });
        }
    } else try files.append(a, try generationEntry(a, &seen, active, .active));
    if (protection.retired_generations) |history| {
        for (history.files) |retired|
            try files.append(a, try generationEntry(a, &seen, retired.version orelse unsuffixed_generation, if (retired.cancelled_rekey != null or retired.cancelled_rewrap) .cancelled else .retired));
    }
    if (protection.field_rekey) |job| {
        if (job.rows_copied == null) try files.append(a, try generationEntry(a, &seen, job.successor.file_id, .pending));
    }
    if (protection.file_rewrap) |job| {
        if (!job.published) try files.append(a, try generationEntry(a, &seen, job.successor.version, .pending));
    }
    const tracked = files.items.len;
    var extra = seen.iterator();
    while (extra.next()) |entry| try files.append(a, .{
        .version = if (std.mem.eql(u8, entry.key_ptr, &unsuffixed_generation)) null else try std.fmt.allocPrint(a, "{x}", .{entry.key_ptr}),
        .role = .untracked,
        .presence = entry.value_ptr.*,
    });
    stable_sort.sort(GenerationEntry, files.items[tracked..], {}, struct {
        fn less(_: void, lhs: GenerationEntry, rhs: GenerationEntry) bool {
            return std.mem.lessThan(u8, lhs.version orelse "", rhs.version orelse "");
        }
    }.less);
    return std.json.Stringify.valueAlloc(std.heap.c_allocator, .{ .table_id = id, .file_generations = files.items }, .{});
}

pub const VerifiedMigration = struct {
    confirmed: catalog.Protection,
    receipt: values.EnrollmentReceipt,
    stage_dir: []const u8,
    path: []const u8,
    installed: bool,
};

/// Only use paths derived from the authenticated identity. The catalog
/// contains no caller-supplied source or destination path.
pub fn authenticateMigration(handle: *h.Handle, a: A, entry: catalog.Reservation) !catalog.Protection {
    const authority = handle.protected_authority orelse return error.Forbidden;
    const expected = try entry.migrationTag(a, authority.secret);
    if (!std.crypto.timing_safe.eql([32]u8, expected, entry.reservation.tag)) return error.Forbidden;
    var confirmed = entry.protection;
    const receipt = try values.EnrollmentReceipt.expectedForEmbedded(a, confirmed.policy, confirmed.issuer, confirmed.relational_schema, authority.secret, entry.reservation.file_id);
    try entry.reservation.confirm(receipt);
    confirmed.enrolled_file_id = receipt.file_id;
    confirmed.enrollment_tag = receipt.tag;
    return confirmed;
}

const MigrationLocations = struct { final: []const u8, stage_dir: []const u8, installed: bool };

pub fn migrationLocations(handle: *h.Handle, a: A, confirmed: catalog.Protection, stage: [16]u8) !MigrationLocations {
    const io = handle.protected_authority.?.io.io();
    const final = try pathAlloc(a, handle.embedded_path orelse return error.InvalidArgument, .{ .id = confirmed.policy.table_id, .name = confirmed.policy.table, .protection = confirmed });
    const dir = try std.fmt.allocPrint(a, "{s}/.antfly-protected-{x}", .{ std.fs.path.dirname(final).?, &stage });
    const installed = if (std.Io.Dir.cwd().statFile(io, final, .{ .follow_symlinks = false })) |stat| blk: {
        if (stat.kind != .file or stat.nlink != 1) return error.SourceFileChanged;
        break :blk true;
    } else |err| switch (err) {
        error.FileNotFound => false,
        else => return err,
    };
    return .{ .final = final, .stage_dir = dir, .installed = installed };
}

/// Only the three sidecars of this private table can be discarded. Keep
/// unknown files in place so directory removal blocks catalog publication.
pub fn migrationLocks(a: A, io: std.Io, dir: std.Io.Dir, stage_dir: []const u8, candidate: []const u8, comptime action: enum { check, remove }) !void {
    const Region = @import("../storage/lite/shared_lock_region.zig").Region;
    for ([_][]const u8{ "table.aflite.lock", "table.aflite.aflite-lock", ".aflite-lease-publication.lock" }) |name| {
        const before = dir.statFile(io, name, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => continue,
            else => return err,
        };
        if (before.kind != .file or before.nlink != 1) return error.SourceFileChanged;
        var locked: ?std.Io.File = null;
        defer if (locked) |file| file.close(io);
        if (std.mem.eql(u8, name, "table.aflite.aflite-lock")) {
            const path = try std.fs.path.join(a, &.{ stage_dir, name });
            defer a.free(path);
            try Region.checkPrivateSidecar(io, path, candidate);
        } else {
            const file = try dir.openFile(io, name, .{ .follow_symlinks = false, .allow_directory = false, .lock = .exclusive, .lock_nonblocking = true });
            locked = file;
            if (!native.sameRetiredFile(before, try file.stat(io))) return error.SourceFileChanged;
            if (std.mem.eql(u8, name, "table.aflite.lock")) {
                if (!try native.NativeFile.isStoreWriterLock(file, io)) return error.SourceFileChanged;
            } else if (before.size != 0) return error.SourceFileChanged;
        }
        if (!native.sameRetiredFile(before, try dir.statFile(io, name, .{ .follow_symlinks = false }))) return error.SourceFileChanged;
        if (action == .remove) try dir.deleteFile(io, name);
    }
}

/// Even a query-only open warms the Lite shared region and can rebuild it.
/// Validate the stage before opening it for inventory, verification or resume.
pub fn stagedMigrationPath(a: A, io: std.Io, stage_dir: []const u8) ![]const u8 {
    const dir = try std.Io.Dir.cwd().openDir(io, stage_dir, .{ .follow_symlinks = false });
    defer dir.close(io);
    const stat = try dir.statFile(io, "table.aflite", .{ .follow_symlinks = false });
    if (stat.kind != .file or stat.nlink != 1) return error.SourceFileChanged;
    const path = try std.fs.path.join(a, &.{ stage_dir, "table.aflite" });
    errdefer a.free(path);
    try migrationLocks(a, io, dir, stage_dir, path, .check);
    return path;
}

pub fn verifyMigration(handle: *h.Handle, a: A, entry: catalog.Reservation, work: @import("../storage/lite/protected_copy.zig").Work) !VerifiedMigration {
    try work.check();
    const authority = handle.protected_authority orelse return error.Forbidden;
    const confirmed = try authenticateMigration(handle, a, entry);
    const job = entry.migration.?;
    const receipt: values.EnrollmentReceipt = .{ .file_id = confirmed.enrolled_file_id.?, .tag = confirmed.enrollment_tag.? };
    const cfg = try authority.config(confirmed);
    const io = authority.io.io();
    const locations = try migrationLocations(handle, a, confirmed, job.stage);
    const final = locations.final;
    const dir = locations.stage_dir;
    const installed = locations.installed;
    const path = if (installed) final else try stagedMigrationPath(a, io, dir);
    if (job.file_sha256) |expected| {
        const digest = try values.Table.migrationDigest(io, path, work);
        if (!std.mem.eql(u8, &expected, &digest)) return error.SourceFileChanged;
    } else if (installed) return error.SourceFileChanged;
    const owner = try openRecordedFile(handle.alloc, io, path, cfg, confirmed.relational_schema);
    defer owner.close();
    switch (owner) {
        inline else => |t| _ = try t.confirmEnrollment(authority.secret),
    }
    try work.check();
    return .{ .confirmed = confirmed, .receipt = receipt, .stage_dir = dir, .path = path, .installed = installed };
}

pub fn reserve(handle: *h.Handle, protection: catalog.Protection) !catalog.Reservation {
    const authority = handle.protected_authority orelse return error.Forbidden;
    const cfg = try authority.config(protection);
    const io = authority.io.io();
    try values.validateEnrollment(handle.alloc, io, cfg, protection.relational_schema);
    return .{ .protection = protection, .reservation = try values.EnrollmentReservation.create(handle.alloc, io, cfg.policy, cfg.issuer, protection.relational_schema, cfg.signing_secret) };
}

const Provision = struct {
    reservation: values.EnrollmentReservation,
    // Borrowed by the provisioned owner until it closes.
    wrappers: ?struct { file: *values.Keyring, field: *values.Keyring } = null,
};

pub fn ensureTableDirectory(io: std.Io, base: []const u8, path: []const u8) !void {
    const dir = std.fs.path.dirname(path).?;
    const embedded = std.fs.path.dirname(dir).?;
    const fs = @import("antfly_runtime_fs").fs_paths;
    try std.Io.Dir.cwd().createDirPath(io, dir);
    try fs.syncDirPortable(io, embedded);
    try fs.syncDirPortable(io, base);
}

pub fn mountNamed(handle: *h.Handle, record: catalog.Record, mode: union(enum) { provision: Provision, open }) !Owner {
    if (handle.owned_lite_backend != null) return error.UnsupportedSqlExecution;
    const authority = handle.protected_authority orelse return error.Forbidden;
    const protection = record.protection orelse return error.InvalidEmbeddedTableCatalog;
    var cfg = try authority.config(protection);
    const io = authority.io.io();
    const path = try pathAlloc(handle.alloc, handle.embedded_path orelse return error.InvalidArgument, record);
    defer handle.alloc.free(path);
    if (mode == .provision) {
        cfg.enrollment = .{ .reserved = mode.provision.reservation };
        if (mode.provision.wrappers) |wrappers| {
            cfg.file_keys = wrappers.file.provider();
            cfg.field_keys = wrappers.field.provider();
        }
        if (protection.field_rekey) |job| cfg.provision_field_wrapping_key_id = job.field_key_id;
        try ensureTableDirectory(io, handle.embedded_path.?, path);
        if (protection.relational_schema) |schema| return .{ .relational = try values.ColumnTable.provision(handle.alloc, io, path, cfg, schema) };
        return .{ .document = try values.Table.provision(handle.alloc, io, path, cfg) };
    }
    const readonly = !h.liteOpenModeCanWrite(handle.open_mode);
    if (protection.relational_schema) |schema| return .{ .relational = try values.ColumnTable.open(handle.alloc, io, path, cfg, schema, readonly) };
    return .{ .document = try values.Table.open(handle.alloc, io, path, cfg, readonly) };
}

/// Explicit storage-mode discriminants make older schema validators reject
/// this request before they can create an ordinary unprotected table.
pub fn declaration(a: A, handle: *h.Handle, name: []const u8, id: u64, bytes: []const u8) !?catalog.Protection {
    var input = (try values.definition.Input.parse(a, bytes)) orelse return null;
    if (handle.owned_lite_backend != null) return error.UnsupportedSqlExecution;
    const authority = handle.protected_authority orelse return error.Forbidden;
    const decl = try input.declaration(a);
    if (decl.grants.initial_wrapping_keys != null) return error.InvalidProtectedFieldPolicy;
    const file_cipher = decl.grants.file_cipher orelse authority.options.file_cipher;
    var policy_id: [16]u8 = undefined;
    try authority.io.io().randomSecure(&policy_id);
    const generation = authority.epoch.load(.acquire);
    const policy: values.Policy = .{ .id = policy_id, .proof_binding = .{ .namespace = "public", .physical_name = try catalog.namespaceAlloc(a, id) }, .table = name, .table_id = id, .database = authority.options.database, .field = decl.grants.field, .fields = decl.grants.fields, .generation = 1, .catalog_epoch = generation, .read_role = decl.grants.read_role, .write_role = decl.grants.write_role, .decrypt_role = decl.grants.decrypt_role, .decrypt_roles = decl.grants.decrypt_roles, .index_read_roles = decl.grants.index_read_roles };
    return .{
        .issuer = authority.options.issuer,
        .policy = policy,
        .relational_schema = decl.relational_schema,
        .file_cipher = if (file_cipher) |cipher| cipher.suite() else null,
    };
}
