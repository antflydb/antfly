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

//! Republish the exact immutable primary image under a fresh directory key.
//! The source is the sealed primary-lsm subtree, already checked against the
//! transport's inventory. The caller owns the surrounding snapshot lineage.
const std = @import("std");
const keys = @import("../../common/directory_key.zig");
const KeyDependency = @import("../../common/secret_record.zig").KeyDependency;
const wal = @import("../lsm_backend/wal_cipher.zig");
const checkpoint = @import("../lsm_backend/wal_checkpoint.zig");
const cipher = @import("../lsm_backend/run_cipher.zig");
const repository = @import("../lsm_backend/repository.zig");
const manifest = @import("../lsm/manifest.zig");
const generation = @import("generation_lifecycle.zig");
const Cancellation = @import("antfly_cancellation").CancellationToken;
const Allocator = std.mem.Allocator;
const Dir = std.Io.Dir;
const Sha256 = std.crypto.hash.sha2.Sha256;
const FileStat = std.Io.File.Stat;
const statsEqual = @import("../../api/backups.zig").localArtifactStatsEqual;
const AuditTree = @import("native_audit_tree.zig").Tree;

/// Re-encrypt a pinned primary in one pass, using a fresh data key for this
/// export. The shared wrapping authority receives only that fresh key.
pub const PortablePrimary = struct {
    alloc: Allocator,
    manifest: []u8,
    recipient: keys.Wrapped,
    source_registration: KeyDependency.Registration,
    source: wal.Protection,
    target: wal.Protection,

    pub fn init(a: Allocator, source_key: keys.Managed, source_envelope: []const u8, source_manifest: []const u8, target_key: keys.Managed) !PortablePrimary {
        if (std.mem.eql(u8, source_key.owner, target_key.owner)) return error.LsmSplitRequiresDistinctStore;
        var current = try keys.open(a, source_key, source_envelope);
        defer current.deinit();
        var source = wal.Protection.initForManaged(source_key.io, &current);
        errdefer source.deinit();
        var parsed = try decodeManifest(a, &source, source_manifest);
        defer {
            std.crypto.secureZero(u8, parsed.raw);
            parsed.deinit(a);
        }
        if (parsed.obsolete_paths.len != 0 or parsed.next_run_id == 0) return error.InvalidNativeCheckpoint;

        const managed = @import("../lsm_backend/managed_directory.zig");
        var material = try managed.createMaterial(target_key, current.required_wal_cipher);
        defer material.deinit();
        var target = wal.Protection.initForManaged(target_key.io, &material);
        errdefer target.deinit();
        target.setWriteSuite(try managed.writeSuite(target_key, material.required_wal_cipher));
        const sealed = try checkpoint.seal(a, &target, parsed.raw);
        errdefer a.free(sealed);
        const wrapped = try material.wrapTracked(a, target_key.io, target_key);
        errdefer a.free(wrapped.encoded);
        return .{
            .alloc = a,
            .manifest = sealed,
            .recipient = wrapped,
            .source_registration = try current.takeRegistration(),
            .source = source,
            .target = target,
        };
    }

    pub fn deinit(self: *PortablePrimary) void {
        self.source.deinit();
        self.source_registration.deinit();
        self.target.deinit();
        self.alloc.free(self.manifest);
        self.alloc.free(self.recipient.encoded);
        self.* = undefined;
    }

    pub const RunBuffer = struct {
        writer: cipher.Writer = undefined,
        input: [cipher.batch_blocks * cipher.block_len]u8 = undefined,
    };

    pub fn writeRun(self: *const PortablePrimary, buffer: *RunBuffer, io: std.Io, input: std.Io.File, bytes: u64, id: u64, output: *std.Io.Writer, cancellation: Cancellation) !void {
        var file_reader = input.reader(io, &buffer.input);
        const input_source = @import("../../segment_source.zig").Source.borrowedFileReader(&file_reader, bytes);
        var reader = try cipher.Reader.open(input_source, &self.source.runs.?, id);
        defer reader.deinit();
        // Both managed run suites have the same physical framing. Validate
        // this before emitting a run into the length-delimited snapshot.
        if (try cipher.physicalSize(reader.length) != bytes) return error.InvalidNativeCheckpoint;
        try buffer.writer.reencrypt(&reader, output, &self.target.runs.?, id, cancellation);
    }
};

fn readControl(a: Allocator, io: std.Io, dir: Dir, name: []const u8, limit: usize) ![]u8 {
    const file = try dir.openFile(io, name, .{ .follow_symlinks = false, .allow_directory = false });
    defer file.close(io);
    const stat = try file.stat(io);
    if (stat.kind != .file or stat.size == 0 or stat.size > limit) return error.InvalidNativeCheckpoint;
    const bytes = try a.alloc(u8, @intCast(stat.size));
    errdefer a.free(bytes);
    if (try file.readPositionalAll(io, bytes, 0) != bytes.len) return error.InvalidNativeCheckpoint;
    return bytes;
}

fn loadManifest(a: Allocator, io: std.Io, source: Dir, protection: *const wal.Protection) !manifest.BorrowedManifest {
    const encoded = try readControl(a, io, source, "manifest.bin", checkpoint.max_manifest_bytes);
    defer a.free(encoded);
    return decodeManifest(a, protection, encoded);
}

fn decodeManifest(a: Allocator, protection: *const wal.Protection, encoded: []const u8) !manifest.BorrowedManifest {
    if (protection.managed and !checkpoint.isManagedVersion(checkpoint.version(encoded))) return error.InvalidNativeCheckpoint;
    const raw = try checkpoint.open(a, protection, encoded);
    errdefer {
        std.crypto.secureZero(u8, raw);
        a.free(raw);
    }
    // Native pins export a complete manifest, without journal edits or GC.
    if (!std.mem.startsWith(u8, raw, manifest.magic)) return error.InvalidNativeCheckpoint;
    return manifest.decodeBorrowedOwnedAlloc(a, raw);
}

fn checkSourceLayout(io: std.Io, source: Dir) !void {
    var it = source.iterate();
    while (try it.next(io)) |entry| {
        if (entry.kind == .directory and std.mem.eql(u8, entry.name, "runs")) continue;
        if (entry.kind == .file) {
            // A reader of a sealed cut may already have created its lock files.
            for ([_][]const u8{ keys.basename, "manifest.bin", "wal.lock", "writer.lock" }) |name| {
                if (std.mem.eql(u8, entry.name, name)) break;
            } else return error.InvalidNativeCheckpoint;
        } else return error.InvalidNativeCheckpoint;
    }
}

const RunDirectory = struct { dir: Dir, stat: FileStat };

fn openRunDirectory(io: std.Io, source: Dir, expected: usize, cancellation: Cancellation) !?RunDirectory {
    const inputs = source.openDir(io, "runs", .{ .iterate = true, .follow_symlinks = false }) catch |err| {
        if (err == error.FileNotFound and expected == 0) return null;
        return err;
    };
    errdefer inputs.close(io);
    const initial = try inputs.stat(io);
    var it = inputs.iterate();
    var count: usize = 0;
    while (try it.next(io)) |entry| {
        try cancellation.check();
        if (entry.kind != .file or count == expected) return error.InvalidNativeCheckpoint;
        count += 1;
    }
    if (count != expected) return error.InvalidNativeCheckpoint;
    return .{ .dir = inputs, .stat = initial };
}

fn copyRuns(a: Allocator, io: std.Io, source: Dir, target: Dir, parsed: *const manifest.BorrowedManifest, old: ?*const cipher.Protection, fresh: *const cipher.Protection, cancellation: Cancellation) !void {
    try target.createDir(io, "runs", .default_dir);
    const opened = (try openRunDirectory(io, source, parsed.runs.len, cancellation)) orelse return;
    const inputs = opened.dir;
    defer inputs.close(io);
    if (parsed.runs.len == 0) return;
    const outputs = try target.openDir(io, "runs", .{});
    defer outputs.close(io);
    const writer = try a.create(cipher.Writer);
    defer a.destroy(writer);
    // The cipher opens the footer once, then reads contiguous pages. Keep
    // ciphertext input batched and memory bounded even on filesystems without mmap.
    const read_buffer = try a.alloc(u8, cipher.batch_blocks * cipher.block_len);
    defer a.free(read_buffer);
    defer if (old == null) std.crypto.secureZero(u8, read_buffer);
    for (parsed.runs) |run| {
        try cancellation.check();
        if (run.id == 0 or run.id >= parsed.next_run_id) return error.InvalidNativeCheckpoint;
        // Only authenticated numerical IDs select files under this directory.
        var name_buf: [32]u8 = undefined;
        const name = try std.fmt.bufPrint(&name_buf, "{d}.tbl", .{run.id});
        const input = try inputs.openFile(io, name, .{ .follow_symlinks = false, .allow_directory = false });
        defer input.close(io);
        const stat = try input.stat(io);
        if (stat.kind != .file or stat.size == 0) return error.InvalidNativeCheckpoint;
        try repository.validateManifestRunPhysicalSize(run.size_bytes, stat.size);
        var file_reader = input.reader(io, read_buffer);
        const input_source = @import("../../segment_source.zig").Source.borrowedFileReader(&file_reader, stat.size);
        const file = try outputs.createFile(io, name, .{ .exclusive = true });
        defer file.close(io);
        var dest = file.writer(io, &.{});
        if (old) |key| {
            var reader = try cipher.Reader.open(input_source, key, run.id);
            defer reader.deinit();
            try writer.reencrypt(&reader, &dest.interface, fresh, run.id, cancellation);
        } else try writer.encryptPlaintext(input_source, &dest.interface, fresh, run.id, cancellation);
        try dest.end();
    }
}

fn loadPlainManifest(a: Allocator, io: std.Io, source: Dir) !manifest.BorrowedManifest {
    if (source.statFile(io, keys.basename, .{ .follow_symlinks = false })) |_| {
        return error.InvalidNativeCheckpoint;
    } else |err| if (err != error.FileNotFound) return err;
    return decodeOwnedPlainManifest(a, try readControl(a, io, source, "manifest.bin", checkpoint.max_manifest_bytes));
}

fn decodeOwnedPlainManifest(a: Allocator, raw: []u8) !manifest.BorrowedManifest {
    errdefer {
        std.crypto.secureZero(u8, raw);
        a.free(raw);
    }
    if (raw.len > checkpoint.max_manifest_bytes or !std.mem.startsWith(u8, raw, manifest.magic)) return error.InvalidNativeCheckpoint;
    return manifest.decodeBorrowedOwnedAlloc(a, raw);
}

/// Resolve and independently reopen one fresh envelope before emitting any
/// ciphertext. The existing generation, when present, remains recoverable
/// under its own key and store ID.
fn createDestination(a: Allocator, destination: keys.Managed, current: ?*const keys.Material, protection: *wal.Protection) !keys.Wrapped {
    const managed = @import("../lsm_backend/managed_directory.zig");
    var next = try managed.createMaterial(destination, if (current) |material| material.required_wal_cipher else null);
    defer next.deinit();
    const suite = try managed.writeSuite(destination, next.required_wal_cipher);
    if (current) |material| {
        if (std.crypto.timing_safe.eql([32]u8, next.key, material.key) or std.mem.eql(u8, &next.store_id, &material.store_id)) return error.InvalidNativeCheckpointDestination;
    }
    const wrapped = try next.wrapTracked(a, destination.io, destination);
    errdefer a.free(wrapped.encoded);
    var dependency: KeyDependency = undefined;
    var verified = try keys.unlock(destination, wrapped.encoded, &dependency);
    defer verified.deinit();
    if (!dependency.eql(wrapped.dependency)) return error.AuthenticationFailed;
    if (!std.crypto.timing_safe.eql([32]u8, next.key, verified.key) or !std.mem.eql(u8, &next.store_id, &verified.store_id) or
        next.index_format != verified.index_format or next.required_wal_cipher != verified.required_wal_cipher) return error.AuthenticationFailed;
    protection.* = wal.Protection.initForManaged(destination.io, &verified);
    protection.setWriteSuite(suite);
    return wrapped;
}

const RecipientRuns = struct {
    managed: bool,
    path: [32]u8 = undefined,

    pub fn map(self: *RecipientRuns, run: manifest.BorrowedRunMeta) !manifest.RunMeta {
        var out = manifest.borrowedRunMeta(run);
        // Managed input already accounts for the page tags and encrypted footer.
        if (!self.managed) out.size_bytes = try cipher.physicalSize(run.size_bytes);
        try repository.validateManifestRunSize(out.size_bytes);
        out.path = try std.fmt.bufPrint(&self.path, "runs/{d}.tbl", .{run.id});
        return out;
    }

    fn encode(self: *RecipientRuns, a: Allocator, parsed: manifest.BorrowedManifest) ![]u8 {
        return manifest.encodeMappedCheckpointAlloc(a, parsed.next_run_id, parsed.runs, self, checkpoint.max_manifest_bytes - checkpoint.overhead);
    }

    // Only an authenticated current manifest with every path already in
    // recipient form can be resealed directly. Never carry donor paths over.
    fn canReseal(self: *RecipientRuns, parsed: manifest.BorrowedManifest) !bool {
        if (!self.managed or std.mem.readInt(u32, parsed.raw[manifest.magic.len..][0..4], .little) != manifest.version) return false;
        for (parsed.runs) |run| {
            if (!std.mem.eql(u8, run.path, (try self.map(run)).path)) return false;
        }
        return true;
    }
};

fn encodeEnrolledManifest(a: Allocator, parsed: manifest.BorrowedManifest, scope: *const wal.Protection) ![]u8 {
    var mapper = RecipientRuns{ .managed = false };
    const raw = try mapper.encode(a, parsed);
    defer a.free(raw);
    defer std.crypto.secureZero(u8, raw);
    return checkpoint.seal(a, scope, raw);
}

/// Enroll plaintext or re-encrypt a managed checkpoint directly into a private
/// destination. The caller authenticates the enclosing snapshot and discards
/// the entire unpublished generation on any failure.
pub const StreamingEnrollment = struct {
    const Run = struct {
        id: u64,
        size: u64,

        fn less(_: void, a: Run, b: Run) bool {
            return a.id < b.id;
        }
    };

    alloc: Allocator,
    recipient: keys.Wrapped,
    manifest: []u8,
    runs: []Run,
    run_key: cipher.Protection,
    source: ?struct {
        run_key: cipher.Protection,
        registration: KeyDependency.Registration,
    },
    next: usize = 0,
    state: enum { receiving, failed, complete } = .receiving,
    buffer: ?struct { allocator: Allocator, writer: *cipher.Writer } = null,

    /// Takes ownership of the plaintext bytes on both success and failure.
    pub fn init(a: Allocator, destination_key: keys.Managed, owned_plain_manifest: []u8, run_count: u64) !StreamingEnrollment {
        return initParsed(a, destination_key, try decodeOwnedPlainManifest(a, owned_plain_manifest), run_count, null);
    }

    /// Authenticate the borrowed donor controls once. The derived run key
    /// and its public receipt outlive the donor's control buffers.
    pub fn initManaged(a: Allocator, source_key: keys.Managed, source_envelope: []const u8, source_manifest: []const u8, destination_key: keys.Managed, run_count: u64) !StreamingEnrollment {
        var control: EncryptedControl = .{ .bytes = source_manifest };
        return initManagedControl(a, source_key, source_envelope, &control, destination_key, run_count);
    }

    pub const EncryptedControl = struct {
        bytes: []const u8 = &.{},
        owned: ?[]u8 = null,

        pub fn deinit(self: *EncryptedControl, a: Allocator) void {
            if (self.owned) |bytes| {
                std.crypto.secureZero(u8, bytes);
                a.free(bytes);
            }
            self.* = .{};
        }
    };

    /// Consume the manifest control on every path. A streamed snapshot
    /// releases the ciphertext before allocating the decoded run inventory.
    pub fn initManagedControl(a: Allocator, source_key: keys.Managed, source_envelope: []const u8, control: *EncryptedControl, destination_key: keys.Managed, run_count: u64) !StreamingEnrollment {
        defer control.deinit(a);
        if (std.mem.eql(u8, source_key.owner, destination_key.owner)) return error.LsmSplitRequiresDistinctStore;
        if (control.bytes.len > checkpoint.max_manifest_bytes or !checkpoint.isManagedVersion(checkpoint.version(control.bytes)))
            return error.InvalidNativeCheckpoint;
        var current = try keys.open(a, source_key, source_envelope);
        defer current.deinit();
        var source = wal.Protection.initForManaged(source_key.io, &current);
        defer source.deinit();
        const raw = try checkpoint.open(a, &source, control.bytes);
        control.deinit(a);
        return initParsed(a, destination_key, try decodeOwnedPlainManifest(a, raw), run_count, .{
            .material = &current,
            .run_key = &source.runs.?,
        });
    }

    const Donor = struct { material: *keys.Material, run_key: *const cipher.Protection };

    /// Keep manifest order for LSM visibility, and sort only the compact
    /// inventory used to validate the ID-ordered native transfer.
    fn initParsed(a: Allocator, destination_key: keys.Managed, owned: manifest.BorrowedManifest, run_count: u64, donor: ?Donor) !StreamingEnrollment {
        var parsed = owned;
        var parsed_live = true;
        defer if (parsed_live) {
            std.crypto.secureZero(u8, parsed.raw);
            parsed.deinit(a);
        };
        if (parsed.obsolete_paths.len != 0 or parsed.next_run_id == 0 or parsed.runs.len != run_count) return error.InvalidNativeCheckpoint;
        const runs = try a.alloc(Run, parsed.runs.len);
        errdefer a.free(runs);
        const table = @import("../lsm/table_file.zig");
        const minimum = if (donor != null) try cipher.physicalSize(table.header_len + table.footer_len) else table.header_len + table.footer_len;
        for (parsed.runs, runs) |run, *expected| {
            if (run.id == 0 or run.id >= parsed.next_run_id or run.size_bytes < minimum)
                return error.InvalidNativeCheckpoint;
            try repository.validateManifestRunSize(run.size_bytes);
            expected.* = .{ .id = run.id, .size = run.size_bytes };
        }
        std.mem.sortUnstable(Run, runs, {}, Run.less);
        for (runs, 0..) |run, i| if (i != 0 and runs[i - 1].id == run.id) return error.InvalidNativeCheckpoint;

        var protection: wal.Protection = undefined;
        const wrapped = try createDestination(a, destination_key, if (donor) |old| old.material else null, &protection);
        errdefer a.free(wrapped.encoded);
        defer protection.deinit();
        var mapper = RecipientRuns{ .managed = donor != null };
        const plain = if (try mapper.canReseal(parsed)) raw: {
            const bytes = parsed.raw;
            parsed.raw = &.{};
            break :raw bytes;
        } else try mapper.encode(a, parsed);
        defer a.free(plain);
        defer std.crypto.secureZero(u8, plain);
        // Only the compact inventory is needed when sealing the output.
        std.crypto.secureZero(u8, parsed.raw);
        parsed.deinit(a);
        parsed_live = false;
        const sealed = try checkpoint.seal(a, &protection, plain);
        errdefer a.free(sealed);
        return .{
            .alloc = a,
            .recipient = wrapped,
            .manifest = sealed,
            .runs = runs,
            .run_key = protection.runs.?,
            .source = if (donor) |old| .{
                .run_key = old.run_key.*,
                .registration = try old.material.takeRegistration(),
            } else null,
        };
    }

    pub fn deinit(self: *StreamingEnrollment) void {
        if (self.source) |*source| {
            source.run_key.deinit();
            source.registration.deinit();
        }
        self.run_key.deinit();
        if (self.buffer) |buffer| buffer.allocator.destroy(buffer.writer);
        self.alloc.free(self.runs);
        self.alloc.free(self.recipient.encoded);
        self.alloc.free(self.manifest);
        self.* = undefined;
    }

    /// The first run allocates one reusable page writer. Its allocator must
    /// outlive the enrollment. Never retry a failed run into the same stage.
    pub fn writeRun(self: *StreamingEnrollment, a: Allocator, id: u64, size: u64, input: anytype, out: *std.Io.Writer, cancellation: Cancellation) !void {
        if (self.state != .receiving) return error.InvalidNativeCheckpoint;
        errdefer self.state = .failed;
        try cancellation.check();
        if (self.next >= self.runs.len or self.runs[self.next].id != id) return error.InvalidNativeCheckpoint;
        try repository.validateManifestRunPhysicalSize(self.runs[self.next].size, size);
        if (self.buffer == null) self.buffer = .{ .allocator = a, .writer = try a.create(cipher.Writer) };
        const writer = self.buffer.?.writer;
        if (self.source) |*source| {
            try writer.reencryptStream(input, size, &source.run_key, out, &self.run_key, id, cancellation);
        } else try writer.encryptPlaintextStream(input, size, out, &self.run_key, id, cancellation);
        self.next += 1;
    }

    pub fn finish(self: *StreamingEnrollment) !void {
        if (self.state != .receiving or self.next != self.runs.len) {
            self.state = .failed;
            return error.InvalidNativeCheckpoint;
        }
        self.state = .complete;
    }
};

/// Enroll a stopped owner's pinned plaintext image without writing a
/// plaintext checkpoint to scratch. Pin paths refer to immutable runs.
pub fn enrollPinnedPrimary(a: Allocator, io: std.Io, pin: *const @import("../lsm_backend.zig").Backend.NativeCheckpoint, output: Dir, destination_key: keys.Managed, cancellation: Cancellation) !void {
    if (pin.directory_key_envelope != null or !std.mem.startsWith(u8, pin.manifest_bytes, manifest.magic) or
        !pin.storage.supportsHostPathGenerationPublication()) return error.InvalidNativeCheckpoint;
    var entries = output.iterate();
    if (try entries.next(io) != null) return error.InvalidNativeCheckpointDestination;
    var parsed = try decodeOwnedPlainManifest(a, try a.dupe(u8, pin.manifest_bytes));
    defer {
        std.crypto.secureZero(u8, parsed.raw);
        parsed.deinit(a);
    }
    if (parsed.obsolete_paths.len != 0 or parsed.next_run_id == 0 or parsed.runs.len != pin.run_ids.len) return error.InvalidNativeCheckpoint;
    var protection: wal.Protection = undefined;
    const wrapped = try createDestination(a, destination_key, null, &protection);
    defer a.free(wrapped.encoded);
    defer protection.deinit();
    const sealed = try encodeEnrolledManifest(a, parsed, &protection);
    defer a.free(sealed);

    try output.createDir(io, "runs", .default_dir);
    const runs = try output.openDir(io, "runs", .{ .follow_symlinks = false });
    defer runs.close(io);
    const buffer = try a.create(PortablePrimary.RunBuffer);
    defer a.destroy(buffer);
    defer std.crypto.secureZero(u8, &buffer.input);
    for (parsed.runs, pin.run_ids, pin.run_paths) |run, id, path| {
        try cancellation.check();
        if (id != run.id or id == 0 or id >= parsed.next_run_id) return error.InvalidNativeCheckpoint;
        const input = try Dir.cwd().openFile(io, path, .{ .follow_symlinks = false, .allow_directory = false });
        defer input.close(io);
        const stat = try input.stat(io);
        if (stat.kind != .file) return error.InvalidNativeCheckpoint;
        try repository.validateManifestRunPhysicalSize(run.size_bytes, stat.size);
        var reader = input.reader(io, &buffer.input);
        const source = @import("../../segment_source.zig").Source.borrowedFileReader(&reader, stat.size);
        var name: [32]u8 = undefined;
        const file = try runs.createFile(io, try std.fmt.bufPrint(&name, "{d}.tbl", .{id}), .{ .exclusive = true });
        defer file.close(io);
        var writer = file.writer(io, &.{});
        try buffer.writer.encryptPlaintext(source, &writer.interface, &protection.runs.?, id, cancellation);
        try writer.end();
    }
    try output.writeFile(io, .{ .sub_path = keys.basename, .data = wrapped.encoded });
    try output.writeFile(io, .{ .sub_path = "manifest.bin", .data = sealed });
}

pub const CipherInventory = struct {
    manifest_cipher: []const u8,
    aes256_gcm_runs: usize = 0,
};

/// Identify the cipher of every run in a sealed, already integrity-checked
/// primary. Authenticate its manifest and each run's footer under the
/// mounted directory key. The enclosing bundle verifies the exact run bytes.
pub fn inspectMountedCiphers(a: Allocator, io: std.Io, path: []const u8, protection: *const wal.Protection, cancellation: Cancellation) !CipherInventory {
    try cancellation.check();
    const source = try Dir.cwd().openDir(io, path, .{ .iterate = true, .follow_symlinks = false });
    defer source.close(io);
    return inspectCiphersInDirectory(a, io, source, protection, cancellation);
}

pub fn inspectCiphersInDirectory(a: Allocator, io: std.Io, source: Dir, protection: *const wal.Protection, cancellation: Cancellation) !CipherInventory {
    try checkSourceLayout(io, source);
    const encoded = try readControl(a, io, source, "manifest.bin", checkpoint.max_manifest_bytes);
    defer a.free(encoded);
    return inspectCipherInventory(a, .{ .allocator = a, .io = io, .root = .{ .directory = source } }, encoded, protection, cancellation);
}

pub fn inspectArchivedCiphers(tree: AuditTree, protection: *const wal.Protection, cancellation: Cancellation) !CipherInventory {
    try cancellation.check();
    var wire = try tree.open("manifest.bin");
    defer wire.close();
    if (wire.len() == 0 or wire.len() > checkpoint.max_manifest_bytes) return error.InvalidNativeCheckpoint;
    const encoded = try tree.allocator.alloc(u8, @intCast(wire.len()));
    defer tree.allocator.free(encoded);
    try wire.readInto(0, encoded);
    return inspectCipherInventory(tree.allocator, tree, encoded, protection, cancellation);
}

fn checkArchivedLayout(a: Allocator, storage: @import("../lsm_backend/storage_io.zig").Storage, root: []const u8, expected: usize) !void {
    const files = try storage.listFileNamesAlloc(a, root);
    defer freeNames(a, files);
    for (files) |file| {
        for ([_][]const u8{ keys.basename, "manifest.bin", "wal.lock", "writer.lock" }) |allowed| {
            if (std.mem.eql(u8, file, allowed)) break;
        } else return error.InvalidNativeCheckpoint;
    }
    const directories = try storage.listDirectoryNamesAlloc(a, root);
    defer freeNames(a, directories);
    for (directories) |directory| {
        if (!std.mem.eql(u8, directory, "runs")) return error.InvalidNativeCheckpoint;
    }
    const path = try std.fs.path.join(a, &.{ root, "runs" });
    defer a.free(path);
    const runs = try storage.listFileNamesAlloc(a, path);
    defer freeNames(a, runs);
    const children = try storage.listDirectoryNamesAlloc(a, path);
    defer freeNames(a, children);
    if (runs.len != expected or children.len != 0) return error.InvalidNativeCheckpoint;
}

fn freeNames(a: Allocator, names: [][]u8) void {
    for (names) |name| a.free(name);
    a.free(names);
}

fn inspectCipherInventory(a: Allocator, tree: AuditTree, encoded: []const u8, protection: *const wal.Protection, cancellation: Cancellation) !CipherInventory {
    var parsed = try decodeManifest(a, protection, encoded);
    defer {
        std.crypto.secureZero(u8, parsed.raw);
        parsed.deinit(a);
    }
    if (parsed.obsolete_paths.len != 0 or parsed.next_run_id == 0) return error.InvalidNativeCheckpoint;
    var result: CipherInventory = .{
        .manifest_cipher = "aes256-gcm",
    };
    var runs = tree;
    const prefix: []const u8 = switch (tree.root) {
        .directory => |source| blk: {
            const opened = (try openRunDirectory(tree.io, source, parsed.runs.len, cancellation)) orelse return result;
            runs.root = .{ .directory = opened.dir };
            break :blk "";
        },
        .archive => |archive| blk: {
            try checkArchivedLayout(a, archive.storage, archive.path, parsed.runs.len);
            break :blk "runs/";
        },
    };
    defer if (runs.root == .directory) runs.root.directory.close(tree.io);
    if (parsed.runs.len == 0) return result;
    const run_protection = if (protection.runs) |*key| key else return error.InvalidNativeCheckpoint;
    var ids: std.AutoHashMapUnmanaged(u64, void) = .empty;
    defer ids.deinit(a);
    for (parsed.runs) |run| {
        try cancellation.check();
        if (run.id == 0 or run.id >= parsed.next_run_id or (try ids.getOrPut(a, run.id)).found_existing)
            return error.InvalidNativeCheckpoint;
        var name_buf: [32]u8 = undefined;
        const name = try std.fmt.bufPrint(&name_buf, "{s}{d}.tbl", .{ prefix, run.id });
        var wire = try runs.open(name);
        defer wire.close();
        try repository.validateManifestRunPhysicalSize(run.size_bytes, wire.len());
        var reader = try cipher.Reader.open(wire, run_protection, run.id);
        defer reader.deinit();
        switch (reader.suite) {
            .aes_256_gcm => result.aes256_gcm_runs += 1,
        }
    }
    return result;
}

// The aggregate digest follows authenticated manifest order, which can
// differ from both directory iteration and numeric run order. Stream only
// the IDs into the report, without copying the decrypted manifest.
const RunOrder = struct {
    runs: []const manifest.BorrowedRunMeta,

    pub fn jsonStringify(self: RunOrder, stream: anytype) @TypeOf(stream.*).Error!void {
        try stream.beginArray();
        for (self.runs) |run| try stream.write(run.id);
        try stream.endArray();
    }
};

const Verification = struct {
    run_ids: RunOrder,
    format: []const u8 = "directory_primary_checkpoint",
    sha256: [64]u8,
    store_id: [32]u8,
    size_bytes: u64,
    manifest_cipher: []const u8,
    aes256_gcm_runs: usize = 0,
    envelope_sha256: [64]u8,
    manifest_sha256: [64]u8,
    lsm_scope: ?wal.IndexLsmScope = null,
    index_name: ?[]const u8 = null,
};

pub const IndexCheckpoint = struct {
    envelope: []const u8,
    lsm_scope: wal.IndexLsmScope,
    index_name: []const u8,
};

fn statUnchanged(io: std.Io, directory: Dir, name: []const u8, before: FileStat) !void {
    const after = directory.statFile(io, name, .{ .follow_symlinks = false }) catch |err| switch (err) {
        error.FileNotFound => return error.SourceFileChanged,
        else => return err,
    };
    if (!statsEqual(before, after)) return error.SourceFileChanged;
}

/// Verify one immutable primary cut. The digest covers both encrypted
/// controls and every physical run, in the authenticated manifest's order.
pub fn verifyCheckpoint(a: Allocator, io: std.Io, path: []const u8, managed: keys.Managed, max_input_bytes: u64) ![]u8 {
    return verifyCheckpointWithAnchor(a, io, path, managed, max_input_bytes, null);
}

pub fn verifyIndexCheckpoint(a: Allocator, io: std.Io, path: []const u8, managed: keys.Managed, max_input_bytes: u64, index: IndexCheckpoint) ![]u8 {
    return verifyCheckpointWithAnchor(a, io, path, managed, max_input_bytes, index);
}

fn verifyCheckpointWithAnchor(a: Allocator, io: std.Io, path: []const u8, managed: keys.Managed, max_input_bytes: u64, index: ?IndexCheckpoint) ![]u8 {
    const source = try Dir.cwd().openDir(io, path, .{ .iterate = true, .follow_symlinks = false });
    defer source.close(io);
    const root_stat = try source.stat(io);
    try checkSourceLayout(io, source);
    const key_dir = if (index != null) Dir.cwd() else source;
    const key_path = if (index) |identity| identity.envelope else keys.basename;
    if (index != null) {
        if (source.statFile(io, keys.basename, .{ .follow_symlinks = false })) |_| {
            return error.InvalidNativeCheckpoint;
        } else |err| if (err != error.FileNotFound) return err;
    }
    const key_stat = try key_dir.statFile(io, key_path, .{ .follow_symlinks = false });
    const manifest_stat = try source.statFile(io, "manifest.bin", .{ .follow_symlinks = false });
    const cost = std.math.add(u64, key_stat.size, manifest_stat.size) catch return error.BackupInputLimitExceeded;
    if (cost > max_input_bytes) return error.BackupInputLimitExceeded;
    const wrapped = try readControl(a, io, key_dir, key_path, keys.max_envelope_bytes);
    defer a.free(wrapped);
    const encoded = try readControl(a, io, source, "manifest.bin", checkpoint.max_manifest_bytes);
    defer a.free(encoded);
    if (wrapped.len != key_stat.size or encoded.len != manifest_stat.size) return error.SourceFileChanged;
    var dependency: KeyDependency = undefined;
    var material = try keys.unlock(managed, wrapped, &dependency);
    defer material.deinit();
    var parent = wal.Protection.initForManaged(managed.io, &material);
    defer parent.deinit();
    var derived = if (index) |identity| try identity.lsm_scope.deriveEnrolled(&parent, identity.index_name) else null;
    defer if (derived) |*child| child.deinit();
    const scope = if (derived) |*child| child else &parent;
    var parsed = try decodeManifest(a, scope, encoded);
    defer {
        std.crypto.secureZero(u8, parsed.raw);
        parsed.deinit(a);
    }
    if (parsed.obsolete_paths.len != 0 or parsed.next_run_id == 0) return error.InvalidNativeCheckpoint;
    var control_digest: [32]u8 = undefined;
    Sha256.hash(wrapped, &control_digest, .{});
    var result: Verification = .{
        .run_ids = .{ .runs = parsed.runs },
        .sha256 = undefined,
        .manifest_sha256 = undefined,
        .store_id = std.fmt.bytesToHex(material.store_id, .lower),
        .envelope_sha256 = std.fmt.bytesToHex(control_digest, .lower),
        .size_bytes = cost,
        .manifest_cipher = "aes256-gcm",
    };
    var hash = Sha256.init(.{});
    if (index) |identity| {
        result.format = "directory_index_checkpoint";
        result.lsm_scope = identity.lsm_scope;
        result.index_name = identity.index_name;
        hash.update("antfly/directory-index-checkpoint/digest/v1\x00");
        hash.update(@tagName(identity.lsm_scope));
        hash.update("\x00");
        var name_digest: [32]u8 = undefined;
        Sha256.hash(identity.index_name, &name_digest, .{});
        hash.update(&name_digest);
    } else {
        hash.update("antfly/directory-primary-checkpoint/digest/v1\x00");
    }
    hash.update(&control_digest);
    Sha256.hash(encoded, &control_digest, .{});
    result.manifest_sha256 = std.fmt.bytesToHex(control_digest, .lower);
    hash.update(&control_digest);
    if (try openRunDirectory(io, source, parsed.runs.len, .none)) |opened| {
        const runs = opened.dir;
        defer runs.close(io);
        const buffer = try a.alloc(u8, cipher.batch_bytes);
        defer a.free(buffer);
        const stats = try a.alloc(FileStat, parsed.runs.len);
        defer a.free(stats);
        var ids: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer ids.deinit(a);
        for (parsed.runs, stats) |run, *stat| {
            if (run.id == 0 or run.id >= parsed.next_run_id) return error.InvalidNativeCheckpoint;
            if ((try ids.getOrPut(a, run.id)).found_existing) return error.InvalidNativeCheckpoint;
            var name_buf: [32]u8 = undefined;
            const name = try std.fmt.bufPrint(&name_buf, "{d}.tbl", .{run.id});
            const file = try runs.openFile(io, name, .{ .follow_symlinks = false, .allow_directory = false });
            defer file.close(io);
            stat.* = try file.stat(io);
            if (stat.kind != .file or stat.size == 0) return error.InvalidNativeCheckpoint;
            try repository.validateManifestRunPhysicalSize(run.size_bytes, stat.size);
            if (stat.size > max_input_bytes - result.size_bytes) return error.BackupInputLimitExceeded;
            result.size_bytes += stat.size;
            var file_buffer: [4096]u8 = undefined;
            var file_reader = file.reader(io, &file_buffer);
            const wire = @import("../../segment_source.zig").Source.borrowedFileReader(&file_reader, stat.size);
            const verified = try cipher.Reader.verifyCiphertext(wire, &scope.runs.?, run.id, buffer);
            switch (verified.suite) {
                .aes_256_gcm => result.aes256_gcm_runs += 1,
            }
            var id_bytes: [8]u8 = undefined;
            std.mem.writeInt(u64, &id_bytes, run.id, .little);
            hash.update(&id_bytes);
            hash.update(&verified.sha256);
        }
        for (parsed.runs, stats) |run, stat| {
            var name_buf: [32]u8 = undefined;
            const name = try std.fmt.bufPrint(&name_buf, "{d}.tbl", .{run.id});
            try statUnchanged(io, runs, name, stat);
        }
        try statUnchanged(io, source, "runs", opened.stat);
    }
    try statUnchanged(io, key_dir, key_path, key_stat);
    try statUnchanged(io, source, "manifest.bin", manifest_stat);
    try statUnchanged(io, .cwd(), path, root_stat);
    result.sha256 = std.fmt.bytesToHex(hash.finalResult(), .lower);
    return dependency.reportJson(a, .directory, result, .{ .emit_null_optional_fields = false });
}

/// Populate an empty private directory. Its enclosing generation owner must
/// discard it on failure and seal both the current and frozen cuts together.
/// A missing source key selects enrollment of a verified plaintext cut.
pub fn writeUnpublished(a: Allocator, io: std.Io, source: Dir, source_key: ?keys.Managed, output: Dir, destination_key: keys.Managed, cancellation: Cancellation) !void {
    try cancellation.check();
    if (source_key) |key| if (std.mem.eql(u8, key.owner, destination_key.owner)) return error.LsmSplitRequiresDistinctStore;
    return writeHistoricalRestore(a, io, source, source_key, output, destination_key, cancellation);
}

/// A historical backup can be restored into a new cluster that allocated
/// the same table and group labels. Its donor is an immutable checkpoint,
/// not another live replica. The new empty stage must still receive a fresh
/// DEK and store ID, both checked against the authenticated donor below.
pub fn writeHistoricalRestore(a: Allocator, io: std.Io, source: Dir, source_key: ?keys.Managed, output: Dir, destination_key: keys.Managed, cancellation: Cancellation) !void {
    try cancellation.check();
    var entries = output.iterate();
    if (try entries.next(io) != null) return error.InvalidNativeCheckpointDestination;
    try checkSourceLayout(io, source);
    var current = if (source_key) |key| current: {
        const envelope = try readControl(a, io, source, keys.basename, keys.max_envelope_bytes);
        defer a.free(envelope);
        break :current try keys.open(a, key, envelope);
    } else null;
    defer if (current) |*material| material.deinit();
    var old = if (current) |*material| wal.Protection.initForManaged(io, material) else null;
    defer if (old) |*protection| protection.deinit();
    var parsed = if (old) |*protection| try loadManifest(a, io, source, protection) else try loadPlainManifest(a, io, source);
    defer {
        std.crypto.secureZero(u8, parsed.raw);
        parsed.deinit(a);
    }
    if (parsed.obsolete_paths.len != 0 or parsed.next_run_id == 0) return error.InvalidNativeCheckpoint;

    var fresh: wal.Protection = undefined;
    const wrapped = try createDestination(a, destination_key, if (current) |*material| material else null, &fresh);
    defer a.free(wrapped.encoded);
    defer fresh.deinit();
    const sealed = if (old != null) try checkpoint.seal(a, &fresh, parsed.raw) else try encodeEnrolledManifest(a, parsed, &fresh);
    defer a.free(sealed);

    try copyRuns(a, io, source, output, &parsed, if (old) |*protection| &protection.runs.? else null, &fresh.runs.?, cancellation);
    try output.writeFile(io, .{ .sub_path = keys.basename, .data = wrapped.encoded });
    try output.writeFile(io, .{ .sub_path = "manifest.bin", .data = sealed });
    try cancellation.check();
}

/// The destination parent must exist. Publication refuses an existing
/// destination and uses the normal recoverable generation transition. The
/// owner-supplied key providers must outlive this synchronous operation.
pub fn republish(a: Allocator, io: std.Io, source_root: []const u8, source_key: keys.Managed, destination_root: []const u8, destination_key: keys.Managed, cancellation: Cancellation) !void {
    try cancellation.check();
    const source = try Dir.cwd().openDir(io, source_root, .{ .iterate = true, .follow_symlinks = false });
    defer source.close(io);
    const source_path = try source.realPathFileAlloc(io, ".", a);
    defer a.free(source_path);
    const dest_parent = try Dir.cwd().realPathFileAlloc(io, std.fs.path.dirname(destination_root) orelse ".", a);
    defer a.free(dest_parent);
    if (std.mem.eql(u8, source_path, dest_parent) or (std.mem.startsWith(u8, dest_parent, source_path) and dest_parent.len > source_path.len and std.fs.path.isSep(dest_parent[source_path.len]))) return error.InvalidNativeCheckpointDestination;

    var transition = try generation.beginProcessExclusiveWithIo(destination_root, io);
    defer transition.deinit();
    try transition.reconcilePublished();
    if (Dir.cwd().statFile(io, destination_root, .{ .follow_symlinks = false })) |_| return error.PathAlreadyExists else |err| if (err != error.FileNotFound) return err;

    var stage = try transition.beginStaging();
    defer stage.deinit();
    {
        const output = try Dir.cwd().openDir(io, stage.path(), .{ .iterate = true });
        defer output.close(io);
        try writeUnpublished(a, io, source, source_key, output, destination_key, cancellation);
    }
    if (try stage.publishNew() != .durable) return error.DurabilityOutcomeUnknown;
}
