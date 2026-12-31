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

//! Exact primary checkpoint transport, not a historical table backup. All
//! primary bytes (including intents and retained effects) are authoritative.
//! Local sidecar pins and derived projections are deliberately not included.
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const core = @import("antfly_local_sources").storage_db_core;
const fs = @import("antfly_runtime_fs").fs_paths;
const Cancellation = @import("antfly_local_sources").storage_db_types.CancellationToken;
const Sha = std.crypto.hash.sha2.Sha256;
const schema_contract = @import("antfly_local_sources").storage_db_relational_schema_owner_contract;
const wire = @import("antfly_local_sources").storage_db_native_raft_snapshot_contract;
pub const Origin = wire.Origin;
pub const InstalledOrigin = wire.InstalledOrigin;
pub const installed_origin_file_name = InstalledOrigin.file_name;
pub const max_files = 1_000_000;
pub const header_size = wire.header_size;
const max_file_bytes: u64 = 1 << 40;
const frozen = @import("antfly_local_sources").storage_db_relational_frozen_contract;
const frozen_header_bytes = wire.frozen_header_bytes;
const frozen_magic = wire.frozen_magic;
pub const managed_magic = wire.managed_magic;
const lsm = @import("antfly_local_sources").storage_lsm_backend;
const checkpoint_format = lsm.checkpoint_format;
const PortablePrimary = @import("antfly_local_sources").storage_db_native_backup.PortablePrimary;
const protocol = @import("../../common/data_raft_protocol.zig");
pub const Identity = wire.Identity;
pub const StreamReceipt = wire.StreamReceipt;
pub const MaterializationWitness = wire.MaterializationWitness;

pub const Capture = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    identity: Identity,
    primary: core.PinnedStoreSnapshot,
    byte_range: @import("antfly_local_sources").storage_byte_range.ByteRange = .{ .start = "", .end = "" },

    archive: ?Frozen = null,
    /// Durable group-wide decoder agreement. A bare capture has no such grant.
    activated_protocol: u16 = 0,

    portable: ?Portable = null,

    const Portable = struct {
        primary: PortablePrimary,
        frozen: ?PortablePrimary,
    };

    pub const Frozen = struct {
        primary: core.PinnedStoreSnapshot,
        owner: *anyopaque,
        release: *const fn (*anyopaque) void,
    };

    fn managedWire(self: *const Capture) !bool {
        try self.identity.validate();
        if ((self.archive != null) != (self.identity.frozen_base != null)) return error.InvalidSnapshot;
        const managed = try isManagedCheckpoint(&self.primary);
        if (self.archive) |*archive| {
            if (try isManagedCheckpoint(&archive.primary) != managed) return error.UnsupportedSnapshotFormat;
        }
        if (managed and self.activated_protocol < protocol.native_managed_snapshot_protocol_version)
            return error.UnsupportedSnapshotFormat;
        return managed;
    }

    pub fn encodedSize(self: *const Capture) !u64 {
        _ = try self.managedWire();
        const primary = if (self.portable) |*portable| &portable.primary else null;
        var size: u64 = header_size + 32 + try checkpointSize(self.io, &self.primary, primary);
        if (self.identity.origin != null) size += try self.originSize();
        if (self.archive) |*archive| {
            const history = if (self.portable) |*portable| &portable.frozen.? else null;
            size = try std.math.add(u64, size, 8 + try checkpointSize(self.io, &archive.primary, history));
        }
        return size;
    }

    /// Select transfer-only keys for both pinned stores before measuring
    /// the wire image. The live controls and run paths remain unchanged.
    pub fn makePortable(self: *Capture, source: ManagedCutKeys, destination: ManagedCutKeys) !void {
        if (self.portable != null or !try self.managedWire() or
            (source.frozen != null) != (self.archive != null) or
            (destination.frozen != null) != (self.archive != null)) return error.InvalidSnapshot;
        var primary = try portablePrimary(self.alloc, &self.primary, source.primary, destination.primary);
        errdefer primary.deinit();
        const history = if (self.archive) |*archive|
            try portablePrimary(self.alloc, &archive.primary, source.frozen.?, destination.frozen.?)
        else
            null;
        self.portable = .{ .primary = primary, .frozen = history };
    }

    fn portablePrimary(alloc: std.mem.Allocator, pin: *const core.PinnedStoreSnapshot, source: lsm.DirectoryKey, target: lsm.DirectoryKey) !PortablePrimary {
        return PortablePrimary.init(alloc, source, pin.lsm.directory_key_envelope.?, pin.lsm.manifest_bytes, target);
    }

    pub fn deinit(self: *Capture) void {
        if (self.portable) |*portable| {
            if (portable.frozen) |*history| history.deinit();
            portable.primary.deinit();
        }
        if (self.archive) |*archive| {
            archive.primary.deinit();
            archive.release(archive.owner);
        }
        self.primary.deinit();
        @import("antfly_local_sources").storage_db_range_state.freeRange(self.alloc, self.byte_range);
        self.* = undefined;
    }

    /// The immutable checkpoint was pinned while the caller held the owner
    /// completion fence. No live state is read or recaptured during writing.
    pub fn write(self: *Capture, writer: *std.Io.Writer, cancellation: Cancellation) !void {
        _ = try self.writeWithReceipt(writer, cancellation);
    }

    fn originSize(self: *const Capture) !usize {
        var size: usize = Origin.encoded_len + 4 + @as(usize, if (self.identity.frozen_base != null) frozen_header_bytes else 0);
        if (self.identity.schema_header) |header| {
            var buffer: [schema_contract.max_header + 44]u8 = undefined;
            var fixed = std.heap.FixedBufferAllocator.init(&buffer);
            size += (try header.encode(fixed.allocator())).len;
        }
        return size;
    }

    pub fn writeWithReceipt(self: *Capture, writer: *std.Io.Writer, cancellation: Cancellation) !StreamReceipt {
        try cancellation.check();
        const managed = try self.managedWire();
        const count = try checkpointCount(&self.primary);
        const frozen_count = if (self.archive) |*archive| try checkpointCount(&archive.primary) else 0;
        var header: [header_size]u8 = @splat(0);
        @memcpy(header[0..8], if (managed) managed_magic else if (self.archive != null) frozen_magic else if (self.identity.origin != null) "NRSP2\x00\x00\x00" else "NRSP1\x00\x00\x00");
        std.mem.writeInt(u64, header[8..16], self.identity.group_id, .little);
        header[16..40].* = self.identity.namespace;
        std.mem.writeInt(u64, header[wire.through_index_offset..][0..8], self.identity.through_index, .little);
        std.mem.writeInt(u64, header[48..56], self.identity.native_term, .little);
        std.mem.writeInt(u64, header[56..64], self.identity.native_index, .little);
        std.mem.writeInt(u64, header[64..72], count, .little);
        if (self.identity.origin != null) std.mem.writeInt(u64, header[72..80], try self.originSize(), .little);
        var overall = Sha.init(.{});
        try emit(writer, &overall, &header);
        if (self.identity.origin) |origin| {
            try emit(writer, &overall, &try origin.encode());
            var encoded_header: [schema_contract.max_header + 44]u8 = undefined;
            var fixed = std.heap.FixedBufferAllocator.init(&encoded_header);
            const bytes = if (self.identity.schema_header) |value| try value.encode(fixed.allocator()) else "";
            var length: [4]u8 = undefined;
            std.mem.writeInt(u32, &length, @intCast(bytes.len), .little);
            try emit(writer, &overall, &length);
            try emit(writer, &overall, bytes);
        }
        if (self.identity.frozen_base) |base| {
            var witness: [frozen_header_bytes]u8 = undefined;
            witness[0..32].* = base.scope;
            witness[32..64].* = base.population;
            witness[64..96].* = base.content;
            std.mem.writeInt(u64, witness[96..104], base.rows, .little);
            try emit(writer, &overall, &witness);
        }
        const primary = if (self.portable) |*portable| &portable.primary else null;
        try writeCheckpoint(self.alloc, self.io, &self.primary, primary, writer, &overall, cancellation);
        if (self.archive) |*archive| {
            var archive_count: [8]u8 = undefined;
            std.mem.writeInt(u64, &archive_count, frozen_count, .little);
            try emit(writer, &overall, &archive_count);
            const history = if (self.portable) |*portable| &portable.frozen.? else null;
            try writeCheckpoint(self.alloc, self.io, &archive.primary, history, writer, &overall, cancellation);
        }
        try cancellation.check();
        var digest: [32]u8 = undefined;
        overall.final(&digest);
        try writer.writeAll(&digest);
        return .{ .identity = self.identity, .footer_digest = digest };
    }
};

fn isManagedCheckpoint(primary: *const core.PinnedStoreSnapshot) !bool {
    if (primary.* != .lsm) return error.UnsupportedSnapshotFormat;
    const checkpoint = &primary.lsm;
    const managed = checkpoint.directory_key_envelope != null;
    if (checkpoint_format.isManagedVersion(checkpoint.artifactVersion()) != managed) return error.InvalidSnapshot;
    if (checkpoint.directory_key_envelope) |wrapped| {
        if (wrapped.len == 0 or wrapped.len > checkpoint_format.max_managed_key_bytes or checkpoint.manifest_bytes.len > checkpoint_format.max_manifest_bytes)
            return error.InvalidSnapshot;
    }
    return managed;
}

fn checkpointCount(primary: *const core.PinnedStoreSnapshot) !u64 {
    if (primary.* != .lsm) return error.UnsupportedSnapshotFormat;
    const checkpoint = &primary.lsm;
    const controls = checkpoint.controlFileCount();
    if (checkpoint.run_ids.len > max_files - controls) return error.SnapshotTooLarge;
    return checkpoint.run_ids.len + controls;
}

fn checkpointSize(io: std.Io, primary: *const core.PinnedStoreSnapshot, portable: ?*const PortablePrimary) !u64 {
    _ = try checkpointCount(primary);
    const checkpoint = &primary.lsm;
    var size: u64 = 0;
    if (portable) |cut| {
        size = 2 * 48 + cut.manifest.len + cut.recipient.encoded.len;
    } else {
        for (0..checkpoint.controlFileCount()) |i| size += 48 + checkpoint.controlFile(i).bytes.len;
    }
    for (checkpoint.run_paths) |path| {
        var file = try std.Io.Dir.cwd().openFile(io, path, .{});
        defer file.close(io);
        const stat = try file.stat(io);
        if (stat.kind != .file or stat.size > max_file_bytes) return error.InvalidSnapshot;
        size = try std.math.add(u64, size, 48 + stat.size);
    }
    return size;
}

fn writeCheckpoint(alloc: std.mem.Allocator, io: std.Io, primary: *const core.PinnedStoreSnapshot, portable: ?*const PortablePrimary, writer: *std.Io.Writer, overall: *Sha, cancellation: Cancellation) !void {
    _ = try checkpointCount(primary);
    const checkpoint = &primary.lsm;
    if (!checkpoint.storage.supportsHostPathGenerationPublication()) return error.UnsupportedSnapshotFormat;
    const Entry = struct { id: u64, path: []const u8 };
    const entries = try alloc.alloc(Entry, checkpoint.run_ids.len);
    defer alloc.free(entries);
    for (entries, checkpoint.run_ids, checkpoint.run_paths) |*entry, id, path| entry.* = .{ .id = id, .path = path };
    stable_sort.sort(Entry, entries, {}, struct {
        fn less(_: void, a: Entry, b: Entry) bool {
            return a.id < b.id;
        }
    }.less);
    // ID zero is reserved for the ordered control prefix. In NRSP4 its
    // second frame carries the bounded wrapped key, ahead of all run frames.
    const run_buffer = if (portable != null) try alloc.create(PortablePrimary.RunBuffer) else null;
    defer if (run_buffer) |value| alloc.destroy(value);
    if (portable) |cut| {
        try emitBytes(writer, overall, 0, cut.manifest);
        try emitBytes(writer, overall, 0, cut.recipient.encoded);
    } else {
        for (0..checkpoint.controlFileCount()) |i| try emitBytes(writer, overall, 0, checkpoint.controlFile(i).bytes);
    }
    var previous: u64 = 0;
    var buffer: [64 * 1024]u8 = undefined;
    for (entries) |entry| {
        try cancellation.check();
        if (entry.id <= previous) return error.InvalidSnapshot;
        previous = entry.id;
        var file = try std.Io.Dir.cwd().openFile(io, entry.path, .{});
        defer file.close(io);
        const stat = try file.stat(io);
        if (stat.kind != .file or stat.size > max_file_bytes) return error.InvalidSnapshot;
        try emitFrame(writer, overall, entry.id, stat.size);
        if (portable) |cut| {
            var stream = std.Io.Writer.Hashed(Sha).initHasher(writer, overall.*, &.{});
            var run = std.Io.Writer.Hashed(Sha).initHasher(&stream.writer, Sha.init(.{}), &.{});
            try cut.writeRun(run_buffer.?, io, file, stat.size, entry.id, &run.writer, cancellation);
            overall.* = stream.hasher;
            try emit(writer, overall, &run.hasher.finalResult());
            continue;
        }
        var hash = Sha.init(.{});
        var remaining = stat.size;
        var file_reader = file.reader(io, &.{});
        while (remaining > 0) {
            try cancellation.check();
            const part = buffer[0..@min(remaining, buffer.len)];
            try file_reader.interface.readSliceAll(part);
            try emit(writer, overall, part);
            hash.update(part);
            remaining -= part.len;
        }
        var digest: [32]u8 = undefined;
        hash.final(&digest);
        try emit(writer, overall, &digest);
    }
}

test "native Raft snapshot origin emission waits for the durable group decoder barrier" {
    for (0..protocol.native_snapshot_origin_protocol_version) |version|
        try std.testing.expect(!protocol.nativeSnapshotOriginEnabled(@intCast(version)));
    try std.testing.expect(protocol.nativeSnapshotOriginEnabled(protocol.native_snapshot_origin_protocol_version));
    try std.testing.expect(protocol.nativeSnapshotOriginEnabled(protocol.native_snapshot_origin_protocol_version + 1));
}

fn emit(writer: *std.Io.Writer, hash: *Sha, bytes: []const u8) !void {
    try writer.writeAll(bytes);
    hash.update(bytes);
}

fn emitFrame(writer: *std.Io.Writer, hash: *Sha, id: u64, size: u64) !void {
    if (size > max_file_bytes) return error.SnapshotTooLarge;
    var frame: [16]u8 = undefined;
    std.mem.writeInt(u64, frame[0..8], id, .little);
    std.mem.writeInt(u64, frame[8..16], size, .little);
    try emit(writer, hash, &frame);
}

fn emitBytes(writer: *std.Io.Writer, hash: *Sha, id: u64, bytes: []const u8) !void {
    try emitFrame(writer, hash, id, bytes.len);
    try emit(writer, hash, bytes);
    var digest: [32]u8 = undefined;
    Sha.hash(bytes, &digest, .{});
    try emit(writer, hash, &digest);
}

/// Only after full extraction, independent primary verification and repair.
/// The caller owns the unpublished destination capability. No source-chosen
/// path or copied destination identity is accepted by this checkpoint writer.
pub fn persistInstalledOrigin(alloc: std.mem.Allocator, io: std.Io, root: []const u8, expected: Identity, stream_digest: [32]u8, destination_root: u128) !void {
    return persistInstalledOriginForRecipient(alloc, io, root, expected, stream_digest, destination_root, false);
}

pub fn persistInstalledOriginForRecipient(alloc: std.mem.Allocator, io: std.Io, root: []const u8, expected: Identity, stream_digest: [32]u8, destination_root: u128, replicated_leann: bool) !void {
    try expected.validate();
    const source_origin = expected.origin orelse return;
    const record: InstalledOrigin = .{ .group_id = expected.group_id, .namespace = expected.namespace, .through_index = expected.through_index, .source = source_origin, .stream_digest = stream_digest, .destination_root_incarnation = destination_root, .replicated_leann = replicated_leann };
    const raw = try record.encode();
    const path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ root, installed_origin_file_name });
    defer alloc.free(path);
    if (fs.createFilePortable(io, path, .{ .exclusive = true })) |file_value| {
        var file = file_value;
        defer file.close(io);
        errdefer std.Io.Dir.cwd().deleteFile(io, path) catch {};
        var buffer: [InstalledOrigin.encoded_len]u8 = undefined;
        var writer = file.writer(io, &buffer);
        try writer.interface.writeAll(&raw);
        try writer.end();
        try file.sync(io);
    } else |err| {
        if (err != error.PathAlreadyExists) return err;
        const existing = try std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(InstalledOrigin.encoded_len + 1));
        defer alloc.free(existing);
        if (!std.mem.eql(u8, existing, &raw)) return error.NativeBackupOriginMismatch;
        var file = try std.Io.Dir.cwd().openFile(io, path, .{});
        defer file.close(io);
        try file.sync(io);
    }
    try fs.syncDirPortable(io, root);
}

pub fn loadInstalledOrigin(alloc: std.mem.Allocator, io: std.Io, root: []const u8, group: u64, namespace: [24]u8, destination_root: u128) !?InstalledOrigin {
    return try @import("antfly_local_sources").storage_db_native_backup.loadInstalledOrigin(alloc, io, root, group, namespace, destination_root, .{});
}

pub const identity = wire.decodeIdentity;
pub const max_identity_prefix = wire.max_identity_prefix;
pub const identityPrefixSize = wire.identityPrefixSize;
pub const identityPrefix = wire.identityPrefix;

/// Byte slices and streaming transfers share one verifier. A slice can
/// lend its controls and run chunks directly without another payload copy.
pub const SliceInput = struct {
    size: u64,
    expected: Identity,
    bytes: []const u8,

    pub fn init(raw: []const u8, expected: Identity) SliceInput {
        return .{ .size = raw.len, .expected = expected, .bytes = raw };
    }

    fn borrow(self: *SliceInput, length: usize) ![]const u8 {
        if (length > self.bytes.len) return error.InvalidSnapshot;
        const result = self.bytes[0..length];
        self.bytes = self.bytes[length..];
        return result;
    }

    pub fn peek(self: *SliceInput, offset: u64, dest: []u8, cancellation: Cancellation) !void {
        try cancellation.check();
        if (offset > self.bytes.len or dest.len > self.bytes.len - offset) return error.InvalidSnapshot;
        @memcpy(dest, self.bytes[@intCast(offset)..][0..dest.len]);
    }

    pub fn read(self: *SliceInput, destination: []u8) !void {
        @memcpy(destination, try self.borrow(destination.len));
    }

    pub fn finish(self: *SliceInput, _: [32]u8) !void {
        if (self.bytes.len != 0) return error.InvalidSnapshot;
    }
};

/// Extracts only deterministic manifest/run names into an unpublished, empty
/// generation owned by the caller. No corpus-sized allocation or trusted path
/// from the sender. On failure the caller discards the staged generation.
pub fn extract(alloc: std.mem.Allocator, io: std.Io, raw: []const u8, root: []const u8, expected: Identity, cancellation: Cancellation) !void {
    var input = SliceInput.init(raw, expected);
    _ = try extractStream(alloc, io, &input, root, .direct, cancellation);
}

pub const ManagedCutKeys = wire.ManagedCutKeys;

fn extractManaged(alloc: std.mem.Allocator, io: std.Io, raw: []const u8, root: []const u8, expected: Identity, activated_protocol: u16, keys: ManagedCutKeys, destination: ManagedCutKeys, cancellation: Cancellation) !void {
    var input = SliceInput.init(raw, expected);
    _ = try extractStream(alloc, io, &input, root, .{ .managed = .{ .activated_protocol = activated_protocol, .keys = keys, .destination = destination } }, cancellation);
}

pub const Extraction = union(enum) {
    direct,
    /// A released plaintext checkpoint received inside an authenticated
    /// transfer. Encrypt every run on its first write to private storage.
    enrollment: ManagedCutKeys,
    managed: struct { activated_protocol: u16, keys: ManagedCutKeys, destination: ManagedCutKeys },

    fn checkpoint(self: Extraction, archive: bool) !CheckpointProtection {
        const keys = switch (self) {
            .direct => return .direct,
            .managed => |source| source.keys,
            .enrollment => |recipient| recipient,
        };
        const key = if (archive) keys.frozen orelse return error.InvalidSnapshot else keys.primary;
        if (self == .enrollment) return .{ .enrollment = key };
        const destination = self.managed.destination;
        return .{ .managed = .{
            .source = key,
            .destination = if (archive) destination.frozen orelse return error.InvalidSnapshot else destination.primary,
        } };
    }
};

const ManagedCheckpoint = struct { source: lsm.DirectoryKey, destination: lsm.DirectoryKey };

const CheckpointProtection = union(enum) {
    direct,
    managed: ManagedCheckpoint,
    enrollment: lsm.DirectoryKey,
};

const chunk_size = 64 * 1024;

fn Cursor(comptime Input: type) type {
    return struct {
        input: Input,
        remaining: u64, // excludes the final stream digest
        overall: Sha = Sha.init(.{}),
        cancellation: Cancellation,

        fn init(input: Input, prefix: *[max_identity_prefix]u8, managed: bool, cancellation: Cancellation) !@This() {
            try cancellation.check();
            const expected = input.expected;
            const total = input.size;
            if (total < header_size + 32) return error.InvalidSnapshot;
            var cursor: @This() = .{ .input = input, .remaining = total - 32, .cancellation = cancellation };
            try cursor.read(prefix[0..header_size]);
            const prefix_size = try identityPrefixSize(prefix[0..header_size], total);
            try cursor.read(prefix[header_size..prefix_size]);
            const actual = try identityPrefix(prefix[0..prefix_size], total);
            if (!std.meta.eql(actual, expected)) return error.InvalidSnapshot;
            if (std.mem.startsWith(u8, prefix[0..prefix_size], managed_magic) != managed) return error.UnsupportedSnapshotFormat;
            return cursor;
        }

        fn chunk(self: *@This(), buffer: []u8) ![]const u8 {
            try self.cancellation.check();
            if (buffer.len > self.remaining) return error.InvalidSnapshot;
            const bytes = if (Input == *SliceInput) try self.input.borrow(buffer.len) else block: {
                try self.input.read(buffer);
                break :block buffer;
            };
            self.remaining -= bytes.len;
            self.overall.update(bytes);
            return bytes;
        }

        fn read(self: *@This(), dest: []u8) !void {
            if (dest.len == 0) return;
            const bytes = try self.chunk(dest);
            if (Input == *SliceInput) @memcpy(dest, bytes);
        }

        fn finish(self: *@This()) ![32]u8 {
            try self.cancellation.check();
            if (self.remaining != 0) return error.InvalidSnapshot;
            var footer: [32]u8 = undefined;
            try self.input.read(&footer);
            const digest = self.overall.finalResult();
            if (!std.mem.eql(u8, &digest, &footer)) return error.InvalidSnapshot;
            // Verify the enclosing authenticated stream, physical EOF and
            // any bound materialization witness before handing off the cut.
            try self.input.finish(digest);
            try self.cancellation.check();
            return digest;
        }
    };
}

/// Input starts at the native header. Recheck the previewed identity
/// against the bytes actually extracted, including any frozen binding.
pub fn extractStream(alloc: std.mem.Allocator, io: std.Io, input: anytype, root: []const u8, mode: Extraction, cancellation: Cancellation) ![32]u8 {
    const keys: ?ManagedCutKeys = switch (mode) {
        .direct => null,
        .enrollment => |recipient| recipient,
        .managed => |managed| if (managed.activated_protocol < protocol.native_managed_snapshot_protocol_version)
            return error.UnsupportedSnapshotFormat
        else
            managed.keys,
    };
    var prefix: [max_identity_prefix]u8 = undefined;
    defer std.crypto.secureZero(u8, &prefix);
    const actual = input.expected;
    var cursor = try Cursor(@TypeOf(input)).init(input, &prefix, mode == .managed, cancellation);
    if (keys) |provided| if ((actual.frozen_base != null) != (provided.frozen != null)) return error.InvalidSnapshot;
    if (mode == .managed and (actual.frozen_base != null) != (mode.managed.destination.frozen != null)) return error.InvalidSnapshot;
    const count = std.mem.readInt(u64, prefix[64..72], .little);
    const primary = if (mode != .direct) try std.fs.path.join(alloc, &.{ root, core.primary_lsm_checkpoint_directory_name }) else null;
    defer if (primary) |path| alloc.free(path);
    try extractCheckpoint(alloc, io, &cursor, count, primary orelse root, try mode.checkpoint(false));
    if (actual.frozen_base) |base| {
        var archive_count: [8]u8 = undefined;
        try cursor.read(&archive_count);
        const archive = try frozen.installedPathAlloc(alloc, root, base.scope);
        defer alloc.free(archive);
        try extractCheckpoint(alloc, io, &cursor, std.mem.readInt(u64, &archive_count, .little), archive, try mode.checkpoint(true));
    }
    const digest = try cursor.finish();
    try fs.syncDirPortable(io, root);
    return digest;
}

const StreamingEnrollment = @import("antfly_local_sources").storage_db_native_backup.StreamingEnrollment;
const Control = StreamingEnrollment.EncryptedControl;

/// Retarget an already authenticated managed transfer to the immediately
/// following seal. Keep the native cut and frozen identity unchanged. As with
/// capture, the caller must discard all unpublished output on any error.
pub fn writeRetargetedManaged(alloc: std.mem.Allocator, raw: []const u8, expected: Identity, through_index: u64, source: ManagedCutKeys, destination: ManagedCutKeys, out: *std.Io.Writer) ![32]u8 {
    var prepared = try prepareRetargetedManaged(alloc, raw, expected, through_index, source, destination);
    defer prepared.deinit();
    return prepared.write(out);
}

/// Prepare each recipient envelope once, before its exact size is needed
/// by the projection header. The immutable donor slice must outlive the plan.
pub fn prepareRetargetedManaged(alloc: std.mem.Allocator, raw: []const u8, expected: Identity, through_index: u64, source: ManagedCutKeys, destination: ManagedCutKeys) !ManagedRetarget {
    if (through_index == 0 or through_index - 1 != expected.through_index) return error.InvalidSnapshot;
    var input = SliceInput.init(raw, expected);
    var prefix: [max_identity_prefix]u8 = undefined;
    defer std.crypto.secureZero(u8, &prefix);
    var cursor = try Cursor(*SliceInput).init(&input, &prefix, true, .none);
    for ([_]ManagedCutKeys{ source, destination }) |keys| {
        // Only primary and optional frozen scopes belong to a transfer.
        if (keys.change_journal != null or keys.primary.owner.len == 0 or
            (keys.frozen != null) != (expected.frozen_base != null)) return error.InvalidSnapshot;
        if (keys.frozen) |history| {
            if (history.owner.len == 0 or std.mem.eql(u8, history.owner, keys.primary.owner)) return error.InvalidSnapshot;
        }
    }
    if (source.frozen) |history| {
        if (std.mem.eql(u8, history.owner, destination.primary.owner) or
            std.mem.eql(u8, source.primary.owner, destination.frozen.?.owner)) return error.InvalidSnapshot;
    }

    const count = std.mem.readInt(u64, prefix[64..72], .little);
    var primary = try RetargetCheckpoint.prepare(alloc, &cursor, count, .{ .source = source.primary, .destination = destination.primary }, &prefix);
    defer std.crypto.secureZero(u8, std.mem.asBytes(&primary));
    errdefer primary.target.deinit();
    var archive: ?RetargetCheckpoint = null;
    defer std.crypto.secureZero(u8, std.mem.asBytes(&archive));
    errdefer if (archive) |*part| part.target.deinit();
    var size = try primary.adjustSize(raw.len);
    if (source.frozen) |history| {
        // The authenticated manifest fixes every physical run length.
        // Jump directly to the second control pair without reading pages.
        var tail = SliceInput.init(input.bytes[@intCast(primary.run_bytes)..], expected);
        var preview: Cursor(*SliceInput) = .{ .input = &tail, .remaining = cursor.remaining - primary.run_bytes, .cancellation = .none };
        var archive_count: [8]u8 = undefined;
        try preview.read(&archive_count);
        archive = try RetargetCheckpoint.prepare(alloc, &preview, std.mem.readInt(u64, &archive_count, .little), .{
            .source = history,
            .destination = destination.frozen.?,
        }, &prefix);
        if (preview.remaining != archive.?.run_bytes) return error.InvalidSnapshot;
        size = try archive.?.adjustSize(size);
    } else if (cursor.remaining != primary.run_bytes) return error.InvalidSnapshot;
    return .{
        .size = size,
        .input = SliceInput.init(raw, expected),
        .through_index = through_index,
        .primary = primary,
        .archive = archive,
    };
}

pub const ManagedRetarget = struct {
    size: u64,
    input: SliceInput,
    through_index: u64,
    primary: ?RetargetCheckpoint,
    archive: ?RetargetCheckpoint,

    fn release(self: *ManagedRetarget) void {
        if (self.primary) |*part| part.target.deinit();
        if (self.archive) |*part| part.target.deinit();
        self.primary = null;
        self.archive = null;
    }

    pub fn deinit(self: *ManagedRetarget) void {
        self.release();
        self.* = undefined;
    }

    /// A plan is single-use even on failure. Only a successful return
    /// authenticates the donor footer and completes the recipient stream.
    pub fn write(self: *ManagedRetarget, out: *std.Io.Writer) ![32]u8 {
        if (self.primary == null) return error.InvalidSnapshot;
        defer self.release();
        var prefix: [max_identity_prefix]u8 = undefined;
        defer std.crypto.secureZero(u8, &prefix);
        var cursor = try Cursor(*SliceInput).init(&self.input, &prefix, true, .none);
        var overall = Sha.init(.{});
        const count = std.mem.readInt(u64, prefix[64..72], .little);
        std.mem.writeInt(u64, prefix[wire.through_index_offset..][0..8], self.through_index, .little);
        try emit(out, &overall, prefix[0..@intCast(self.input.size - self.input.bytes.len)]);
        try retargetCheckpoint(&cursor, count, &self.primary.?, out, &overall);
        // Release the page writer and recipient controls before processing
        // the frozen member, keeping a single reusable page buffer live.
        self.primary.?.target.deinit();
        self.primary = null;
        if (self.archive) |*history| {
            var archive_count: [8]u8 = undefined;
            try cursor.read(&archive_count);
            try emit(out, &overall, &archive_count);
            try retargetCheckpoint(&cursor, std.mem.readInt(u64, &archive_count, .little), history, out, &overall);
        }
        _ = try cursor.finish();
        const digest = overall.finalResult();
        try out.writeAll(&digest);
        return digest;
    }
};

const RetargetCheckpoint = struct {
    target: StreamingEnrollment,
    source_controls: usize,
    run_bytes: u64,

    fn prepare(alloc: std.mem.Allocator, cursor: *Cursor(*SliceInput), count: u64, keys: ManagedCheckpoint, buffer: []u8) !RetargetCheckpoint {
        try validateCheckpointCount(cursor, count, 2);
        const before = cursor.remaining;
        var target = try readManagedControls(alloc, cursor, count, keys, buffer);
        defer std.crypto.secureZero(u8, std.mem.asBytes(&target));
        errdefer target.deinit();
        if (target.manifest.len == 0 or target.manifest.len > checkpoint_format.max_manifest_bytes or
            target.recipient.encoded.len == 0 or target.recipient.encoded.len > checkpoint_format.max_managed_key_bytes) return error.InvalidSnapshot;
        var run_bytes: u64 = 0;
        for (target.runs) |run| {
            if (run.size > max_file_bytes) return error.InvalidSnapshot;
            run_bytes = try std.math.add(u64, run_bytes, 48 + run.size);
        }
        if (run_bytes > cursor.remaining) return error.InvalidSnapshot;
        return .{ .target = target, .source_controls = @intCast(before - cursor.remaining), .run_bytes = run_bytes };
    }

    fn adjustSize(self: *const RetargetCheckpoint, size: u64) !u64 {
        if (size < self.source_controls) return error.InvalidSnapshot;
        return std.math.add(u64, size - self.source_controls, 2 * 48 + self.target.manifest.len + self.target.recipient.encoded.len);
    }
};

fn retargetCheckpoint(cursor: *Cursor(*SliceInput), count: u64, prepared: *RetargetCheckpoint, out: *std.Io.Writer, overall: *Sha) !void {
    const target = &prepared.target;
    if (count != target.runs.len + 2 or prepared.source_controls > cursor.remaining) return error.InvalidSnapshot;
    // The two frame digests, envelope and manifest were verified during
    // preparation. Include their exact donor bytes in the stream digest.
    cursor.overall.update(try cursor.input.borrow(prepared.source_controls));
    cursor.remaining -= prepared.source_controls;
    try emitBytes(out, overall, 0, target.manifest);
    try emitBytes(out, overall, 0, target.recipient.encoded);
    var previous: u64 = 0;
    for (2..@intCast(count)) |_| {
        const frame = try readFrame(cursor, false, previous);
        previous = frame.id;
        var member: Member(@TypeOf(cursor)) = .{ .cursor = cursor, .remaining = frame.size };
        // A fresh transfer key requires fresh pages. Managed page suites
        // have identical physical framing, so no sizing pass is needed.
        try emitFrame(out, overall, frame.id, frame.size);
        var stream = std.Io.Writer.Hashed(Sha).initHasher(out, overall.*, &.{});
        var run = std.Io.Writer.Hashed(Sha).initHasher(&stream.writer, Sha.init(.{}), &.{});
        try target.writeRun(target.alloc, frame.id, frame.size, &member, &run.writer, cursor.cancellation);
        try member.finish();
        overall.* = stream.hasher;
        try emit(out, overall, &run.hasher.finalResult());
    }
    try target.finish();
}

/// Slices lend their controls. The streaming receiver owns its buffers
/// until the checkpoint codec authenticates and releases them.
fn reserveControl(alloc: std.mem.Allocator, input: anytype, size: usize) !Control {
    if (@TypeOf(input) == *SliceInput) {
        if (size > input.bytes.len) return error.InvalidSnapshot;
        return .{ .bytes = input.bytes[0..size] };
    }
    const bytes = try alloc.alloc(u8, size);
    return .{ .bytes = bytes, .owned = bytes };
}

/// A file digest covers the bytes on the wire even if the destination
/// changes their representation. Never let an encoder read the next frame.
fn Member(comptime C: type) type {
    return struct {
        cursor: C,
        remaining: u64,
        hash: Sha = Sha.init(.{}),

        fn chunk(self: *@This(), buffer: []u8) ![]const u8 {
            if (buffer.len > self.remaining) return error.InvalidSnapshot;
            const bytes = try self.cursor.chunk(buffer);
            self.hash.update(bytes);
            self.remaining -= bytes.len;
            return bytes;
        }

        /// Managed page headers are in the run footer. Preview them without
        /// changing either wire digest or consuming any of the next member.
        pub fn peek(self: *@This(), offset: u64, dest: []u8) !void {
            if (offset > self.remaining or dest.len > self.remaining - offset) return error.InvalidSnapshot;
            try self.cursor.input.peek(offset, dest, self.cursor.cancellation);
        }

        pub fn read(self: *@This(), dest: []u8) !void {
            var rest = dest;
            while (rest.len != 0) {
                const part = rest[0..@min(rest.len, chunk_size)];
                const bytes = try self.chunk(part);
                if (bytes.ptr != part.ptr) @memcpy(part, bytes);
                rest = rest[part.len..];
            }
        }

        fn finish(self: *@This()) !void {
            if (self.remaining != 0) return error.InvalidSnapshot;
            var digest: [32]u8 = undefined;
            try self.cursor.read(&digest);
            if (!std.mem.eql(u8, &self.hash.finalResult(), &digest)) return error.InvalidSnapshot;
        }
    };
}

fn enrollManifest(alloc: std.mem.Allocator, member: anytype, key: lsm.DirectoryKey, runs: u64) !StreamingEnrollment {
    const raw = try alloc.alloc(u8, @intCast(member.remaining));
    {
        errdefer {
            std.crypto.secureZero(u8, raw);
            alloc.free(raw);
        }
        try member.read(raw);
        try member.finish();
    }
    // The encoder takes ownership and wipes the manifest even on error.
    return StreamingEnrollment.init(alloc, key, raw, runs);
}

fn writeEnrolledControls(alloc: std.mem.Allocator, io: std.Io, root: []const u8, target: *StreamingEnrollment) !void {
    try target.finish();
    for ([_][]const u8{ checkpoint_format.managed_key_file, "manifest.bin" }, [_][]const u8{ target.recipient.encoded, target.manifest }) |name, bytes| {
        const path = try std.fs.path.join(alloc, &.{ root, name });
        defer alloc.free(path);
        var file = try fs.createFilePortable(io, path, .{ .exclusive = true });
        defer file.close(io);
        try file.writeStreamingAll(io, bytes);
        try file.sync(io);
    }
}

fn validateCheckpointCount(cursor: anytype, count: u64, controls: usize) !void {
    if (count < controls or count > max_files or count > cursor.remaining / (16 + 32)) return error.InvalidSnapshot;
}

const Frame = struct { id: u64, size: u64 };

fn readFrame(cursor: anytype, control: bool, previous: u64) !Frame {
    var frame: [16]u8 = undefined;
    try cursor.read(&frame);
    const id = std.mem.readInt(u64, frame[0..8], .little);
    const size = std.mem.readInt(u64, frame[8..16], .little);
    if ((control and id != 0) or (!control and id <= previous) or
        size > max_file_bytes or cursor.remaining < size + 32) return error.InvalidSnapshot;
    return .{ .id = id, .size = size };
}

fn readManagedControl(alloc: std.mem.Allocator, cursor: anytype, kind: enum { manifest, envelope }, buffer: []u8) !Control {
    const frame = try readFrame(cursor, true, 0);
    const limit: usize = if (kind == .manifest) checkpoint_format.max_manifest_bytes else checkpoint_format.max_managed_key_bytes;
    if (frame.size == 0 or frame.size > limit) return error.InvalidSnapshot;
    var member: Member(@TypeOf(cursor)) = .{ .cursor = cursor, .remaining = frame.size };
    var control = try reserveControl(alloc, cursor.input, @intCast(frame.size));
    errdefer control.deinit(alloc);
    var offset: usize = 0;
    while (offset < frame.size) {
        const length = @min(frame.size - offset, buffer.len);
        const dest = if (control.owned) |bytes| bytes[offset..][0..length] else buffer[0..length];
        const bytes = try member.chunk(dest);
        if (kind == .manifest and offset == 0 and !checkpoint_format.isManagedVersion(checkpoint_format.version(bytes))) return error.InvalidSnapshot;
        offset += bytes.len;
    }
    try member.finish();
    return control;
}

/// Authenticate both controls and the run inventory before producing any
/// recipient files or frames. Borrowed slices never copy the donor controls.
fn readManagedControls(alloc: std.mem.Allocator, cursor: anytype, count: u64, keys: ManagedCheckpoint, buffer: []u8) !StreamingEnrollment {
    var manifest = try readManagedControl(alloc, cursor, .manifest, buffer);
    defer manifest.deinit(alloc);
    var envelope = try readManagedControl(alloc, cursor, .envelope, buffer);
    defer envelope.deinit(alloc);
    return StreamingEnrollment.initManagedControl(alloc, keys.source, envelope.bytes, &manifest, keys.destination, count - 2);
}

fn extractCheckpoint(alloc: std.mem.Allocator, io: std.Io, cursor: anytype, count: u64, root: []const u8, protection: CheckpointProtection) !void {
    const controls: usize = if (protection == .managed) 2 else 1;
    try validateCheckpointCount(cursor, count, controls);
    var previous: u64 = 0;
    var enrollment: ?StreamingEnrollment = null;
    defer if (enrollment) |*target| target.deinit();
    const runs = try std.fmt.allocPrint(alloc, "{s}/runs", .{root});
    defer alloc.free(runs);
    try fs.createDirPathPortable(io, runs);
    var buffer: [chunk_size]u8 = undefined;
    defer std.crypto.secureZero(u8, &buffer);
    if (protection == .managed) enrollment = try readManagedControls(alloc, cursor, count, protection.managed, &buffer);
    const start: usize = if (protection == .managed) controls else 0;
    for (start..@intCast(count)) |index| {
        const frame = try readFrame(cursor, index < controls, previous);
        const id = frame.id;
        const size = frame.size;
        previous = id;
        var member: Member(@TypeOf(cursor)) = .{ .cursor = cursor, .remaining = size };
        if (protection == .enrollment and index == 0) {
            if (size == 0 or size > checkpoint_format.max_manifest_bytes) return error.InvalidSnapshot;
            enrollment = try enrollManifest(alloc, &member, protection.enrollment, count - 1);
            continue;
        }
        const path = if (index == 0)
            try std.fs.path.join(alloc, &.{ root, "manifest.bin" })
        else
            try std.fmt.allocPrint(alloc, "{s}/{d}.tbl", .{ runs, id });
        defer alloc.free(path);
        var file = try fs.createFilePortable(io, path, .{ .exclusive = true });
        defer file.close(io);
        var writer = file.writer(io, &.{});
        if (protection != .direct) {
            const target = if (enrollment) |*value| value else return error.InvalidSnapshot;
            try target.writeRun(alloc, id, size, &member, &writer.interface, cursor.cancellation);
        } else {
            var offset: u64 = 0;
            while (offset < size) {
                const bytes = try member.chunk(buffer[0..@min(size - offset, buffer.len)]);
                if (index == 0 and offset == 0 and checkpoint_format.isManagedVersion(checkpoint_format.version(bytes)))
                    return error.InvalidSnapshot;
                try writer.interface.writeAll(bytes);
                offset += bytes.len;
            }
        }
        try member.finish();
        try writer.end();
        try file.sync(io);
    }
    if (enrollment) |*target| {
        try cursor.cancellation.check();
        try writeEnrolledControls(alloc, io, root, target);
    }
    try fs.syncDirPortable(io, runs);
    try fs.syncDirPortable(io, root);
}

const TestStream = struct {
    expected: Identity,
    size: u64,
    remaining: []const u8,
    finished: ?[32]u8 = null,
    reject_footer: bool = false,
    cancel_chunk: ?*std.atomic.Value(bool) = null,
    full_chunks: usize = 0,

    fn init(bytes: []const u8, expected: Identity) TestStream {
        return .{ .expected = expected, .size = bytes.len, .remaining = bytes };
    }

    pub fn peek(self: *TestStream, offset: u64, dest: []u8, cancellation: Cancellation) !void {
        var slice = SliceInput.init(self.remaining, self.expected);
        try slice.peek(offset, dest, cancellation);
    }

    pub fn read(self: *TestStream, dest: []u8) !void {
        if (self.finished != null or dest.len > self.remaining.len or dest.len > chunk_size) return error.InvalidSnapshot;
        @memcpy(dest, self.remaining[0..dest.len]);
        self.remaining = self.remaining[dest.len..];
        if (dest.len == chunk_size) {
            self.full_chunks += 1;
            if (self.cancel_chunk) |flag| flag.store(true, .release);
        }
    }

    pub fn finish(self: *TestStream, digest: [32]u8) !void {
        if (self.remaining.len != 0 or self.finished != null) return error.InvalidSnapshot;
        self.finished = digest;
        if (self.reject_footer) return error.InvalidSnapshotWitness;
    }
};

test "relational index system native Raft snapshot streams runs within a fixed allocation budget and checks both digests" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const base = try temp.dir.realPathFileAlloc(io, ".", scratch);
    var output: std.Io.Writer.Allocating = .init(a);
    defer output.deinit();
    var header: [header_size]u8 = @splat(0);
    @memcpy(header[0..8], "NRSP1\x00\x00\x00");
    std.mem.writeInt(u64, header[8..16], 22, .little);
    header[16..40].* = @splat(1);
    std.mem.writeInt(u64, header[40..48], 10, .little);
    std.mem.writeInt(u64, header[64..72], 2, .little);
    var overall = Sha.init(.{});
    try emit(&output.writer, &overall, &header);
    try emitBytes(&output.writer, &overall, 0, "manifest");
    const payload = try scratch.alloc(u8, 2 * chunk_size + 13);
    for (payload, 0..) |*byte, i| byte.* = @truncate(i * 7 + i / chunk_size);
    const run_offset = output.written().len;
    try emitBytes(&output.writer, &overall, 9, payload);
    const digest = overall.finalResult();
    try output.writer.writeAll(&digest);
    const raw = output.written();
    const expected = try identity(raw);
    var input = TestStream.init(raw, expected);
    var memory: [16 * 1024]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&memory);
    const root = try std.fs.path.join(scratch, &.{ base, "accepted" });
    try std.testing.expectEqualSlices(u8, &digest, &try extractStream(fixed.allocator(), io, &input, root, .direct, .none));
    try std.testing.expectEqualSlices(u8, &digest, &input.finished.?);
    try std.testing.expectEqual(@as(usize, 2), input.full_chunks);
    const stored = try temp.dir.readFileAlloc(io, "accepted/runs/9.tbl", scratch, .limited(payload.len + 1));
    try std.testing.expectEqualSlices(u8, payload, stored);

    var canceled = std.atomic.Value(bool).init(false);
    input = TestStream.init(raw, expected);
    input.cancel_chunk = &canceled;
    try std.testing.expectError(error.Canceled, extractStream(a, io, &input, try std.fs.path.join(scratch, &.{ base, "canceled" }), .direct, Cancellation.fromAtomic(&canceled)));
    try std.testing.expect(input.finished == null and input.full_chunks == 1 and input.remaining.len > chunk_size);

    input = TestStream.init(raw, expected);
    input.expected.group_id += 1;
    try std.testing.expectError(error.InvalidSnapshot, extractStream(a, io, &input, root, .direct, .none));
    try std.testing.expectEqual(raw.len - header_size, input.remaining.len);
    input = TestStream.init(raw[0 .. raw.len - 1], expected);
    try std.testing.expectError(error.InvalidSnapshot, extractStream(a, io, &input, try std.fs.path.join(scratch, &.{ base, "truncated" }), .direct, .none));
    try std.testing.expect(input.finished == null and input.full_chunks == 0);

    const bad = try scratch.dupe(u8, raw);
    std.mem.writeInt(u64, bad[run_offset + 8 ..][0..8], std.math.maxInt(u64), .little);
    input = TestStream.init(bad, expected);
    try std.testing.expectError(error.InvalidSnapshot, extractStream(a, io, &input, try std.fs.path.join(scratch, &.{ base, "oversized" }), .direct, .none));
    try std.testing.expect(input.finished == null and input.full_chunks == 0);
    @memcpy(bad[run_offset..][0..16], raw[run_offset..][0..16]);
    bad[bad.len - 1] ^= 1;
    input = TestStream.init(bad, expected);
    try std.testing.expectError(error.InvalidSnapshot, extractStream(a, io, &input, try std.fs.path.join(scratch, &.{ base, "footer" }), .direct, .none));
    try std.testing.expect(input.finished == null and input.remaining.len == 0);
    // A valid overall digest must never compensate for a bad run digest.
    bad[run_offset + 16 + chunk_size] ^= 1;
    Sha.hash(bad[0 .. bad.len - 32], bad[bad.len - 32 ..][0..32], .{});
    input = TestStream.init(bad, expected);
    try std.testing.expectError(error.InvalidSnapshot, extractStream(a, io, &input, try std.fs.path.join(scratch, &.{ base, "run" }), .direct, .none));
    try std.testing.expect(input.finished == null and input.remaining.len == 32);
}

test "relational index system native Raft snapshot transfers authenticated managed primary and frozen controls after the peer barrier" {
    const local = @import("antfly_local_sources");
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "wrap.json", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, "wrap.json", a);
    defer a.free(key_path);
    const root = try std.fs.path.join(a, &.{ std.fs.path.dirname(key_path).?, "primary" });
    defer a.free(root);
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = key_path };
    const source_key = lsm.DirectoryKey{ .io = io, .provider = ring.provider(), .owner = "test-group-22", .wal_cipher = .aes256_gcm };
    var backend = try lsm.Backend.open(a, root, .{ .directory_key = source_key });
    defer backend.close();
    try backend.ingestSortedTableEntries(&.{.{ .key = "active-row", .value = "private-active-value" }});
    const ns: local.storage_db_doc_identity.Namespace = .{ .table_id = 21, .shard_id = 22, .range_id = 23 };
    var namespace: [24]u8 = undefined;
    local.storage_db_doc_identity.encodeNamespace(&namespace, ns);
    const required = protocol.native_managed_snapshot_protocol_version;
    var capture: Capture = .{
        .alloc = a,
        .io = io,
        .identity = .{ .group_id = 22, .namespace = namespace, .through_index = 10, .native_index = 0, .native_term = 0 },
        .primary = .{ .lsm = try backend.pinNativeCheckpoint() },
        .activated_protocol = required - 1,
    };
    defer capture.deinit();
    try std.testing.expectEqual(checkpoint_format.managed_aes_version, capture.primary.lsm.artifactVersion());
    var output: std.Io.Writer.Allocating = .init(a);
    defer output.deinit();
    try std.testing.expectError(error.UnsupportedSnapshotFormat, capture.encodedSize());
    try std.testing.expectError(error.UnsupportedSnapshotFormat, capture.write(&output.writer, .none));
    try std.testing.expectEqual(@as(usize, 0), output.written().len);

    capture.activated_protocol = required;
    const receipt = try capture.writeWithReceipt(&output.writer, .none);
    const raw = output.written();
    try std.testing.expectEqualStrings(managed_magic, raw[0..8]);
    try std.testing.expectEqual(try capture.encodedSize(), raw.len);
    try std.testing.expectEqualDeep(capture.identity, try identity(raw));
    try std.testing.expect(std.mem.indexOf(u8, raw, "private-active-value") == null);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const base = std.fs.path.dirname(root).?;
    const destination = try std.fs.path.join(scratch, &.{ base, "received" });
    const keys = ManagedCutKeys{ .primary = source_key };
    var receive_key = source_key;
    receive_key.owner = "test-recipient-current";
    const receive = ManagedCutKeys{ .primary = receive_key };
    try std.testing.expectError(error.UnsupportedSnapshotFormat, extract(a, io, raw, destination, receipt.identity, .none));
    try std.testing.expectError(error.UnsupportedSnapshotFormat, extractManaged(a, io, raw, destination, receipt.identity, required - 1, keys, receive, .none));
    try extractManaged(a, io, raw, destination, receipt.identity, required, keys, receive, .none);
    const staged_root = try std.fs.path.join(scratch, &.{ destination, core.primary_lsm_checkpoint_directory_name });
    _ = try expectManagedSnapshotRow(staged_root, receive_key, "active-row", "private-active-value");

    var other = source_key;
    other.owner = "other-group";
    // A transfer at the return seal must use the new transfer scope, keep
    // the donor native position and discard the first transfer's receipt.
    var transferred: std.Io.Writer.Allocating = .init(a);
    defer transferred.deinit();
    var seal = receipt.identity;
    seal.through_index += 1;
    const returned = blk: {
        var prepared = try prepareRetargetedManaged(a, raw, receipt.identity, seal.through_index, keys, receive);
        defer prepared.deinit();
        try std.testing.expect(prepared.primary.?.target.recipient.encoded.len > capture.primary.lsm.directory_key_envelope.?.len);
        // All unwrap, wrap and reopen work must finish before the size is
        // published. Page transfer must not need a working provider.
        ring.path = try std.fs.path.join(scratch, &.{ base, "missing-keyring" });
        defer ring.path = key_path;
        const footer = try prepared.write(&transferred.writer);
        try std.testing.expectEqual(prepared.size, transferred.written().len);
        try std.testing.expectError(error.InvalidSnapshot, prepared.write(&transferred.writer));
        break :blk footer;
    };
    const sealed = transferred.written();
    try std.testing.expectEqualDeep(seal, try identity(sealed));
    try std.testing.expectEqualSlices(u8, &returned, sealed[sealed.len - 32 ..]);
    try std.testing.expect(!std.mem.eql(u8, &returned, &receipt.footer_digest));
    try std.testing.expect(std.mem.indexOf(u8, sealed, "private-active-value") == null);
    const sealed_root = try std.fs.path.join(scratch, &.{ base, "received-after-seal" });
    const follower = ManagedCutKeys{ .primary = other };
    const wrong_scope = try std.fs.path.join(scratch, &.{ base, "wrong-seal-scope" });
    try std.testing.expectError(error.CorruptInput, extractManaged(a, io, sealed, wrong_scope, seal, required, keys, follower, .none));
    try extractManaged(a, io, sealed, sealed_root, seal, required, receive, follower, .none);
    _ = try expectManagedSnapshotRow(try std.fs.path.join(scratch, &.{ sealed_root, core.primary_lsm_checkpoint_directory_name }), other, "active-row", "private-active-value");

    var rejected = std.Io.Writer.Discarding.init(&.{});
    var wrong_identity = receipt.identity;
    wrong_identity.namespace[0] ^= 1;
    try std.testing.expectError(error.InvalidSnapshot, writeRetargetedManaged(a, raw, wrong_identity, 11, keys, receive, &rejected.writer));
    for ([_]u64{ 0, 10, 12 }) |index|
        try std.testing.expectError(error.InvalidSnapshot, writeRetargetedManaged(a, raw, receipt.identity, index, keys, receive, &rejected.writer));
    try std.testing.expectError(error.InvalidSnapshot, writeRetargetedManaged(a, raw, receipt.identity, 11, keys, .{ .primary = receive_key, .frozen = other }, &rejected.writer));
    try std.testing.expectError(error.InvalidSnapshot, writeRetargetedManaged(a, raw, receipt.identity, 11, .{ .primary = source_key, .change_journal = other }, receive, &rejected.writer));
    try std.testing.expectError(error.CorruptInput, writeRetargetedManaged(a, raw, receipt.identity, 11, follower, receive, &rejected.writer));
    try std.testing.expectError(error.InvalidSnapshot, writeRetargetedManaged(a, raw[0 .. raw.len - 1], receipt.identity, 11, keys, receive, &rejected.writer));
    try std.testing.expectEqual(0, rejected.fullCount());
    {
        var prepared = try prepareRetargetedManaged(a, raw, receipt.identity, 11, keys, receive);
        defer prepared.deinit();
        const short = try scratch.alloc(u8, @intCast(prepared.size - 1));
        var writer = std.Io.Writer.fixed(short);
        try std.testing.expectError(error.WriteFailed, prepared.write(&writer));
        try std.testing.expectError(error.InvalidSnapshot, prepared.write(&rejected.writer));
    }
    const wrong_owner = try std.fs.path.join(scratch, &.{ base, "wrong-owner" });
    try std.testing.expectError(error.CorruptInput, extractManaged(a, io, raw, wrong_owner, receipt.identity, required, .{ .primary = other }, receive, .none));
    // Even a writer able to recompute both public stream hashes cannot forge
    // a KMS-bound envelope. The first encrypted run has not been extracted.
    const damaged = try scratch.dupe(u8, raw);
    @memcpy(damaged[0..8], "NRSP1\x00\x00\x00");
    try std.testing.expectError(error.UnsupportedSnapshotFormat, writeRetargetedManaged(a, damaged, receipt.identity, 11, keys, receive, &rejected.writer));
    @memcpy(damaged, raw);
    const envelope_frame = header_size + 48 + capture.primary.lsm.manifest_bytes.len;
    const data = envelope_frame + 16;
    const digest = data + capture.primary.lsm.directory_key_envelope.?.len;
    damaged[digest - 1] ^= 1;
    Sha.hash(damaged[data..digest], damaged[digest..][0..32], .{});
    Sha.hash(damaged[0 .. damaged.len - 32], damaged[damaged.len - 32 ..][0..32], .{});
    const corrupt = try std.fs.path.join(scratch, &.{ base, "bad-envelope" });
    try std.testing.expectError(error.CorruptInput, extractManaged(a, io, damaged, corrupt, receipt.identity, required, keys, receive, .none));
    const run_path = try std.fmt.allocPrint(scratch, "{s}/{s}/runs/{d}.tbl", .{ corrupt, core.primary_lsm_checkpoint_directory_name, capture.primary.lsm.run_ids[0] });
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, run_path, .{}));
    const malformed = try std.fs.path.join(scratch, &.{ base, "bad-frame" });
    std.mem.writeInt(u64, damaged[envelope_frame..][0..8], 1, .little);
    try std.testing.expectError(error.InvalidSnapshot, extractManaged(a, io, damaged, malformed, receipt.identity, required, keys, receive, .none));

    // A valid wrapped key for another physical store under the same owner
    // still has to authenticate this snapshot's sealed manifest.
    const unrelated_path = try std.fs.path.join(scratch, &.{ base, "unrelated-store" });
    var unrelated = try lsm.Backend.open(a, unrelated_path, .{ .directory_key = source_key });
    defer unrelated.close();
    @memcpy(damaged, raw);
    @memcpy(damaged[data..digest], unrelated.directory_key_envelope.?);
    Sha.hash(damaged[data..digest], damaged[digest..][0..32], .{});
    Sha.hash(damaged[0 .. damaged.len - 32], damaged[damaged.len - 32 ..][0..32], .{});
    const swapped = try std.fs.path.join(scratch, &.{ base, "swapped" });
    try std.testing.expectError(error.AuthenticationFailed, extractManaged(a, io, damaged, swapped, receipt.identity, required, keys, receive, .none));

    // A sender can supply a valid envelope and public hashes around an
    // invalid page. The receiver must never stage those donor bytes.
    @memcpy(damaged, raw);
    const run_header = digest + 32;
    const run_start = run_header + 16;
    const run_end = run_start + std.mem.readInt(u64, damaged[run_header + 8 ..][0..8], .little);
    // The physical length in the borrowed frame must still agree with the
    // authenticated manifest. Never complete a stream with a shorter run.
    std.mem.writeInt(u64, damaged[run_header + 8 ..][0..8], run_end - run_start - 1, .little);
    Sha.hash(damaged[0 .. damaged.len - 32], damaged[damaged.len - 32 ..][0..32], .{});
    {
        var partial = std.Io.Writer.Discarding.init(&.{});
        var prepared = try prepareRetargetedManaged(a, damaged, receipt.identity, 11, keys, receive);
        defer prepared.deinit();
        try std.testing.expectError(error.InvalidTableFile, prepared.write(&partial.writer));
        try std.testing.expect(partial.fullCount() < prepared.size);
    }
    @memcpy(damaged, raw);
    const canary = "invalid-donor-page";
    @memcpy(damaged[run_start..][0..canary.len], canary);
    Sha.hash(damaged[run_start..run_end], damaged[run_end..][0..32], .{});
    Sha.hash(damaged[0 .. damaged.len - 32], damaged[damaged.len - 32 ..][0..32], .{});
    const invalid_run = try std.fs.path.join(scratch, &.{ base, "bad-source-page" });
    try std.testing.expectError(error.AuthenticationFailed, extractManaged(a, io, damaged, invalid_run, receipt.identity, required, keys, receive, .none));
    try std.testing.expectError(error.AuthenticationFailed, writeRetargetedManaged(a, damaged, receipt.identity, 11, keys, receive, &rejected.writer));
    @memcpy(damaged, raw);
    damaged[run_end] ^= 1;
    Sha.hash(damaged[0 .. damaged.len - 32], damaged[damaged.len - 32 ..][0..32], .{});
    try std.testing.expectError(error.InvalidSnapshot, writeRetargetedManaged(a, damaged, receipt.identity, 11, keys, receive, &rejected.writer));
    @memcpy(damaged, raw);
    damaged[damaged.len - 1] ^= 1;
    try std.testing.expectError(error.InvalidSnapshot, writeRetargetedManaged(a, damaged, receipt.identity, 11, keys, receive, &rejected.writer));
    @memcpy(damaged, raw);
    std.mem.writeInt(u64, damaged[run_header..][0..8], 0, .little);
    try std.testing.expectError(error.InvalidSnapshot, writeRetargetedManaged(a, damaged, receipt.identity, 11, keys, receive, &rejected.writer));
    const invalid_root = try std.fs.path.join(scratch, &.{ invalid_run, core.primary_lsm_checkpoint_directory_name });
    const empty = try std.fmt.allocPrint(scratch, "{s}/runs/{d}.tbl", .{ invalid_root, capture.primary.lsm.run_ids[0] });
    try std.testing.expectEqual(0, (try std.Io.Dir.cwd().statFile(io, empty, .{})).size);
    for ([_][]const u8{ "manifest.bin", checkpoint_format.managed_key_file }) |name| {
        const absent = try std.fs.path.join(scratch, &.{ invalid_root, name });
        try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, absent, .{}));
    }

    const archive_source = try std.fs.path.join(scratch, &.{ base, "previous" });
    var receive_archive = receive_key;
    receive_archive.owner = "test-recipient-frozen";
    var archive_key = source_key;
    archive_key.owner = "test-group-22-frozen";
    var history = try lsm.Backend.open(a, archive_source, .{ .directory_key = archive_key });
    defer history.close();
    try history.ingestSortedTableEntries(&.{.{ .key = "historical-row", .value = "private-history-value" }});
    capture.identity.origin = .{ .physical_root_incarnation = 11, .namespace = ns, .authority = null, .applied = null, .schema_header = null, .transaction_directory = null, .schema_outcomes = null };
    capture.identity.frozen_base = .{ .scope = @splat(1), .population = @splat(2), .content = @splat(3), .rows = 1, .namespace = ns };
    capture.archive = .{ .primary = .{ .lsm = try history.pinNativeCheckpoint() }, .owner = &history, .release = struct {
        fn release(_: *anyopaque) void {}
    }.release };
    defer {
        capture.archive.?.primary.deinit();
        capture.archive = null;
    }
    var archived: std.Io.Writer.Allocating = .init(a);
    defer archived.deinit();
    _ = try capture.writeWithReceipt(&archived.writer, .none);
    try std.testing.expectEqual(try capture.encodedSize(), archived.written().len);
    try std.testing.expectEqualDeep(capture.identity, try identity(archived.written()));
    const both = try std.fs.path.join(scratch, &.{ base, "received-with-history" });
    try std.testing.expectError(error.InvalidSnapshot, extractManaged(a, io, archived.written(), both, capture.identity, required, keys, receive, .none));
    try extractManaged(a, io, archived.written(), both, capture.identity, required, .{ .primary = source_key, .frozen = archive_key }, .{ .primary = receive_key, .frozen = receive_archive }, .none);
    const current_root = try std.fs.path.join(scratch, &.{ both, core.primary_lsm_checkpoint_directory_name });
    const frozen_root = try frozen.installedPathAlloc(scratch, both, capture.identity.frozen_base.?.scope);
    try tmp.dir.writeFile(io, .{ .sub_path = "local-wrap.json", .data =
        \\{"active":"a","keys":[{"id":"a","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    const local_key_path = try tmp.dir.realPathFileAlloc(io, "local-wrap.json", scratch);
    var local_ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = local_key_path };
    const cuts = [_]struct { source_root: []const u8, source_key: lsm.DirectoryKey, destination: []const u8, row: []const u8, value: []const u8 }{
        .{ .source_root = current_root, .source_key = receive_key, .destination = "follower-current", .row = "active-row", .value = "private-active-value" },
        .{ .source_root = frozen_root, .source_key = receive_archive, .destination = "follower-frozen", .row = "historical-row", .value = "private-history-value" },
    };
    var local_store_ids: [cuts.len][16]u8 = undefined;
    for (cuts, &local_store_ids) |cut, *local_id| {
        const old_id = try expectManagedSnapshotRow(cut.source_root, cut.source_key, cut.row, cut.value);
        const new_key: lsm.DirectoryKey = .{ .io = io, .owner = cut.destination, .provider = local_ring.provider() };
        const new_root = try std.fs.path.join(scratch, &.{ base, cut.destination });
        try local.storage_db_native_backup.republishManagedPrimary(a, io, cut.source_root, cut.source_key, new_root, new_key, .none);
        local_id.* = try expectManagedSnapshotRow(new_root, new_key, cut.row, cut.value);
        try std.testing.expect(!std.mem.eql(u8, &old_id, local_id));
        var old_key = new_key;
        old_key.provider = ring.provider();
        try std.testing.expectError(error.CorruptInput, expectManagedSnapshotRow(new_root, old_key, cut.row, cut.value));
    }
    try std.testing.expect(!std.mem.eql(u8, &local_store_ids[0], &local_store_ids[1]));
}

fn expectManagedSnapshotRow(root: []const u8, key: lsm.DirectoryKey, row: []const u8, value: []const u8) ![16]u8 {
    var opened = try lsm.Backend.open(std.testing.allocator, root, .{ .directory_key = key, .backend = .{ .read_only = true, .create_if_missing = false } });
    defer opened.close();
    var read = try opened.beginRead();
    defer read.abort();
    try std.testing.expectEqualStrings(value, try read.get(.{}, row));
    return opened.options.wal_protection.?.scope_id;
}

test "relational index system native Raft snapshot preserves exact typed primary and later writes are excluded" {
    const db_mod = @import("antfly_local_sources").storage_db_mod;
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const source_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/source", .{tmp.sub_path});
    defer alloc.free(source_path);
    const target_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/target", .{tmp.sub_path});
    defer alloc.free(target_path);
    const options: db_mod.OpenOptions = .{ .identity_namespace = .{ .table_id = 21, .shard_id = 22, .range_id = 22 }, .primary_backend = .{ .lsm = .{} }, .start_index_workers = false, .start_optional_runtimes = false };
    var source = try db_mod.DB.open(alloc, source_path, options);
    defer source.close();
    try source.setSchemaJson(alloc,
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"n":{"type":"integer"}},"additionalProperties":false}}}}
    );
    const owner_identity = try source.relationalTopologyIdentity();
    const scope: @import("antfly_local_sources").storage_db_online_source_contract.Scope = .{
        .fence = .{ .admission_epoch = owner_identity.next_epoch, .transition_id = 55, .attempt = 1, .peer_group_id = 23, .owner_group_id = 22, .role = .merge_source, .namespace = owner_identity.namespace, .catalog_digest = owner_identity.catalog_digest },
        .receiver_namespace = .{ .table_id = 21, .shard_id = 23, .range_id = 23 },
        .consumer_epoch = 1,
        .copy_attempt = .{ .donor_term = 2, .sequence = 1 },
    };
    const pin_mod = @import("antfly_local_sources").storage_db_source_pin;
    pin_mod.test_failure = .after_prepare;
    defer pin_mod.test_failure = .none;
    try std.testing.expectError(error.InjectedSourcePinFailure, @import("../../storage/server_db_adapter.zig").applyOrdered(&source, .{ .online_source = .{ .admit = .{ .scope = scope } } }, .{ .term = 2, .index = 1 }));
    pin_mod.test_failure = .none;
    try std.testing.expectError(error.OnlineSourcePinPending, @import("../../storage/server_db_adapter.zig").captureSnapshot(&source, 22, 1));
    try @import("../../storage/server_db_adapter.zig").applyOrdered(&source, .{ .online_source = .{ .admit = .{ .scope = scope } } }, .{ .term = 2, .index = 1 });
    try std.testing.expectError(error.OnlineSourcePinPending, @import("../../storage/server_db_adapter.zig").captureSnapshot(&source, 22, 1));
    const certificate = try source.prepareOnlineSourcePublication(scope, .none);
    try @import("../../storage/server_db_adapter.zig").applyOrdered(&source, .{ .online_source = .{ .publish_certificate = .{ .scope = scope, .certificate = certificate } } }, .{ .term = 2, .index = 2 });
    try @import("../../storage/server_db_adapter.zig").applyOrdered(&source, .{ .timestamp_ns = 987654321, .writes = &.{.{ .key = "a", .value = "{\"n\":9007199254740993}" }} }, .{ .term = 2, .index = 5 });
    const txn_id = @as([16]u8, @splat(7));
    _ = try source.beginReplicatedTransactionAtOrderedReceipt(txn_id, 987654322, 987654322, &.{"participant"}, false, false, .{ .term = 2, .index = 6 });
    try source.writeReplicatedTransactionAtOrderedReceipt(txn_id, .{ .writes = &.{.{ .key = "prepared", .value = "{\"n\":4}" }} }, .{ .term = 2, .index = 7 });
    try @import("../../storage/server_db_adapter.zig").applyStorageKernelReplicatedBatchAtRaftEntry(alloc, &source, "rows", 22, .{ .transaction = .{ .prepare = .{ .txn_id = txn_id, .topology_epoch = 1 } } }, .{ .term = 2, .index = 8 });
    try std.testing.expectError(error.InvalidSnapshot, @import("../../storage/server_db_adapter.zig").captureSnapshot(&source, 22, 4));
    // Requested through-index includes protocol-only entries without a native
    // mutation marker; the exact native cut remains separately authenticated.
    var capture = try @import("../../storage/server_db_adapter.zig").captureSnapshot(&source, 22, 10);
    defer capture.deinit();
    var expected_txn = try source.core.store.beginReadTxn();
    defer expected_txn.abort();
    try @import("../../storage/server_db_adapter.zig").applyOrdered(&source, .{ .timestamp_ns = 987654323, .writes = &.{.{ .key = "later", .value = "{\"n\":2}" }} }, .{ .term = 2, .index = 11 });
    var writer: std.Io.Writer.Allocating = .init(alloc);
    defer writer.deinit();
    const canceled: std.atomic.Value(bool) = .init(true);
    try std.testing.expectError(error.Canceled, capture.write(&writer.writer, Cancellation.fromAtomic(&canceled)));
    try std.testing.expectEqual(@as(usize, 0), writer.written().len);
    const receipt = try capture.writeWithReceipt(&writer.writer, .none);
    try std.testing.expectEqualDeep(capture.identity, receipt.identity);
    try std.testing.expectEqualSlices(u8, &receipt.footer_digest, writer.written()[writer.written().len - 32 ..]);
    const witness: MaterializationWitness = .{ .native_offset = 7, .native_size = writer.written().len, .stream = receipt };
    try witness.requireFor(22, 10, 2, 7 + writer.written().len);
    try std.testing.expectError(error.InvalidSnapshot, witness.requireFor(23, 10, 2, 7 + writer.written().len));
    try std.testing.expectError(error.InvalidSnapshot, witness.requireFor(22, 11, 2, 7 + writer.written().len));
    try std.testing.expectError(error.InvalidSnapshot, witness.requireFor(22, 10, 1, 7 + writer.written().len));
    try std.testing.expectError(error.InvalidSnapshot, witness.requireFor(22, 10, 2, 8 + writer.written().len));
    try std.testing.expectEqual(try capture.encodedSize(), writer.written().len);
    try std.testing.expectEqualStrings("NRSP2\x00\x00\x00", writer.written()[0..8]);
    try std.testing.expectEqual(source.root_incarnation, capture.identity.origin.?.physical_root_incarnation);
    try std.testing.expectEqual(@as(u64, 8), capture.identity.origin.?.applied.?.index);
    try std.testing.expectEqual(@as(u64, 10), capture.identity.through_index);
    try std.testing.expectEqualDeep(capture.identity, try identity(writer.written()));
    for (0..header_size + Origin.encoded_len + 4 + 32) |size|
        try std.testing.expectError(error.InvalidSnapshot, identity(writer.written()[0..size]));
    try extract(alloc, std.testing.io, writer.written(), target_path, capture.identity, .none);
    {
        var unpublished = try db_mod.DB.open(alloc, target_path, .{ .open_mode = .query_readonly, .primary_only_readonly = true, .start_index_workers = false, .start_optional_runtimes = false });
        defer unpublished.close();
        try std.testing.expectEqual(@as(u128, 0), unpublished.root_incarnation);
        try std.testing.expectError(error.FileNotFound, @import("antfly_local_sources").storage_db_root_identity.load(alloc, std.testing.io, target_path));
    }
    const target_root = try @import("antfly_local_sources").storage_db_root_identity.loadOrCreate(alloc, std.testing.io, target_path);
    {
        var target = try db_mod.DB.open(alloc, target_path, .{ .open_mode = .query_readonly, .primary_only_readonly = true, .start_index_workers = false, .start_optional_runtimes = false });
        defer target.close();
        try std.testing.expectEqual(target_root.incarnation, target.root_incarnation);
        try @import("../../storage/server_db_adapter.zig").verifySnapshot(&target, capture.identity);
        const stream_hash = writer.written()[writer.written().len - 32 ..][0..32].*;
        try persistInstalledOrigin(alloc, std.testing.io, target_path, capture.identity, stream_hash, target.root_incarnation);
        try persistInstalledOrigin(alloc, std.testing.io, target_path, capture.identity, stream_hash, target.root_incarnation);
        const installed = (try loadInstalledOrigin(alloc, std.testing.io, target_path, 22, capture.identity.namespace, target.root_incarnation)) orelse return error.TestUnexpectedResult;
        try std.testing.expect(!installed.replicated_leann);
        try std.testing.expectError(error.NativeBackupOriginMismatch, persistInstalledOriginForRecipient(alloc, std.testing.io, target_path, capture.identity, stream_hash, target.root_incarnation, true));
        try std.testing.expectEqualDeep(capture.identity.origin.?, installed.source);
        try std.testing.expectEqualSlices(u8, &stream_hash, &installed.stream_digest);
        try std.testing.expectError(error.NativeBackupOriginMismatch, loadInstalledOrigin(alloc, std.testing.io, target_path, 22, capture.identity.namespace, target.root_incarnation + 1));
        var wrong_cut = capture.identity;
        wrong_cut.origin.?.transaction_directory = @splat(9);
        try std.testing.expectError(error.NativeBackupOriginMismatch, @import("../../storage/server_db_adapter.zig").verifySnapshot(&target, wrong_cut));
        try std.testing.expectError(error.NativeBackupOriginMismatch, persistInstalledOrigin(alloc, std.testing.io, target_path, wrong_cut, stream_hash, target.root_incarnation));
        var actual_txn = try target.core.store.beginReadTxn();
        defer actual_txn.abort();
        var cursor = try expected_txn.openCursor();
        defer cursor.close();
        var entry = try cursor.first();
        var count: usize = 0;
        while (entry) |kv| : (entry = try cursor.next()) {
            try std.testing.expectEqualSlices(u8, kv.value, try actual_txn.get(kv.key));
            count += 1;
        }
        var actual_cursor = try actual_txn.openCursor();
        defer actual_cursor.close();
        var actual_entry = try actual_cursor.first();
        var actual_count: usize = 0;
        while (actual_entry != null) : (actual_entry = try actual_cursor.next()) actual_count += 1;
        try std.testing.expectEqual(count, actual_count);
    }
    // Footer failures never produce a publishable generation.
    const bad_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/bad", .{tmp.sub_path});
    defer alloc.free(bad_path);
    const damaged = try alloc.dupe(u8, writer.written());
    defer alloc.free(damaged);
    damaged[damaged.len - 1] ^= 1;
    try std.testing.expectError(error.InvalidSnapshot, extract(alloc, std.testing.io, damaged, bad_path, capture.identity, .none));
    // Consistent checksums do not turn copied origin claims into physical
    // evidence: independently compare them with the staged primary image.
    @memcpy(damaged, writer.written());
    var claimed = capture.identity;
    claimed.origin.?.transaction_directory = @splat(9);
    damaged[header_size..][0..Origin.encoded_len].* = try claimed.origin.?.encode();
    Sha.hash(damaged[0 .. damaged.len - 32], damaged[damaged.len - 32 ..][0..32], .{});
    const forged_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/forged", .{tmp.sub_path});
    defer alloc.free(forged_path);
    try extract(alloc, std.testing.io, damaged, forged_path, try identity(damaged), .none);
    {
        var target = try db_mod.DB.open(alloc, forged_path, .{ .open_mode = .query_readonly, .primary_only_readonly = true, .start_index_workers = false, .start_optional_runtimes = false });
        defer target.close();
        try std.testing.expectError(error.NativeBackupOriginMismatch, @import("../../storage/server_db_adapter.zig").verifySnapshot(&target, claimed));
    }
    // Released NRSP1 remains readable but never acquires an origin checkpoint.
    const saved = capture.identity.origin;
    capture.identity.origin = null;
    defer capture.identity.origin = saved;
    var legacy: std.Io.Writer.Allocating = .init(alloc);
    defer legacy.deinit();
    try capture.write(&legacy.writer, .none);
    try std.testing.expectEqual(try capture.encodedSize(), legacy.written().len);
    try std.testing.expect((try identity(legacy.written())).origin == null);
    const legacy_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/legacy", .{tmp.sub_path});
    defer alloc.free(legacy_path);
    try extract(alloc, std.testing.io, legacy.written(), legacy_path, capture.identity, .none);
    try persistInstalledOrigin(alloc, std.testing.io, legacy_path, capture.identity, @splat(5), 99);
    try std.testing.expect(try loadInstalledOrigin(alloc, std.testing.io, legacy_path, 22, capture.identity.namespace, 99) == null);
}

test "relational index system native Raft snapshot rebuilds protected LEANN bindings in the receiving voter mode" {
    const local = @import("antfly_local_sources");
    const DB = local.storage_db_mod.DB;
    const adapter = @import("../../storage/server_db_adapter.zig");
    const receiver = @import("native_snapshot_receiver.zig");
    const a = std.testing.allocator;
    const io = std.testing.io;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    const base = try temp.dir.realPathFileAlloc(io, ".", scratch);
    try temp.dir.writeFile(io, .{ .sub_path = "voter.json", .data =
        \\{"active":"voter","keys":[{"id":"voter","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    var ring = local.common_secret_keyring.Keyring{ .io = io, .alloc = a, .path = try temp.dir.realPathFileAlloc(io, "voter.json", scratch) };
    const transfer: receiver.Managed = .{
        .source = .{
            .primary = .{ .io = io, .provider = ring.provider(), .owner = "source-current", .index_format = .graph },
            .change_journal = .{ .io = io, .provider = ring.provider(), .owner = "source-journal" },
        },
        .destination = .{
            .primary = .{ .io = io, .provider = ring.provider(), .owner = "destination-current", .index_format = .graph },
            .change_journal = .{ .io = io, .provider = ring.provider(), .owner = "destination-journal" },
        },
        .activated_protocol = protocol.native_managed_snapshot_protocol_version,
    };
    var opts = local.storage_db_mod.OpenOptions{
        .identity_namespace = .{ .table_id = 21, .shard_id = 22, .range_id = 23 },
        .start_index_workers = false,
        .start_optional_runtimes = false,
        .start_independent_maintenance = false,
        .index_backends = .{ .leann_replication = true },
        .primary_backend = .{ .lsm = .{ .directory_key = transfer.source.?.primary } },
        .change_journal_directory_key = transfer.source.?.change_journal,
    };
    var source = try DB.open(a, try std.fs.path.join(scratch, &.{ base, "source" }), opts);
    defer source.close();
    // A cluster owner binds its namespace at admission. External vector
    // writes alone do not create an ordinary document ordinal directory.
    try local.storage_db_doc_identity.writeNamespaceToStore(source.core.store, source.core.identity_namespace);
    try source.setSchemaJson(a, "{}");
    try source.addIndex(.{ .name = "profiles", .kind = .dense_vector, .config_json =
        \\{"field":"embedding","dims":4,"metric":"l2_squared","external":true,"embedding_name":"profiles","algorithm":"leann","leann":{"max_degree":8}}
    });
    try source.addIndex(.{ .name = "dense", .kind = .dense_vector, .config_json =
        \\{"field":"embedding","dims":4,"metric":"l2_squared","external":true,"embedding_name":"dense"}
    });
    const count = 300;
    const writes = try scratch.alloc(local.storage_db_types.BatchWrite, count);
    for (writes, 0..) |*row, i| {
        row.* = .{
            .key = try std.fmt.allocPrint(scratch, "private-profile-{d:0>3}", .{i}),
            .value = try std.fmt.allocPrint(scratch, "{{\"_embeddings\":{{\"profiles\":[1,2,3,{d}],\"dense\":[3,2,1,{d}]}}}}", .{ i, i }),
        };
    }
    var position: u64 = 0;
    // Cross the graph threshold, then commit the remaining exact buffer.
    for ([_][]const local.storage_db_types.BatchWrite{ writes[0..256], writes[256..] }) |page| {
        position += 1;
        try adapter.applyOrdered(&source, .{ .timestamp_ns = position, .writes = page, .sync_level = .write }, .{ .term = 1, .index = position });
        try source.runUntilIdle();
        for (0..32) |_| {
            const proposals = try source.planLeannRecords(a);
            defer @TypeOf(source.core.index_manager.*).freeLeannProposals(a, proposals);
            if (proposals.len == 0) break;
            for (proposals) |proposal| for (proposal.records) |record| {
                position += 1;
                try adapter.applyOrdered(&source, .{ .leann_record = .{ .index_name = proposal.index_name, .record = record } }, .{ .term = 1, .index = position });
            };
        } else return error.TestGraphDidNotSettle;
    }
    const original = source.core.index_manager.denseIndex("profiles").?.index.leann.?;
    try std.testing.expectEqual(@as(u64, count), original.liveCount());
    try std.testing.expect(original.graphCovers(original.coverageTarget().?));
    // A follower restarts with an independent physical root. Its committed
    // statement head must survive the same protected transfer as the index.
    const time = local.storage_statement_timeline.Time;
    const bounds = local.storage_statement_read_fence.RankedRead.rangeDigest(source.getRange().start, source.getRange().end);
    const installed = try source.applyOrderedTimelineBaseline(.{
        .owner = .{ .lineage = @splat(17), .incarnation = source.statementBinding().domain().? },
        .term = 1,
        .index = position + 1,
        .predecessor = position,
    }, time.tick(8), bounds);
    position += 2;
    try source.applyOrderedTimelineClose(.{ .term = 1, .index = position }, installed.progress.owner, time.tick(19));
    const donor = (try source.probeMountedTimeline(installed.progress.owner.lineage, bounds)).?.progress;
    // A donor with native posting authority can legitimately have an older
    // generic progress mirror. Only its primary travels to the recipient.
    const dense_tip = source.core.store.lastReplaySequence(0);
    try std.testing.expect(dense_tip > 0);
    // An activated producer catalog requires a receiver-local projection
    // seal even on a sibling index of externally supplied vectors. Keep
    // the nonzero checkpoint that the primary transports without its graph.
    try std.testing.expectEqual(dense_tip, try local.storage_db_derived_apply_state.loadAppliedSequence(a, source.core.store, "profiles"));
    {
        var txn = try source.core.store.beginWriteTxn();
        errdefer txn.abort();
        try local.storage_db_artifact_publication.stageAuthority(&txn, .{
            .mode = .activate,
            .namespace = local.storage_db_online_source_contract.namespaceBytes(source.core.identity_namespace),
            .authority_epoch = 1,
            .catalog_digest = @splat(2),
            .producer_name = "",
            .producer_generation = 0,
            .sources = &.{},
            .mutations = &.{},
            .publication_digest = @splat(0),
        });
        try txn.commit();
    }
    try local.storage_db_derived_apply_state.saveAppliedSequence(source.core.store, "dense", 0);
    try std.testing.expectEqual(@as(u64, 0), try local.storage_db_derived_apply_state.loadAppliedSequence(a, source.core.store, "dense"));
    var capture = try adapter.captureSnapshot(&source, 22, position);
    defer capture.deinit();
    capture.activated_protocol = transfer.activated_protocol;
    var stream = std.Io.Writer.Allocating.init(a);
    defer stream.deinit();
    const receipt = try capture.writeWithReceipt(&stream.writer, .none);
    try std.testing.expect(std.mem.indexOf(u8, stream.written(), "private-profile-") == null);
    try std.testing.expectEqualDeep(receipt.identity, try identity(stream.written()));
    try adapter.verifySnapshot(&source, receipt.identity);
    opts.primary_backend.lsm.directory_key = transfer.destination.primary;
    opts.change_journal_directory_key = transfer.destination.change_journal;
    opts.open_mode = .writer_no_replay;
    opts.lsm_root_generation = 3;
    for ([_]bool{ true, false }) |replicated| {
        const path = try std.fs.path.join(scratch, &.{ base, if (replicated) "quepaxa" else "raft" });
        const range = source.getRange();
        const expected: receiver.Receipt = .{
            .namespace = receipt.identity.namespace,
            .group_id = 22,
            .applied_index = position,
            .range_start = range.start,
            .range_end = range.end,
            .root_generation = 3,
            .replicated_leann = replicated,
            .statement = .{ .lineage = donor.owner.lineage, .position = donor.position, .seal = donor.seal, .bounds = bounds },
        };
        {
            var preparation = try receiver.beginPreparation(a, io, path, transfer);
            defer preparation.deinit();
            var staged = try preparation.beginStaging();
            defer staged.deinit();
            {
                var verified = try receiver.prepare(a, io, stream.written(), expected, &preparation, &staged, transfer, .none);
                defer verified.close();
                try adapter.verifySnapshot(&verified, receipt.identity);
            }
            try staged.seal();
            var exclusive = try preparation.promote();
            defer exclusive.deinit();
            try std.testing.expectEqual(.durable, try staged.publish());
        }
        opts.index_backends.leann_replication = replicated;
        for (0..2) |restart| {
            var voter = try DB.open(a, path, opts);
            defer voter.close();
            var mounted = donor;
            mounted.owner.incarnation = voter.statementBinding().domain().?;
            try std.testing.expect(!std.meta.eql(donor.owner, mounted.owner));
            try std.testing.expectEqualDeep(mounted, (try voter.probeMountedTimeline(donor.owner.lineage, bounds)).?.progress);
            try std.testing.expect(try voter.orderedMutationAlreadyApplied(donor.position));
            // Verify the published sidecar itself on both cold opens. A
            // successful vector query could be served by its LSM fallback.
            const dense = voter.core.index_manager.denseIndex("dense").?.index;
            try std.testing.expectEqual(dense_tip, dense.experimentalPostingDurableAppliedSequence() orelse return error.MissingPostingCheckpoint);
            try std.testing.expectEqual(@as(u64, count), dense.stats().active_count);
            const profiles = voter.core.index_manager.denseIndex("profiles").?;
            const index = profiles.index;
            const graph = index.leann.?;
            try std.testing.expectEqual(replicated, graph.isReplicated());
            try std.testing.expectEqual(@as(u64, count), try graph.replaySourceCount());
            try std.testing.expectEqual(@as(u64, count), graph.liveCount());
            try std.testing.expect(!graph.waitingForBindings());
            // Direct graph search below would also work without a seal.
            // Check actual statement admission before fault injection.
            if (!replicated or restart == 0) {
                var pin = (try voter.core.index_manager.captureNamespaceDenseNow(profiles, dense_tip)) orelse return error.MissingRestoredLeannSeal;
                defer pin.deinit();
            }
            if (replicated) {
                try std.testing.expectEqual(original.appliedRaftIndex(), graph.appliedRaftIndex());
                try std.testing.expect(graph.graphCovers(graph.coverageTarget().?));
            }
            var hits = try index.searchWithRequest(.{ .query = &.{ 1, 2, 3, 299 }, .k = 1 });
            defer hits.deinit();
            try std.testing.expectEqual(@as(usize, 1), hits.items.items.len);
            const document = (try voter.core.index_manager.lookupDenseDocKey(voter.core.store, "profiles", hits.items.items[0].vector_id)) orelse return error.TestMissingLocalBinding;
            defer a.free(document);
            try std.testing.expectEqualStrings(writes[count - 1].key, document);
            if (replicated and restart == 0) {
                // Reconstruct the graph from the committed record lane alone,
                // as on an interrupted follower with a current sidecar and
                // no local bindings. No worker or planner runs in this test.
                const state = graph.replicated.?;
                var prior = state.*;
                state.* = try @TypeOf(prior).init(prior.alloc, prior.opts);
                state.loader = prior.loader;
                prior.deinit();
                try voter.core.index_manager.drainLeannRecords(voter.core.store);
                try std.testing.expectEqual(@as(u64, count), graph.liveCount());
                try std.testing.expectEqual(@as(u64, 0), try graph.replaySourceCount());
                try std.testing.expect(graph.waitingForBindings());
                try std.testing.expect(try voter.core.index_manager.captureNamespaceDenseNow(profiles, dense_tip) == null);
                try std.testing.expect(try voter.denseArtifactRebuildMaintenanceNeeded(a));
                try std.testing.expect(try voter.runDenseArtifactRebuildMaintenanceWithProgress(a, null, null));
                try std.testing.expect(!try voter.denseArtifactRebuildMaintenanceNeeded(a));
                try std.testing.expect(graph.graphCovers(graph.coverageTarget().?));
                try std.testing.expectEqual(@as(u64, count), try graph.replaySourceCount());
                try voter.core.index_manager.syncAll(true);
            }
        }
    }
}

test "relational index system native Raft snapshot transfers the frozen archive under the staged primary" {
    try exerciseFrozenTransfer(.plaintext);
}

test "relational index system native Raft snapshot verifies and publishes a managed follower with its independent frozen history" {
    try exerciseFrozenTransfer(.managed);
}

test "relational index system native Raft snapshot enrolls a plaintext primary and frozen history under the recipient key" {
    try exerciseFrozenTransfer(.enroll);
}

test "relational index system native Raft snapshot exports managed primary and frozen history with independent portable keys" {
    try exerciseFrozenTransfer(.portable);
}

test "relational index system native Raft snapshot retargets both managed checkpoints at the QuePaxa return seal" {
    try exerciseFrozenTransfer(.retarget);
}

fn exerciseFrozenTransfer(mode: enum { plaintext, managed, enroll, portable, retarget }) !void {
    const local = @import("antfly_local_sources");
    const DB = local.storage_db_mod.DB;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var region: std.heap.ArenaAllocator = .init(a);
    defer region.deinit();
    const scratch = region.allocator();
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    const root = try temp.dir.realPathFileAlloc(io, ".", scratch);
    const primary_path = try std.fs.path.join(scratch, &.{ root, "source" });
    const target_path = try std.fs.path.join(scratch, &.{ root, "staged" });
    const ns: local.storage_db_doc_identity.Namespace = .{ .table_id = 21, .shard_id = 22, .range_id = 23 };
    var opts: local.storage_db_mod.OpenOptions = .{
        .identity_namespace = ns,
        .primary_backend = .{ .lsm = .{} },
        .start_index_workers = false,
        .start_optional_runtimes = false,
    };
    const fixture = struct {
        fn keyring(dir: std.Io.Dir, file: []const u8, digit: u8, arena: std.mem.Allocator) !local.common_secret_keyring.Keyring {
            const path = try dir.realPathFileAlloc(std.testing.io, ".", arena);
            var key: [64]u8 = @splat(digit);
            const bytes = try std.fmt.allocPrint(arena, "{{\"active\":\"a\",\"keys\":[{{\"id\":\"a\",\"key\":\"{s}\"}}]}}", .{&key});
            defer std.crypto.secureZero(u8, &key);
            try dir.writeFile(std.testing.io, .{ .sub_path = file, .data = bytes });
            return .{ .alloc = std.testing.allocator, .io = std.testing.io, .path = try std.fs.path.join(arena, &.{ path, file }) };
        }
    };
    var source_ring: local.common_secret_keyring.Keyring = undefined;
    var target_ring: local.common_secret_keyring.Keyring = undefined;
    var export_ring: local.common_secret_keyring.Keyring = undefined;
    var return_ring: local.common_secret_keyring.Keyring = undefined;
    var transfer: @import("native_snapshot_receiver.zig").Managed = undefined;
    const portable = mode == .portable or mode == .retarget;
    const managed = mode == .managed or portable;
    if (mode != .plaintext) {
        source_ring = try fixture.keyring(temp.dir, "source-ring", 'a', scratch);
        target_ring = try fixture.keyring(temp.dir, "target-ring", 'b', scratch);
        transfer = .{
            .source = if (managed) .{ .primary = .{ .provider = source_ring.provider(), .owner = "source-current", .io = io }, .frozen = .{ .provider = source_ring.provider(), .owner = "source-frozen", .io = io } } else null,
            .destination = .{
                .primary = .{ .provider = target_ring.provider(), .owner = "recipient-current", .io = io },
                .frozen = .{ .provider = target_ring.provider(), .owner = "recipient-frozen", .io = io },
                .change_journal = if (mode == .enroll) .{ .provider = target_ring.provider(), .owner = "recipient-journal", .io = io } else null,
            },
            .activated_protocol = protocol.native_managed_snapshot_protocol_version,
        };
        if (transfer.source) |keys| {
            opts.primary_backend.lsm.directory_key = keys.primary;
            opts.frozen_directory_key = keys.frozen;
        }
    }
    const stage = local.storage_db_restore_staging_contract;
    const adapter = @import("../../storage/server_db_adapter.zig");
    const live = try @import("../../storage/frozen_transfer_fixture.zig").prepare(scratch, primary_path, ns, opts);
    const binding = live.scope.frozen_base.?;

    var source = try DB.open(a, primary_path, opts);
    defer source.close();
    try adapter.applyOrdered(&source, .{ .timestamp_ns = 1, .writes = &.{.{ .key = "row", .value = "{}" }} }, .{ .term = 1, .index = 1 });
    try source.core.store.put(stage.key, try live.encode(scratch));
    try source.core.store.put("snapshot-transfer-fixture", "current");
    var capture = try adapter.captureSnapshot(&source, 22, if (mode == .retarget) 9 else 10);
    defer capture.deinit();
    if (mode != .plaintext) capture.activated_protocol = transfer.activated_protocol;
    if (portable) {
        export_ring = try fixture.keyring(temp.dir, "export-ring", 'c', scratch);
        const exported: ManagedCutKeys = .{
            .primary = .{ .provider = export_ring.provider(), .owner = "export-current", .io = io },
            .frozen = .{ .provider = export_ring.provider(), .owner = "export-frozen", .io = io },
        };
        const original = transfer.source.?;
        try capture.makePortable(original, exported);
        try std.testing.expectError(error.InvalidSnapshot, capture.makePortable(original, exported));
        transfer.source = exported;
    }

    var output: std.Io.Writer.Allocating = .init(a);
    defer output.deinit();
    var receipt = try capture.writeWithReceipt(&output.writer, .none);
    try std.testing.expectEqual(try capture.encodedSize(), output.written().len);
    try std.testing.expectEqualDeep(receipt.identity, try identity(output.written()));
    if (mode == .retarget) {
        return_ring = try fixture.keyring(temp.dir, "return-ring", 'd', scratch);
        const returned = ManagedCutKeys{
            .primary = .{ .provider = return_ring.provider(), .owner = "raft-return-current", .io = io },
            .frozen = .{ .provider = return_ring.provider(), .owner = "raft-return-frozen", .io = io },
        };
        const donor = try output.toOwnedSlice();
        defer a.free(donor);
        var rejected = std.Io.Writer.Discarding.init(&.{});
        try std.testing.expectError(error.InvalidSnapshot, writeRetargetedManaged(a, donor, receipt.identity, 10, .{ .primary = transfer.source.?.primary }, returned, &rejected.writer));
        try std.testing.expectError(error.InvalidSnapshot, writeRetargetedManaged(a, donor, receipt.identity, 10, transfer.source.?, .{ .primary = returned.primary }, &rejected.writer));
        var wrong = transfer.source.?;
        wrong.frozen.?.provider = target_ring.provider();
        try std.testing.expectError(error.CorruptInput, writeRetargetedManaged(a, donor, receipt.identity, 10, wrong, returned, &rejected.writer));
        // No primary frames can escape before the frozen controls authenticate.
        try std.testing.expectEqual(0, rejected.fullCount());
        var prepared = try prepareRetargetedManaged(a, donor, receipt.identity, 10, transfer.source.?, returned);
        defer prepared.deinit();
        try std.testing.expect(prepared.size != donor.len);
        const export_key_path = export_ring.path;
        const return_key_path = return_ring.path;
        export_ring.path = "";
        return_ring.path = "";
        defer export_ring.path = export_key_path;
        defer return_ring.path = return_key_path;
        receipt.footer_digest = try prepared.write(&output.writer);
        try std.testing.expectEqual(prepared.size, output.written().len);
        receipt.identity.through_index = 10;
        try std.testing.expectEqualDeep(receipt.identity, try identity(output.written()));
        transfer.source = returned;
    }
    var read_opts: local.storage_db_mod.OpenOptions = .{ .open_mode = .query_readonly, .primary_only_readonly = true, .identity_namespace = ns };
    if (mode != .plaintext) {
        const receiver = @import("native_snapshot_receiver.zig");
        var preparation = try receiver.beginPreparation(a, io, target_path, transfer);
        defer preparation.deinit();
        const range = source.getRange();
        const expected: receiver.Receipt = .{ .namespace = receipt.identity.namespace, .group_id = 22, .applied_index = 10, .range_start = range.start, .range_end = range.end, .root_generation = 3, .replicated_leann = mode == .enroll };
        var invalid = expected;
        invalid.range_start = "unrelated-range";
        if (mode == .enroll) {
            // Inspect the receiver's *first* writes, before it can adopt
            // either image. Even an invalid final frame leaves only managed
            // files in this disposable directory.
            var private = try preparation.beginStaging();
            defer private.deinit();
            var rejected_input = TestStream.init(output.written(), receipt.identity);
            rejected_input.reject_footer = true;
            try std.testing.expectError(error.InvalidSnapshotWitness, extractStream(a, io, &rejected_input, private.path(), .{ .enrollment = transfer.destination }, .none));
            try std.testing.expectEqualSlices(u8, &receipt.footer_digest, &rejected_input.finished.?);
            const primary = try std.fs.path.join(scratch, &.{ private.path(), core.primary_lsm_checkpoint_directory_name });
            const archive = try frozen.installedPathAlloc(scratch, private.path(), binding.scope);
            for ([_][]const u8{ primary, archive }, [_]lsm.DirectoryKey{ transfer.destination.primary, transfer.destination.frozen.? }) |path, key| {
                const report = try local.storage_db_native_backup.verifyManagedPrimaryCheckpoint(a, io, path, key, std.math.maxInt(u64));
                defer a.free(report);
                try std.testing.expect(report.len != 0);
            }
            try std.testing.expectError(error.CorruptInput, local.storage_db_native_backup.verifyManagedPrimaryCheckpoint(a, io, primary, transfer.destination.frozen.?, std.math.maxInt(u64)));
            try std.testing.expect(!private.published and !private.sealed);
        }
        {
            var rejected = try preparation.beginStaging();
            defer rejected.deinit();
            try std.testing.expectError(error.InvalidSnapshot, receiver.prepare(a, io, output.written(), invalid, &preparation, &rejected, transfer, .none));
        }
        {
            var rejected = try preparation.beginStaging();
            defer rejected.deinit();
            var input = TestStream.init(output.written(), receipt.identity);
            input.reject_footer = true;
            try std.testing.expectError(error.InvalidSnapshotWitness, receiver.prepareStream(a, io, &input, expected, &preparation, &rejected, transfer, .none));
            try std.testing.expectEqualSlices(u8, &receipt.footer_digest, &input.finished.?);
            try std.testing.expect(!rejected.sealed and !rejected.published);
            // Do not adopt either tree until the outer stream and
            // materialization witness have been accepted.
            for ([_][]const u8{ "manifest.bin", checkpoint_format.managed_key_file, installed_origin_file_name, "change_journal" }) |file| {
                const path = try std.fs.path.join(scratch, &.{ rejected.path(), file });
                try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, path, .{}));
            }
            const path = try frozen.installedPathAlloc(scratch, rejected.path(), binding.scope);
            try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, path, .{}));
        }
        if (managed) {
            var rejected = try preparation.beginStaging();
            defer rejected.deinit();
            var wrong = transfer;
            wrong.source.?.frozen.?.provider = target_ring.provider();
            var input = TestStream.init(output.written(), receipt.identity);
            try std.testing.expectError(error.CorruptInput, receiver.prepareStream(a, io, &input, expected, &preparation, &rejected, wrong, .none));
            try std.testing.expect(input.finished == null);
        }
        var staged = try preparation.beginStaging();
        defer staged.deinit();
        invalid = expected;
        invalid.applied_index += 1;
        try std.testing.expectError(error.InvalidSnapshot, receiver.prepare(a, io, output.written(), invalid, &preparation, &staged, transfer, .none));
        invalid = expected;
        invalid.namespace[0] ^= 1;
        try std.testing.expectError(error.InvalidSnapshot, receiver.prepare(a, io, output.written(), invalid, &preparation, &staged, transfer, .none));
        if (managed) try std.testing.expectError(error.UnsupportedSnapshotFormat, receiver.prepare(a, io, output.written(), expected, &preparation, &staged, null, .none));
        {
            var input = TestStream.init(output.written(), receipt.identity);
            var verified = try receiver.prepareStream(a, io, &input, expected, &preparation, &staged, transfer, .none);
            defer verified.close();
            try std.testing.expectEqualSlices(u8, &receipt.footer_digest, &input.finished.?);
            const origin = (try loadInstalledOrigin(a, io, staged.path(), expected.group_id, expected.namespace, verified.root_incarnation)).?;
            try std.testing.expectEqualSlices(u8, &receipt.footer_digest, &origin.stream_digest);
            try std.testing.expectEqual(expected.applied_index, origin.through_index);
            try std.testing.expectEqual(expected.replicated_leann, origin.replicated_leann);
            try persistInstalledOriginForRecipient(a, io, staged.path(), receipt.identity, receipt.footer_digest, verified.root_incarnation, expected.replicated_leann);
            try std.testing.expectError(error.NativeBackupOriginMismatch, persistInstalledOriginForRecipient(a, io, staged.path(), receipt.identity, receipt.footer_digest, verified.root_incarnation, !expected.replicated_leann));
        }
        try staged.seal();
        var exclusive = try preparation.promote();
        defer exclusive.deinit();
        try std.testing.expectEqual(.durable, try staged.publish());
        read_opts.primary_backend.lsm.directory_key = transfer.destination.primary;
        read_opts.frozen_directory_key = transfer.destination.frozen;
        read_opts.change_journal_directory_key = transfer.destination.change_journal;
        read_opts.index_backends.leann_replication = expected.replicated_leann;
        if (mode == .enroll) {
            const journal_key = try std.fs.path.join(scratch, &.{ target_path, "change_journal", "directory.key" });
            try std.Io.Dir.cwd().access(io, journal_key, .{});
        }
    } else {
        try std.testing.expectEqualStrings(frozen_magic, output.written()[0..8]);
        try extract(a, io, output.written(), target_path, receipt.identity, .none);
    }
    {
        var restored = try DB.open(a, target_path, read_opts);
        defer restored.close();
        try adapter.verifySnapshot(&restored, receipt.identity);
        var unpaired = receipt.identity;
        unpaired.frozen_base = null;
        try std.testing.expectError(error.InvalidSnapshot, adapter.verifySnapshot(&restored, unpaired));
        var retained = try restored.openPublishedFrozenImage(binding, .none);
        defer retained.close();
        // The transported frozen cut has no writable history. Only the
        // repaired recipient primary owns a durable change journal.
        const installed = try frozen.installedPathAlloc(scratch, target_path, binding.scope);
        const absent = try std.fs.path.join(scratch, &.{ installed, "change_journal" });
        try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, absent, .{}));
        if (mode != .plaintext) {
            const marker = try std.fs.path.join(scratch, &.{ target_path, "change_journal", "wal.protection" });
            try std.Io.Dir.cwd().access(io, marker, .{});
        }
        const current = try restored.core.store.get(a, "snapshot-transfer-fixture");
        defer a.free(current);
        try std.testing.expectEqualStrings("current", current);
        const value = try retained.core.store.get(a, "snapshot-transfer-fixture");
        defer a.free(value);
        try std.testing.expectEqualStrings("historical", value);
    }
    if (mode != .plaintext) {
        try std.testing.expectError(error.LsmDirectoryKeyRequired, @import("native_snapshot_receiver.zig").beginPreparation(a, io, target_path, null));
        var old = read_opts;
        old.primary_backend.lsm.directory_key.?.provider = source_ring.provider();
        try std.testing.expectError(error.CorruptInput, DB.open(a, target_path, old));
        var follower_opts = opts;
        follower_opts.index_backends.leann_replication = read_opts.index_backends.leann_replication;
        follower_opts.primary_backend.lsm.directory_key = transfer.destination.primary;
        follower_opts.frozen_directory_key = transfer.destination.frozen;
        follower_opts.change_journal_directory_key = transfer.destination.change_journal;
        var follower = try DB.open(a, target_path, follower_opts);
        defer follower.close();
        try adapter.applyOrdered(&follower, .{ .timestamp_ns = 2, .writes = &.{.{ .key = "after", .value = "{}" }} }, .{ .term = 2, .index = 11 });
        try std.testing.expectEqual(@as(u64, 11), (try follower.orderedApplyReceipt()).?.index);
        var history = try follower.openPublishedFrozenImage(binding, .none);
        defer history.close();
        const added = (try follower.get(a, "after")) orelse return error.TestExpectedEqual;
        defer a.free(added);
        try std.testing.expectEqualStrings("{}", added);
        try std.testing.expect((try history.get(a, "after")) == null);
    }

    var bad = receipt.identity;
    bad.frozen_base.?.content[0] ^= 1;
    try std.testing.expectError(error.InvalidSnapshot, extract(a, io, output.written(), target_path, bad, .none));
}
