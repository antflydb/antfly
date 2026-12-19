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

//! Offline recovery of the public enrollment rows of one authenticated
//! metadata checkpoint. The caller's independent digest is the authority.
//! Never infer enrollment from a current reporter or a supplied signing key.
const std = @import("std");
const checkpoint = @import("../storage/hot_standby/metadata_effects.zig");
const enrollment = @import("store_root_enrollment.zig");
const hybrid = @import("hybrid_proof.zig");
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const Sha256 = std.crypto.hash.sha2.Sha256;
const magic = "AFVER001";
const invalid = error.InvalidVerifierArchive;

pub const Report = struct {
    version: u8 = 1,
    checkpoint_sha256: [64]u8,
    output_sha256: [64]u8,
    size_bytes: u64,
    enrollments: u64 = 0,
    pq_verifiers: u64 = 0,
    restored_rows: u64 = 0,
};

// Enrollment addresses are shorter than 128 bytes. A longer application
// key can be compared with any enrollment using just this prefix.
const Row = struct {
    header: [12]u8,
    prefix: [128]u8,
    key_len: u32,
    value_len: u64,

    fn read(reader: *std.Io.Reader) !?Row {
        var row: Row = undefined;
        const n = try reader.readSliceShort(&row.header);
        if (n == 0) return null;
        if (n != row.header.len) return invalid;
        row.key_len = std.mem.readInt(u32, row.header[0..4], .little);
        row.value_len = std.mem.readInt(u64, row.header[4..12], .little);
        if (row.key_len == 0 or row.key_len +| row.value_len > checkpoint.max_row_bytes) return invalid;
        try reader.readSliceAll(row.prefix[0..@min(row.prefix.len, row.key_len)]);
        return row;
    }

    fn key(self: *const Row) []const u8 {
        return self.prefix[0..@min(self.key_len, self.prefix.len)];
    }

    fn parent(self: *const Row) ?[]const u8 {
        const address = self.key();
        if (self.key_len != address.len) return null;
        const root = enrollment.recordParent(address) orelse return null;
        // Irreversible activation markers and all other policy state must
        // survive in the input checkpoint itself.
        if (root.len == address.len or std.mem.eql(u8, address[root.len..], enrollment.pq_key_suffix)) return root;
        return null;
    }
};

const PublicRows = struct {
    previous: [128]u8 = undefined,
    len: usize = 0,
    pending: ?[32]u8 = null,
    value: [4096]u8 = undefined,

    fn consume(self: *PublicRows, a: std.mem.Allocator, input: *std.Io.Reader, row: *const Row, report: *Report) ![]const u8 {
        const parent = row.parent() orelse return invalid;
        if (row.value_len > self.value.len or !std.mem.lessThan(u8, self.previous[0..self.len], row.key())) return invalid;
        const bytes = self.value[0..@intCast(row.value_len)];
        try input.readSliceAll(bytes);
        if (parent.len == row.key_len) {
            if (self.pending != null) return invalid;
            var parsed = try std.json.parseFromSlice(enrollment.Identity, a, bytes, .{});
            defer parsed.deinit();
            const id = parsed.value;
            try id.validate();
            const group = try std.fmt.parseInt(u64, parent["metadata:".len..][0..16], 16);
            var buf: [128]u8 = undefined;
            if (!std.mem.eql(u8, parent, try enrollment.key(&buf, group, id.store_id, id.root_incarnation))) return invalid;
            self.pending = id.pq_key_id;
            report.enrollments += 1;
        } else {
            if (!std.mem.eql(u8, parent, self.previous[0..self.len])) return invalid;
            _ = try hybrid.enrolledKey(self.pending orelse return invalid, bytes);
            self.pending = null;
            report.pq_verifiers += 1;
        }
        self.len = row.key_len;
        @memcpy(self.previous[0..self.len], row.key());
        return bytes;
    }
};

fn transform(a: std.mem.Allocator, input: *std.Io.Reader, archive: ?*std.Io.Reader, writer: anytype, expected: [32]u8) !Report {
    var report = Report{ .checkpoint_sha256 = std.fmt.bytesToHex(expected, .lower), .output_sha256 = undefined, .size_bytes = 0 };
    var hash = Sha256.init(.{});
    const header = (try input.takeArray(8)).*;
    _ = try checkpoint.ProofPolicies.fromCheckpoint(&header);
    if (archive) |source| {
        if (!std.mem.eql(u8, try source.takeArray(8), magic) or !std.mem.eql(u8, try source.takeArray(32), &expected)) return invalid;
        try writer.write(&header);
    } else {
        hash.update(&header);
        try writer.write(magic);
        try writer.write(&expected);
    }
    var public: PublicRows = .{};
    var buffer: [64 * 1024]u8 = undefined;
    defer std.crypto.secureZero(u8, &buffer);
    var current = try Row.read(input);
    var saved = if (archive) |source| try Row.read(source) else null;
    while (current != null or saved != null) {
        if (saved) |*record| {
            const order = if (current) |*row| std.mem.order(u8, record.key(), row.key()) else .lt;
            if (order != .gt) {
                const value = try public.consume(a, archive.?, record, &report);
                if (order == .eq) {
                    if (current.?.value_len != value.len) return invalid;
                    try input.readSliceAll(buffer[0..value.len]);
                    if (!std.mem.eql(u8, buffer[0..value.len], value)) return invalid;
                    current = try Row.read(input);
                } else report.restored_rows += 1;
                try writer.write(&record.header);
                try writer.write(record.key());
                try writer.write(value);
                saved = try Row.read(archive.?);
                continue;
            }
        }
        const row = &current.?;
        if (archive == null) {
            hash.update(&row.header);
            hash.update(row.key());
        } else {
            if (row.parent() != null) return invalid;
            try writer.write(&row.header);
            try writer.write(row.key());
        }
        if (row.parent() != null) {
            const value = try public.consume(a, input, row, &report);
            hash.update(value);
            try writer.write(&row.header);
            try writer.write(row.key());
            try writer.write(value);
        } else {
            var left = row.value_len + row.key_len - row.key().len;
            while (left != 0) {
                const chunk = buffer[0..@min(buffer.len, left)];
                try input.readSliceAll(chunk);
                if (archive == null) hash.update(chunk) else try writer.write(chunk);
                left -= chunk.len;
            }
        }
        current = try Row.read(input);
    }
    if (public.pending != null or report.enrollments == 0) return invalid;
    const output = try writer.finish();
    const actual = if (archive == null) hash.finalResult() else output.sha256;
    if (!std.mem.eql(u8, &actual, &expected)) return error.CheckpointDigestMismatch;
    report.output_sha256 = std.fmt.bytesToHex(output.sha256, .lower);
    report.size_bytes = output.size_bytes;
    return report;
}

// Exercise the restore merge without staging a second plaintext copy.
const DigestWriter = struct {
    hash: Sha256 = .init(.{}),
    size: u64 = 0,

    fn write(self: *@This(), bytes: []const u8) !void {
        self.size = try std.math.add(u64, self.size, bytes.len);
        self.hash.update(bytes);
    }

    fn finish(self: *@This()) !checkpoint.CheckpointArtifact {
        return .{ .size_bytes = self.size, .sha256 = self.hash.finalResult() };
    }
};

pub fn verify(a: std.mem.Allocator, io: std.Io, path: []const u8, sidecar: []const u8, expected: [32]u8) !Report {
    var writer: DigestWriter = .{};
    defer std.crypto.secureZero(u8, std.mem.asBytes(&writer));
    return process(a, io, path, sidecar, &writer, expected);
}

fn process(a: std.mem.Allocator, io: std.Io, path: []const u8, sidecar: ?[]const u8, writer: anytype, expected: [32]u8) !Report {
    const dir = std.Io.Dir.cwd();
    const file = try dir.openFile(io, path, .{});
    defer file.close(io);
    const archive = if (sidecar) |name| try dir.openFile(io, name, .{}) else null;
    defer if (archive) |source| source.close(io);
    var buf: [64 * 1024]u8 = undefined;
    defer std.crypto.secureZero(u8, &buf);
    var archive_buf: [8192]u8 = undefined;
    defer std.crypto.secureZero(u8, &archive_buf);
    var reader = file.reader(io, &buf);
    var saved = if (archive) |source| source.reader(io, &archive_buf) else null;
    return transform(a, &reader.interface, if (saved) |*src| &src.interface else null, writer, expected);
}

pub fn run(a: std.mem.Allocator, io: std.Io, path: []const u8, sidecar: ?[]const u8, output: []const u8, expected: [32]u8) !Report {
    const dir = std.Io.Dir.cwd();
    var nonce: [16]u8 = undefined;
    try io.randomSecure(&nonce);
    const tmp = try std.fmt.allocPrint(a, "{s}.partial-{x}", .{ output, nonce });
    defer a.free(tmp);
    const destination = try dir.createFile(io, tmp, .{ .exclusive = true, .permissions = .fromMode(0o600) });
    errdefer dir.deleteFile(io, tmp) catch {};
    const report = blk: {
        defer destination.close(io);
        var writer: checkpoint.CheckpointWriter = .{ .file = destination, .io = io };
        defer std.crypto.secureZero(u8, &writer.buffer);
        break :blk try process(a, io, path, sidecar, &writer, expected);
    };
    try std.Io.Dir.renamePreserve(dir, tmp, dir, output, io);
    try fs_paths.syncDirPortable(io, std.fs.path.dirname(output) orelse ".");
    return report;
}
