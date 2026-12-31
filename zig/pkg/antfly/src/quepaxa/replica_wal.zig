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

//! Open the persistent QuePaxa consensus journal through the storage owner.
const std = @import("std");
const protection = @import("../storage/replica_protection.zig");
const wal = @import("../storage/wal_runtime.zig");
const voter_wal = @import("voter_wal.zig");

fn journalKeyring() !?[]const u8 {
    return wal.keyringPath("ANTFLY_QUEPAXA_WAL_KEYRING");
}

pub fn open(io: std.Io, path: [*:0]const u8, config: anytype, pending: bool) !wal.WAL {
    return openWithPolicy(io, path, config, .wal, if (pending) .provision else .recover, try journalKeyring());
}

/// A new selector candidate always has a fresh private WAL. Keep the
/// directory open across provisioning, including when the storage owner
/// accepts only a path, and pin exactly the enrollment it installed.
pub fn openStaged(io: std.Io, dir: std.Io.Dir, path: [*:0]const u8, config: anytype, pin: *voter_wal.JournalPin) !wal.WAL {
    const keyring = try journalKeyring();
    try dir.createDir(io, voter_wal.wal_name, .default_dir);
    const journal = try dir.openDir(io, voter_wal.wal_name, .{ .follow_symlinks = false });
    defer journal.close(io);
    const named = try std.Io.Dir.cwd().statFile(io, std.mem.span(path), .{ .follow_symlinks = false });
    if (named.kind != .directory or named.inode != (try journal.stat(io)).inode) return error.SourceFileChanged;
    var writer = try openWithPolicy(io, path, config, .wal, .provision, keyring);
    errdefer writer.close();
    pin.* = try voter_wal.JournalPin.capture(io, journal, keyring != null);
    try pin.requireCurrent(io, dir);
    return writer;
}

pub fn createArchive(io: std.Io, path: [*:0]const u8, config: anytype) !wal.WAL {
    return openWithPolicy(io, path, config, .history, .provision, try journalKeyring());
}

pub fn readRetained(io: std.Io, path: [*:0]const u8, config: anytype, comptime purpose: protection.QuePaxa.Role) !wal.WAL {
    // Archives and retired predecessors created before enrollment are
    // immutable legacy roots. A protected WAL is opened with its own scope.
    if (!try protection.Journal.isEnrolled(io, std.mem.span(path), .retained))
        return wal.WAL.open(path, journalOptions(purpose, .retained));
    return openWithPolicy(io, path, config, purpose, .retained, try journalKeyring());
}

pub fn bindJournal(options: anytype, buffer: *protection.OwnerBuffer, config: anytype, comptime purpose: protection.QuePaxa.Role, keyring: []const u8, access: protection.Access) !void {
    const journal = try protection.Journal.forQuePaxa(config, purpose);
    try journal.bind(options, buffer, keyring, access);
}

fn journalOptions(comptime purpose: protection.QuePaxa.Role, access: protection.Access) wal.WalOptions {
    // Sealed history has a separate lifecycle. Keep its usual compression.
    var options: wal.WalOptions = switch (purpose) {
        .wal => wal.replica_options,
        .history => .{ .backend = .lsm },
        .metadata => @compileError("a projection cannot own a journal"),
    };
    options.read_only = access == .retained;
    return options;
}

fn openWithPolicy(io: std.Io, path: [*:0]const u8, config: anytype, comptime purpose: protection.QuePaxa.Role, access: protection.Access, keyring: ?[]const u8) !wal.WAL {
    var buffer: protection.OwnerBuffer = undefined;
    var options = journalOptions(purpose, access);
    if (keyring) |keyring_path| {
        try bindJournal(&options, &buffer, config, purpose, keyring_path, access);
    } else if (access == .retained) return error.LsmDirectoryKeyRequired;
    if (access != .retained) _ = try protection.Journal.inspectWriter(io, std.mem.span(path), &options);
    return wal.WAL.open(path, options);
}

pub fn directoryOwner(buffer: []u8, comptime purpose: protection.QuePaxa.Role, config: anytype) ![]const u8 {
    return (try protection.QuePaxa.fromConfig(config)).encode(buffer, purpose);
}

pub const implementation_tests = if (@import("builtin").is_test and @hasField(wal.WAL, "store_owner")) struct {
    test "QuePaxa voter WAL flushes raw blocks and sealed history keeps compression" {
        const a = std.testing.allocator;
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const payload = try a.alloc(u8, 64 * 1024);
        defer a.free(payload);
        @memset(payload, 'x');
        inline for (.{ protection.QuePaxa.Role.wal, protection.QuePaxa.Role.history }) |purpose| {
            const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/{s}", .{ tmp.sub_path, @tagName(purpose) }, 0);
            defer a.free(path);
            const options = journalOptions(purpose, .provision);
            try std.testing.expect(!options.no_sync and !options.read_only);
            try std.testing.expectEqual(purpose == .wal, options.disable_compression);
            try std.testing.expectEqual(options.disable_compression, journalOptions(purpose, .recover).disable_compression);
            {
                var writer = try wal.WAL.open(path.ptr, options);
                defer writer.close();
                try std.testing.expectEqual(@as(u64, 1), try writer.appendSynced(payload));
                try writer.checkpointLsmWalAfterDurableBoundary();
                const stats = writer.store_owner.lsm.backend.snapshotWriteStats();
                if (purpose == .wal) {
                    try std.testing.expect(stats.table_file_raw_blocks > 0);
                    try std.testing.expectEqual(@as(u64, 0), stats.table_file_compressed_blocks);
                } else try std.testing.expect(stats.table_file_compressed_blocks > 0);
            }
            const retained = journalOptions(purpose, .retained);
            try std.testing.expect(retained.read_only);
            var reader = try wal.WAL.open(path.ptr, retained);
            defer reader.close();
            const entry = (try reader.readAt(a, 1)).?;
            defer a.free(entry.data);
            try std.testing.expectEqualSlices(u8, payload, entry.data);
        }
    }
} else struct {};
