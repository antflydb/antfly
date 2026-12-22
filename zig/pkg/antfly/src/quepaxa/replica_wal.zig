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

pub fn open(path: [*:0]const u8, config: anytype, pending: bool) !wal.WAL {
    return openWithPolicy(path, config, .wal, if (pending) .provision else .recover);
}

pub fn createArchive(path: [*:0]const u8, config: anytype) !wal.WAL {
    return openWithPolicy(path, config, .history, .provision);
}

pub fn readRetained(io: std.Io, path: [*:0]const u8, config: anytype, comptime purpose: protection.QuePaxa.Role) !wal.WAL {
    const dir = try std.Io.Dir.cwd().openDir(io, std.mem.span(path), .{ .follow_symlinks = false });
    defer dir.close(io);
    // Archives and retired predecessors created before enrollment are
    // immutable legacy roots. A protected WAL is opened with its own scope.
    dir.access(io, "wal.protection", .{}) catch |err| switch (err) {
        error.FileNotFound => return wal.WAL.open(path, wal.WalOptions{ .backend = .lsm, .read_only = true }),
        else => return err,
    };
    return openWithPolicy(path, config, purpose, .retained);
}

pub fn bindJournal(options: *wal.WalOptions, buffer: *protection.OwnerBuffer, config: anytype, comptime purpose: protection.QuePaxa.Role, keyring: []const u8, access: protection.Access) !void {
    const identity = try protection.QuePaxa.fromConfig(config);
    const journal: protection.Journal = switch (purpose) {
        .wal => .{ .quepaxa = identity },
        .history => .{ .history = identity },
        .metadata => @compileError("a projection cannot own a journal"),
    };
    try journal.bind(options, buffer, keyring, access);
}

fn openWithPolicy(path: [*:0]const u8, config: anytype, comptime purpose: protection.QuePaxa.Role, access: protection.Access) !wal.WAL {
    var buffer: protection.OwnerBuffer = undefined;
    var options: wal.WalOptions = .{ .backend = .lsm, .read_only = access == .retained };
    if (try wal.keyringPath("ANTFLY_QUEPAXA_WAL_KEYRING")) |keyring_path|
        try bindJournal(&options, &buffer, config, purpose, keyring_path, access);
    return wal.WAL.open(path, options);
}

pub fn directoryOwner(buffer: []u8, comptime purpose: protection.QuePaxa.Role, config: anytype) ![]const u8 {
    return (try protection.QuePaxa.fromConfig(config)).encode(buffer, purpose);
}
