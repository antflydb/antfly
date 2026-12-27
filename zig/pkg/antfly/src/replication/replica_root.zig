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

//! Shared on-disk exclusion between Raft and QuePaxa replica owners.
const std = @import("std");
const fs = @import("antfly_runtime_fs").fs_paths;

pub const claim_prefix = "quepaxa-genesis-v1-";
pub const ready_name = "quepaxa-serving.v1";
pub const lock_name = "quepaxa-replica.lock";
pub const metadata_migration_pending = "quepaxa-metadata-encryption-pending.v1";

pub fn lockReplica(io: std.Io, dir: std.Io.Dir) !std.Io.File {
    return dir.createFile(io, lock_name, .{ .truncate = false, .lock = .exclusive, .lock_nonblocking = true }) catch |err| switch (err) {
        error.WouldBlock => error.ReplicaAlreadyOpen,
        else => err,
    };
}

/// Raft shares the genesis lock so it cannot open a replica while QuePaxa
/// is enrolling it. Refuse an enrolled root before creating Raft files.
pub fn lockRaftRoot(io: std.Io, root: []const u8) !std.Io.File {
    try fs.createDirPathPortable(io, root);
    const dir = try std.Io.Dir.cwd().openDir(io, root, .{ .iterate = true });
    defer dir.close(io);
    const lock = try lockReplica(io, dir);
    errdefer lock.close(io);
    if (try hasEnrollment(io, dir)) return error.QuePaxaReplicaRoot;
    return lock;
}

/// Detect a claimed or serving QuePaxa directory without interpreting its WAL.
pub fn hasEnrollment(io: std.Io, dir: std.Io.Dir) !bool {
    var entries = dir.iterate();
    while (try entries.next(io)) |entry| {
        if (std.mem.startsWith(u8, entry.name, claim_prefix) or std.mem.eql(u8, entry.name, ready_name)) return true;
    }
    return false;
}
