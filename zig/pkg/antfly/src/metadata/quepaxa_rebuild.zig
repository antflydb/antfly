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

//! Offline three-voter catalog replacement. No peer listener or background
//! application runs here. The caller isolates the two enrolled disks, a
//! new empty disk and a fresh transport generation for the entire group.
const std = @import("std");
const fs = @import("antfly_runtime_fs").fs_paths;
const wal = @import("../storage/wal_runtime.zig");
const qp = @import("quepaxa");
const runtime = @import("quepaxa_catalog_runtime.zig");
const catalog = @import("quepaxa_catalog.zig");
const Profile = @import("quepaxa_catalog_host.zig").Profile;
const storage = @import("storage/mod.zig");
const Host = runtime.Server(3).Host;
const Log = qp.ReplicaLog(3, wal.WAL);
const Genesis = @import("../quepaxa/genesis.zig").Genesis(Log);
const Allocator = std.mem.Allocator;
const Dir = std.Io.Dir;
const Generation = [32]u8;
const Plan = struct {
    prior: ?Generation = null,
    sources: [2]struct { node: u64, root: []const u8 },
};

fn generation(a: Allocator, io: std.Io, root: []const u8) !?Generation {
    const path = try std.fs.path.join(a, &.{ root, "quepaxa-generation.v1" });
    defer a.free(path);
    var buf: [33]u8 = undefined;
    const raw = Dir.cwd().readFile(io, path, &buf) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    if (raw.len != 32) return error.InvalidReplicaEnrollment;
    return raw[0..32].*;
}

fn publish(io: std.Io, dir: Dir, next: Generation) !void {
    const tmp = "quepaxa-generation.pending";
    {
        const f = try dir.createFile(io, tmp, .{ .truncate = true });
        defer f.close(io);
        try f.writePositionalAll(io, &next, 0);
        try f.sync(io);
    }
    try Dir.rename(dir, tmp, dir, "quepaxa-generation.v1", io);
    try fs.syncDirectoryHandlePortable(io, dir);
}

pub fn peerKey(a: Allocator, io: std.Io, root: []const u8, profile: Profile, key: [32]u8) ![32]u8 {
    if (!std.meta.eql(try generation(a, io, root), profile.voter_generation)) return error.WrongVoterGeneration;
    const next = profile.voter_generation orelse return key;
    if (profile.mode != .recover or !@import("antfly_local_sources").metadata_incarnation.isValid(next)) return error.InvalidReplicaEnrollment;
    var h = std.crypto.hash.Blake3.init(.{ .key = key });
    h.update("QuePaxa catalog voter replacement v1");
    h.update(&profile.incarnation);
    h.update(&next);
    var derived: [32]u8 = undefined;
    h.final(&derived);
    return derived;
}

fn present(io: std.Io, path: []const u8) !bool {
    Dir.cwd().access(io, path, .{}) catch |err| switch (err) {
        error.FileNotFound => return false,
        else => return err,
    };
    return true;
}

fn importProjection(a: Allocator, io: std.Io, stage: []const u8, donor: *Host, log: *Log, context: ?*anyopaque) !void {
    const file = try std.fs.path.join(a, &.{ stage, "snapshot.pending" });
    defer a.free(file);
    const scratch = try std.fs.path.join(a, &.{ stage, "projection.pending" });
    defer a.free(scratch);
    const target = try std.fs.path.join(a, &.{ stage, "metadata" });
    defer a.free(target);
    if (try present(io, target)) return;
    // These two names are private to an exclusively locked, unserved
    // replacement claim. Never clean anything in a survivor's directory.
    if (try present(io, scratch)) try Dir.cwd().deleteTree(io, scratch);
    if (try present(io, file)) try Dir.cwd().deleteFile(io, file);
    const receipt = try donor.store.exportHotStandbyCheckpoint(io, file);
    defer Dir.cwd().deleteFile(io, file) catch {};
    {
        const f = try Dir.cwd().openFile(io, file, .{});
        defer f.close(io);
        if (try f.length(io) != receipt.size_bytes) return error.WrongApplicationHistory;
        var buf: [64 * 1024]u8 = undefined;
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        var pos: u64 = 0;
        while (pos < receipt.size_bytes) {
            const chunk = buf[0..@min(buf.len, receipt.size_bytes - pos)];
            if (try f.readPositionalAll(io, chunk, pos) != chunk.len) return error.WrongApplicationHistory;
            hash.update(chunk);
            pos += chunk.len;
        }
        var sum: [32]u8 = undefined;
        hash.final(&sum);
        if (!std.meta.eql(sum, receipt.sha256)) return error.WrongApplicationHistory;
    }
    {
        var options: storage.ApplyStoreConfig = .{ .root_dir = scratch };
        if (@hasField(storage.ApplyStoreConfig, "context")) options.context = context;
        var fresh = try storage.ApplyStore.init(a, options);
        defer fresh.deinit();
        try fresh.importHotStandbyCheckpoint(io, file, receipt.size_bytes);
        const cursor = try catalog.verifiedAppliedIndex(log, &fresh, log.config.group);
        if (cursor != try donor.voter.catalog.appliedIndex(log.config.group)) return error.WrongApplicationHistory;
    }
    try Dir.rename(Dir.cwd(), scratch, Dir.cwd(), target, io);
    try fs.syncDirPortable(io, stage);
}

fn seed(a: Allocator, io: std.Io, stage: []const u8, node: u64, donor: *Host, anchor: qp.membership.Anchor, context: ?*anyopaque) !void {
    var config = donor.log.config;
    config.node = node;
    const parent = try Dir.cwd().openDir(io, std.fs.path.dirname(stage) orelse ".", .{});
    defer parent.close(io);
    var genesis = try Genesis.open(io, parent, std.fs.path.basename(stage), config, .provision);
    defer genesis.deinit();
    if (!genesis.pending) return;
    const path = try std.fmt.allocPrintSentinel(a, "{s}/wal", .{stage}, 0);
    defer a.free(path);
    var journal = try wal.WAL.open(path.ptr, wal.WalOptions{ .backend = .lsm });
    defer journal.close();
    var log = if (journal.lastLsn() == 0) try Log.create(a, &journal, config) else try Log.recover(a, &journal, config);
    defer log.deinit();
    try log.copyDecisions(a, &donor.log, anchor.index);
    try journal.sync(true);
    try importProjection(a, io, stage, donor, &log, context);
    try genesis.finishReplacement(&log, anchor);
}

pub fn rebuild(a: Allocator, io: std.Io, file: []const u8, profile: Profile, node: u64, peers: anytype, root: []const u8, key: [32]u8, context: ?*anyopaque) !void {
    const bytes = try Dir.cwd().readFileAlloc(io, file, a, .limited(16384));
    defer a.free(bytes);
    const parsed = try std.json.parseFromSlice(Plan, a, bytes, .{});
    defer parsed.deinit();
    const plan = parsed.value;
    const next = profile.voter_generation orelse return error.InvalidArguments;
    if (profile.mode != .recover or !@import("antfly_local_sources").metadata_incarnation.isValid(next) or std.meta.eql(plan.prior, profile.voter_generation) or peers.len != 3) return error.InvalidArguments;
    if (plan.sources[0].node >= plan.sources[1].node or node == plan.sources[0].node or node == plan.sources[1].node) return error.InvalidArguments;
    var survivors: [2]*Host = undefined;
    var locked: usize = 0;
    var locks: [2]std.Io.File = undefined;
    defer for (survivors[0..locked], locks[0..locked]) |host, lock| {
        host.deinit();
        lock.close(io);
    };
    for (plan.sources, 0..) |source, i| {
        const lock = try runtime.lockMetadataRoot(a, io, source.root, .quepaxa);
        errdefer lock.close(io);
        const current = try generation(a, io, source.root);
        if (!std.meta.eql(current, plan.prior) and !std.meta.eql(current, profile.voter_generation)) return error.WrongVoterGeneration;
        survivors[i] = try Host.open(a, io, profile, source.node, peers, source.root, key, context);
        locks[i] = lock;
        locked += 1;
    }
    const entropy: std.Random.IoSource = .{ .io = io };
    const anchor = try survivors[0].log.settleOfflinePair(a, &survivors[1].log, entropy.interface());
    const stage = try std.fmt.allocPrint(a, "{s}.staging-{s}", .{ root, next });
    defer a.free(stage);
    const published = try present(io, root);
    if (!published) try seed(a, io, stage, node, survivors[0], anchor, context) else if (!std.meta.eql(try generation(a, io, root), profile.voter_generation)) return error.ExistingReplicaLog;
    {
        const rebuilt = try Host.open(a, io, profile, node, peers, if (published) root else stage, key, context);
        defer rebuilt.deinit();
        if (rebuilt.log.committed != anchor.index or try rebuilt.log.readUpperBound() != anchor.index or !std.meta.eql(rebuilt.log.prefix_hash, anchor.hash)) return error.WrongApplicationHistory;
        while (try rebuilt.log.applyOne(a, &rebuilt.voter.catalog)) {}
        if (try rebuilt.voter.catalog.appliedIndex(profile.group) != anchor.index) return error.IncompleteHandoff;
        try rebuilt.store.requireMetadataIncarnation(profile.group, profile.incarnation);
        try publish(io, rebuilt.genesis.dir, next);
    }
    if (!published) try Dir.rename(Dir.cwd(), stage, Dir.cwd(), root, io);
    try fs.syncDirPortable(io, std.fs.path.dirname(root) orelse ".");
    // Retrying a crash between these publications uses the same cut.
    for (survivors) |host| try publish(io, host.genesis.dir, next);
    std.log.info("rebuilt catalog voter {d} through verified slot {d}", .{ node, anchor.index });
}
