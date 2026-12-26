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

//! Durable agent namespace selection for a distributed metadata host.
const std = @import("std");
const fs = @import("antfly_runtime_fs").fs_paths;
const jobs = @import("job_state.zig");
const incarnation = @import("antfly_local_sources").metadata_incarnation;

const Seal = [177]u8;

pub const Scope = struct {
    group: u64,
    incarnation: incarnation.MetadataClusterIncarnation,

    fn seal(self: Scope, metadata_group: u64) !Seal {
        if (self.group == 0 or !incarnation.isValid(self.incarnation)) return error.InvalidAgentPlacement;
        var id: [56]u8 = undefined;
        id[0..8].* = "AFAGPL01".*;
        std.mem.writeInt(u64, id[8..16], metadata_group, .big);
        std.mem.writeInt(u64, id[16..24], self.group, .big);
        id[24..56].* = self.incarnation;
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(&id, &digest, .{});
        var result: Seal = undefined;
        result[0..112].* = std.fmt.bytesToHex(id, .lower);
        result[112] = '-';
        result[113..177].* = std.fmt.bytesToHex(digest, .lower);
        return result;
    }
};

pub const Mount = struct {
    context: *anyopaque,
    identify: *const fn (*anyopaque) anyerror!Scope,
    resolve_source: *const fn (*anyopaque, @import("agent_placement_record.zig").Grant) anyerror!jobs.FencedAgentGroup,
    mode: Mode = .recover,

    pub fn resolve(self: Mount, grant: @import("agent_placement_record.zig").Grant) !jobs.FencedAgentGroup {
        return self.resolve_source(self.context, grant);
    }

    pub fn scope(self: Mount) !Scope {
        return self.identify(self.context);
    }
};
pub const Mode = enum { provision, recover };

pub const Paths = struct { root: []const u8, catalog: ?[]const u8, snapshots: []const u8 };
const marker = "antfly-agent-placement";
pub const staged_backup_marker = "antfly-agent-backup-staged";
pub const staged_backup_admission = "antfly-agent-backup-admission.v1";
pub const staged_backup_receipt = "antfly-agent-backup-stage.v1";
const signing = @import("antfly_local_sources").storage_db_root_signing_identity;
pub const AdmissionAuthority = signing.PqPublicKey;
pub const AdmissionSignature = signing.PqSignature;
pub const StageChallenge = [112]u8;
pub const StagedAdmission = [@sizeOf(AdmissionAuthority) + @sizeOf(AdmissionSignature)]u8;

pub fn readStageChallenge(io: std.Io, dir: std.Io.Dir) !StageChallenge {
    var buffer: [@sizeOf(StageChallenge) + 1]u8 = undefined;
    const bytes = try dir.readFile(io, staged_backup_receipt, &buffer);
    if (bytes.len != @sizeOf(StageChallenge) or !std.mem.eql(u8, bytes[0..8], "AFAGADM2"))
        return error.InvalidAgentBackupAdmission;
    return bytes[0..@sizeOf(StageChallenge)].*;
}

pub fn verifyStagedAdmission(challenge: StageChallenge, admission: StagedAdmission) !void {
    const proof = @import("detached_proof.zig").Family.agent_backup_admission;
    const n = @sizeOf(AdmissionAuthority);
    proof.verifyPinned(challenge[80..112].*, admission[0..n], &challenge, admission[n..]) catch return error.InvalidAgentBackupAdmission;
}

/// Raft may create an ordinary root. An independent placement can only win
/// the same directory name by publishing an already sealed, fresh root.
pub fn open(a: std.mem.Allocator, io: std.Io, paths: Paths, metadata_group: u64, scope: ?Scope, mode: Mode) !void {
    return openObserved(a, io, paths, metadata_group, scope, mode, null);
}

pub const Cut = enum { prepared, published };

pub fn openObserved(a: std.mem.Allocator, io: std.Io, paths: Paths, metadata_group: u64, scope: ?Scope, mode: Mode, observer: anytype) !void {
    const expected = if (scope) |id| try id.seal(metadata_group) else null;
    if (!try inspect(io, paths.root, expected)) {
        if (expected == null) {
            try fs.createDirPathPortable(io, paths.root);
            // A concurrent provisioner can publish just before mkdir.
            if (!try inspect(io, paths.root, null)) return error.MissingAgentPlacement;
            return;
        }
        if (mode == .recover) return error.MissingAgentPlacement;
        publish(io, paths, &expected.?, observer) catch |err| {
            // Another opener may win at any point, including while we check
            // the catalog, open the staging directory, or publish its name.
            if (!try inspect(io, paths.root, expected)) return err;
        };
    }
    if (expected != null) try syncParents(a, io, paths.root);
}

fn publish(io: std.Io, paths: Paths, seal: *const Seal, observer: anytype) !void {
    try requireFreshStorage(io, paths);
    const parent_path = std.fs.path.dirname(paths.root) orelse ".";
    try fs.createDirPathPortable(io, parent_path);
    const parent = try std.Io.Dir.cwd().openDir(io, parent_path, .{});
    defer parent.close(io);
    const name = std.fs.path.basename(paths.root);
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update(name);
    hash.update(seal);
    const staging = ".antfly-agent-setup-" ++ std.fmt.bytesToHex(hash.finalResult(), .lower);
    // All preparations of this exact placement converge on one private
    // directory. A killed installer leaves a resumable, unserved candidate.
    try ensureDir(io, parent, staging);
    const dir = try parent.openDir(io, staging, .{ .iterate = true, .follow_symlinks = false });
    defer dir.close(io);
    var entries = dir.iterate();
    while (try entries.next(io)) |entry| {
        if (entry.kind != .directory or !std.mem.eql(u8, entry.name, marker)) return error.AgentPlacementStorageOccupied;
    }
    try publishSeal(io, dir, seal);
    if (@TypeOf(observer) != @TypeOf(null)) try observer.hit(Cut.prepared);
    try std.Io.Dir.renamePreserve(parent, staging, parent, name, io);
    if (@TypeOf(observer) != @TypeOf(null)) try observer.hit(Cut.published);
}

/// Prepare the ordinary placement proof while the admission guard remains
/// closed. The offline backup coordinator publishes authorization last.
pub fn publishStagedPlacement(io: std.Io, dir: std.Io.Dir, metadata_group: u64, scope: Scope) !void {
    try dir.access(io, staged_backup_marker, .{});
    try publishSeal(io, dir, &try scope.seal(metadata_group));
}

fn publishSeal(io: std.Io, dir: std.Io.Dir, seal: *const Seal) !void {
    try ensureDir(io, dir, marker);
    const proof = try dir.openDir(io, marker, .{ .iterate = true, .follow_symlinks = false });
    defer proof.close(io);
    if (proof.createFile(io, seal, .{ .exclusive = true })) |file| {
        file.close(io);
    } else |err| switch (err) {
        error.PathAlreadyExists => {},
        else => return err,
    }
    try verifySeal(io, proof, seal);
    // A killed preparer can leave a visible file before its first fsync.
    const file = try proof.openFile(io, seal, .{ .mode = .read_write, .follow_symlinks = false });
    defer file.close(io);
    try file.sync(io);
    try fs.syncDirectoryHandlePortable(io, proof);
    try fs.syncDirectoryHandlePortable(io, dir);
}

fn ensureDir(io: std.Io, parent: std.Io.Dir, name: []const u8) !void {
    parent.createDir(io, name, .default_dir) catch |err| switch (err) {
        error.PathAlreadyExists => {},
        else => return err,
    };
}

fn inspect(io: std.Io, path: []const u8, expected: ?Seal) !bool {
    const dir = std.Io.Dir.cwd().openDir(io, path, .{}) catch |err| switch (err) {
        error.FileNotFound => return false,
        else => return err,
    };
    defer dir.close(io);
    if (dir.statFile(io, staged_backup_marker, .{ .follow_symlinks = false })) |_| {
        var buffer: [@sizeOf(StagedAdmission) + 1]u8 = undefined;
        const admission = dir.readFile(io, staged_backup_admission, &buffer) catch |err| switch (err) {
            error.FileNotFound => return error.AgentBackupAwaitingAdmission,
            else => return err,
        };
        if (admission.len != @sizeOf(StagedAdmission)) return error.InvalidAgentBackupAdmission;
        try verifyStagedAdmission(try readStageChallenge(io, dir), admission[0..@sizeOf(StagedAdmission)].*);
    } else |err| if (err != error.FileNotFound) return err;
    const stat = dir.statFile(io, marker, .{ .follow_symlinks = false }) catch |err| switch (err) {
        error.FileNotFound => return if (expected == null) true else error.MissingAgentPlacement,
        else => return err,
    };
    if (stat.kind != .directory) return error.InvalidAgentPlacement;
    const seal = expected orelse return error.AgentPlacementMismatch;
    const proof = try dir.openDir(io, marker, .{ .iterate = true, .follow_symlinks = false });
    defer proof.close(io);
    try verifySeal(io, proof, &seal);
    return true;
}

fn verifySeal(io: std.Io, proof: std.Io.Dir, seal: *const Seal) !void {
    var entries = proof.iterate();
    const entry = try entries.next(io) orelse return error.InvalidAgentPlacement;
    if (entry.kind != .file) return error.InvalidAgentPlacement;
    if (!std.mem.eql(u8, entry.name, seal)) return error.AgentPlacementMismatch;
    if ((try proof.statFile(io, seal, .{ .follow_symlinks = false })).size != 0 or try entries.next(io) != null) return error.InvalidAgentPlacement;
}

fn requireFreshStorage(io: std.Io, paths: Paths) !void {
    const cwd = std.Io.Dir.cwd();
    if (paths.catalog) |path| {
        if (cwd.statFile(io, path, .{ .follow_symlinks = false })) |_| return error.AgentPlacementStorageOccupied else |err| switch (err) {
            error.FileNotFound => {},
            else => return err,
        }
    }
    const snapshots = cwd.openDir(io, paths.snapshots, .{ .iterate = true }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer snapshots.close(io);
    var it = snapshots.iterate();
    if (try it.next(io) != null) return error.AgentPlacementStorageOccupied;
}

fn syncParents(a: std.mem.Allocator, io: std.Io, root: []const u8) !void {
    // A visible rename can precede its parent's fsync, including after a
    // process crash. Settle all ancestors of a possibly newly created path.
    const absolute = try std.Io.Dir.cwd().realPathFileAlloc(io, root, a);
    defer a.free(absolute);
    var path: []const u8 = absolute;
    while (std.fs.path.dirname(path)) |parent| {
        try fs.syncDirPortable(io, parent);
        if (parent.len == path.len) break;
        path = parent;
    }
}
