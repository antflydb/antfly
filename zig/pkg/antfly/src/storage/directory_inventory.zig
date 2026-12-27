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

//! Common retained inventory for encrypted primary directories with a WAL.
const std = @import("std");
const files = @import("antfly_local_sources").common_backup_files;

pub fn field(report: std.json.Value, name: []const u8) ![]const u8 {
    const value = report.object.get(name) orelse return error.InvalidDirectoryKeyEnvelope;
    return value.string;
}

pub const RetainedCopy = struct {
    ref: []const u8,
    format: []const u8 = "directory_key",
    path: []const u8,
    owner: []const u8,
    sha256: []const u8,
    envelope: ?[]const u8 = null,
    envelope_sha256: ?[]const u8 = null,
    kind: ?[]const u8 = null,
    manifest_id: ?u64 = null,
    sequence: ?u64 = null,
};

pub fn appendInventory(out: std.mem.Allocator, io: std.Io, copies: *std.ArrayList(RetainedCopy), store: []const u8, keyring: []const u8, name: []const u8, owner: []const u8, receipt: std.json.Value) !void {
    const envelope = RetainedCopy{
        .ref = name,
        .path = try std.fs.path.join(out, &.{ store, "directory.key" }),
        .owner = owner,
        .sha256 = try field(receipt, "sha256"),
    };
    try copies.append(out, envelope);
    const controls = [_]struct { name: []const u8, kind: files.DirectoryManifestArtifact.Kind, required: bool = false }{
        .{ .name = "wal.protection", .kind = .wal_protection, .required = true },
        .{ .name = "wal/index", .kind = .wal_current, .required = true },
        .{ .name = "wal/checkpoint.index", .kind = .wal_checkpoint },
        .{ .name = "wal/replay.index", .kind = .wal_replay },
    };
    for (controls) |control| {
        const path = try std.fs.path.join(out, &.{ store, control.name });
        const info = std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => if (!control.required) continue else return err,
            else => return err,
        };
        if (info.kind != .file) return error.InvalidNativeCheckpoint;
        const json = try files.verifyDirectoryManifestArtifact(out, io, .{
            .path = path,
            .envelope = envelope.path,
            .owner = envelope.owner,
            .keyring = keyring,
            .kind = control.kind,
            .manifest_id = 0,
            .sequence = 0,
        }, 1024);
        const report = try std.json.parseFromSliceLeaky(std.json.Value, out, json, .{});
        if (!std.mem.eql(u8, try field(report, "envelope_sha256"), envelope.sha256)) return error.LsmDirectoryKeyChanged;
        try copies.append(out, .{
            .ref = try std.fmt.allocPrint(out, "{s}/{s}", .{ envelope.ref, control.name }),
            .format = "directory_manifest_artifact",
            .path = path,
            .owner = envelope.owner,
            .sha256 = try field(report, "sha256"),
            .envelope = envelope.path,
            .envelope_sha256 = envelope.sha256,
            .kind = @tagName(control.kind),
            .manifest_id = 0,
            .sequence = 0,
        });
    }
}
