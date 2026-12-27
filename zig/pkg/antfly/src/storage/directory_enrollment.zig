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

//! Offline enrollment for physically pinned LSM generations.
const std = @import("std");
const local = @import("antfly_local_sources");
const lsm = local.storage_lsm_backend;
const lifecycle = local.storage_db_generation_lifecycle;

pub fn hasEnvelope(io: std.Io, path: []const u8) !bool {
    const dir = try std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
    defer dir.close(io);
    const stat = dir.statFile(io, "directory.key", .{ .follow_symlinks = false }) catch |err| switch (err) {
        error.FileNotFound => return false,
        else => return err,
    };
    if (stat.kind != .file) return error.InvalidNativeCheckpoint;
    return true;
}

pub fn enroll(a: std.mem.Allocator, io: std.Io, path: []const u8, transition: *lifecycle.ExclusiveTransition, key: lsm.DirectoryKey, namespaces: []const ?[]const u8) !void {
    if (namespaces.len == 0) return error.InvalidConfiguration;
    var stage = try transition.beginStaging();
    defer stage.deinit();
    {
        var source = try lsm.Backend.open(a, path, .{ .backend = .{ .create_if_missing = false } });
        defer source.close();
        var pin = try source.pinNativeCheckpoint();
        defer pin.deinit();
        const dir = try std.Io.Dir.cwd().openDir(io, stage.path(), .{ .iterate = true, .follow_symlinks = false });
        defer dir.close(io);
        try local.storage_db_native_backup.enrollPinnedPrimary(a, io, &pin, dir, key, .none);
        // The authenticated checkpoint admits initialization of the empty
        // protected WAL. Recover both logical views before exchanging roots.
        var target = try lsm.Backend.open(a, stage.path(), .{ .directory_key = key });
        defer target.close();
        for (namespaces) |name| try verifyRecords(a, &source, &target, name);
    }
    if (try stage.publish() != .durable) return error.DurabilityOutcomeUnknown;
    try transition.reconcilePublished();
}

pub fn verifyRecords(a: std.mem.Allocator, source: *lsm.Backend, target: *lsm.Backend, name: ?[]const u8) !void {
    return verifyRecordsObserved(a, source, target, name, null);
}

/// Feed the exact compared bytes to an optional domain validator before
/// publication. Avoid a second pass over a stopped store.
pub fn verifyRecordsObserved(a: std.mem.Allocator, source: *lsm.Backend, target: *lsm.Backend, name: ?[]const u8, observer: anytype) !void {
    var source_store = try source.runtimeStore(a, .{ .name = name });
    defer source_store.deinit();
    var target_store = try target.runtimeStore(a, .{ .name = name });
    defer target_store.deinit();
    var source_txn = try source_store.beginRead();
    defer source_txn.abort();
    var target_txn = try target_store.beginRead();
    defer target_txn.abort();
    var left = try source_txn.openCursor();
    defer left.close();
    var right = try target_txn.openCursor();
    defer right.close();
    var from = try left.first();
    var to = try right.first();
    while (from) |record| {
        const candidate = to orelse return error.MetadataMigrationStateChanged;
        if (!std.mem.eql(u8, record.key, candidate.key) or !std.mem.eql(u8, record.value, candidate.value))
            return error.MetadataMigrationStateChanged;
        if (comptime @TypeOf(observer) != @TypeOf(null))
            try observer.observe(name, candidate.key, candidate.value);
        from = try left.next();
        to = try right.next();
    }
    if (to != null) return error.MetadataMigrationStateChanged;
}
