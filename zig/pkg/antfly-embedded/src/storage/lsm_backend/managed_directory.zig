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

//! Enrollment runs under the directory writer lease. Only the authenticated
//! envelope and derived scope survive open. Steady-state reads and writes
//! never need the provider.
const std = @import("std");
const envelope = @import("../../common/directory_key.zig");
const record = @import("../../common/secret_record.zig");
const Protection = @import("wal_cipher.zig").Protection;
const Storage = @import("storage_io.zig").Storage;
const Allocator = std.mem.Allocator;

fn isPrivateTemp(name: []const u8) bool {
    const target = @import("storage_io.zig").atomicSiblingTarget(name) orelse return false;
    return std.mem.eql(u8, target, envelope.basename);
}

fn requireFreshRoot(storage: Storage, a: Allocator, root: []const u8) !void {
    const files = try storage.listFileNamesAlloc(a, root);
    defer Storage.freeFileNames(a, files);
    for (files) |name| {
        if (!std.mem.eql(u8, name, "writer.lock") and !std.mem.eql(u8, name, "wal.lock") and !isPrivateTemp(name))
            return error.LsmDirectoryKeyMissing;
    }
    const dirs = try storage.listDirectoryNamesAlloc(a, root);
    defer Storage.freeFileNames(a, dirs);
    if (dirs.len != 0) return error.LsmDirectoryKeyMissing;
}

fn publish(storage: Storage, a: Allocator, path: []const u8, bytes: []const u8) !void {
    var writer = try storage.beginAtomicWrite(a, path);
    writer.appendSlice(bytes) catch |err| {
        writer.abort();
        return err;
    };
    try writer.finish();
}

// Envelope rotation keeps the existing persistence mode. Only admission
// may choose a mode, using the SQL descriptor from the catalog.
fn matchesMarker(scope: *const Protection, marker: [64]u8) bool {
    return std.crypto.timing_safe.eql([64]u8, scope.runMarker(), marker) or
        std.crypto.timing_safe.eql([64]u8, scope.unloggedMarker(), marker);
}

fn verified(managed: envelope.Managed, encoded: []const u8, marker: [64]u8) !record.KeyDependency {
    var dependency: record.KeyDependency = undefined;
    var check = try envelope.unlock(managed, encoded, &dependency);
    defer check.deinit();
    var scope = Protection.initForManaged(managed.io, &check);
    defer scope.deinit();
    if (!matchesMarker(&scope, marker)) return error.AuthenticationFailed;
    return dependency;
}

fn environmentCipher(variable: [:0]const u8) !?envelope.WalCipher {
    const value = @import("antfly_platform").env.getenvSlice(variable) orelse return null;
    for (std.enums.values(envelope.WalCipher)) |suite| {
        if (std.mem.eql(u8, value, suite.name())) return suite;
    }
    return error.InvalidLsmWalCipher;
}

fn requiredCipher(managed: envelope.Managed) !?envelope.WalCipher {
    const process = try environmentCipher("ANTFLY_LSM_REQUIRED_WAL_CIPHER") orelse return managed.required_wal_cipher;
    if (managed.required_wal_cipher) |configured| if (configured != process) return error.LsmDirectoryWriteCipherMismatch;
    return process;
}

pub fn createMaterial(managed: envelope.Managed, inherited: ?envelope.WalCipher) !envelope.Material {
    const required = try requiredCipher(managed) orelse inherited orelse .aes256_gcm;
    var material = try envelope.Material.create(managed.io);
    material.index_format = managed.index_format;
    material.required_wal_cipher = required;
    return material;
}

fn configuredCipher(managed: envelope.Managed) !?envelope.WalCipher {
    return managed.wal_cipher orelse try environmentCipher("ANTFLY_LSM_WAL_CIPHER");
}

pub fn writeSuite(managed: envelope.Managed, pinned: ?envelope.WalCipher) !envelope.WalCipher {
    if (try requiredCipher(managed)) |required| {
        if (pinned != required) return error.LsmDirectoryWriteCipherMismatch;
    }
    const configured = try configuredCipher(managed);
    if (pinned) |suite| {
        if (configured) |requested| if (requested != suite) return error.LsmDirectoryWriteCipherMismatch;
        return suite;
    }
    return configured orelse .aes256_gcm;
}

pub fn mount(backend: anytype) !void {
    const a = backend.allocator;
    const storage = backend.storage.?;
    const root = backend.root_dir.?;
    const path = try std.fs.path.join(a, &.{ root, envelope.basename });
    defer a.free(path);
    const managed = backend.options.directory_key orelse {
        if (backend.options.wal_protection) |direct| if (direct.managed) return error.LsmDirectoryKeyRequired;
        if (storage.fileSize(path)) |_| return error.LsmDirectoryKeyRequired else |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        }
    };
    if (backend.options.wal_protection != null) return error.LsmProtectionModeMismatch;
    if (!storage.supportsProtectedRuns(backend.options.backend.read_only))
        return error.MappedArtifactUnsupported;

    const existing: ?[]u8 = storage.readFileAlloc(a, path, envelope.max_envelope_bytes + 1) catch |err| switch (err) {
        error.FileNotFound => null,
        else => return err,
    };
    errdefer if (existing) |bytes| a.free(bytes);
    var dependency: record.KeyDependency = undefined;
    var material = if (existing) |encoded| try envelope.unlock(managed, encoded, &dependency) else blk: {
        if (backend.options.backend.read_only or !backend.options.backend.create_if_missing) return error.LsmDirectoryKeyMissing;
        std.debug.assert(backend.root_writer_registered);
        try requireFreshRoot(storage, a, root);
        break :blk try createMaterial(managed, null);
    };
    defer material.deinit();

    const write_suite = if (backend.options.backend.read_only)
        material.required_wal_cipher orelse try configuredCipher(managed) orelse .aes256_gcm
    else
        try writeSuite(managed, material.required_wal_cipher);
    const scope = try a.create(Protection);
    errdefer a.destroy(scope);
    scope.* = .initForManaged(managed.io, &material);
    scope.setWriteSuite(write_suite);
    errdefer scope.deinit();

    const encoded = existing orelse blk: {
        const wrapped = try material.wrapTracked(a, managed.io, managed);
        const bytes = wrapped.encoded;
        errdefer a.free(bytes);
        dependency = try verified(managed, bytes, scope.runMarker());
        if (!wrapped.dependency.eql(dependency)) return error.AuthenticationFailed;
        try publish(storage, a, path, bytes);
        break :blk bytes;
    };
    backend.owned_directory_protection = scope;
    backend.options.wal_protection = scope;
    backend.directory_key_envelope = encoded;
    backend.directory_key_dependency = dependency;
    backend.current_directory_key = managed;
}

/// Called with the directory writer lease. A stopped store authenticates the
/// current envelope against the on-disk marker with one provider unwrap.
pub fn replaceEnvelope(a: Allocator, storage: Storage, root: []const u8, managed: envelope.Managed, next: envelope.Managed, mounted: ?[]const u8, marker: [64]u8, active_id: ?[]const u8) !envelope.Wrapped {
    const path = try std.fs.path.join(a, &.{ root, envelope.basename });
    defer a.free(path);
    const disk = try storage.readFileAlloc(a, path, envelope.max_envelope_bytes + 1);
    var returned_disk = false;
    defer if (!returned_disk) a.free(disk);
    if (mounted) |old| if (!std.mem.eql(u8, old, disk)) return error.LsmDirectoryKeyChanged;
    if (active_id) |id| {
        if (std.mem.eql(u8, (try record.decode(disk)).key_id, id)) {
            // A prior writer may have renamed the verified envelope and died
            // before fsync or acknowledgement. The recipient and live mode
            // marker must both authenticate before confirming that result.
            if (verified(next, disk, marker)) |dependency| {
                try storage.syncParentAbsolute(path);
                returned_disk = true;
                return .{ .encoded = disk, .dependency = dependency };
            } else |err| switch (err) {
                // Replacement keyrings can reuse an ID with new key bytes.
                // In that case the source must still authenticate normally.
                error.CorruptInput, error.Unavailable => {},
                else => return err,
            }
        }
    }
    var material = try envelope.open(a, managed, disk);
    defer material.deinit();
    var scope = Protection.initForManaged(managed.io, &material);
    defer scope.deinit();
    if (!matchesMarker(&scope, marker)) return error.AuthenticationFailed;
    const wrapped = try material.wrapTracked(a, managed.io, next);
    const encoded = wrapped.encoded;
    errdefer a.free(encoded);
    if (active_id) |id| if (!std.mem.eql(u8, wrapped.dependency.key_id, id))
        return error.LsmDirectoryKeyChanged;
    if (!wrapped.dependency.eql(try verified(next, encoded, marker))) return error.AuthenticationFailed;
    try publish(storage, a, path, encoded);
    return wrapped;
}

pub fn rewrap(backend: anytype, provider: ?record.KeyProvider) !void {
    const a = backend.allocator;
    const managed = backend.current_directory_key.?;
    const old = backend.directory_key_envelope.?;
    var next = managed;
    if (provider) |new| next.provider = new;
    const wrapped = try replaceEnvelope(a, backend.storage.?, backend.root_dir.?, managed, next, old, backend.owned_directory_protection.?.runMarker(), null);
    // The verified bytes and receipt move together. Nothing fallible remains
    // between durable publication and the in-memory pointer swap.
    // Checkpoint capture needs the lock only while the published envelope
    // pointer changes. Provider I/O and durable writes run off the hot lock.
    const runtime = @import("runtime.zig");
    const Backend = @TypeOf(backend.*);
    const locked = runtime.lockBackend(Backend, backend);
    defer runtime.unlockBackend(Backend, backend, locked);
    backend.directory_key_envelope = wrapped.encoded;
    backend.directory_key_dependency = wrapped.dependency;
    backend.current_directory_key = next;
    a.free(old);
}
