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

//! Storage contract for capturing and streaming an immutable checkpoint.

const std = @import("std");

/// An immutable, bounded-memory snapshot payload. Implementations own the
/// backing resource and must support concurrent cancellation-safe reads until
/// `deinit` is called.
pub const Artifact = struct {
    pub const max_application_manifest_bytes = 64 * 1024;
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        len: *const fn (ptr: *anyopaque) u64,
        write_to: *const fn (ptr: *anyopaque, writer: *std.Io.Writer) anyerror!void,
        read_all: *const fn (ptr: *anyopaque, alloc: std.mem.Allocator) anyerror![]u8,
        /// Immutable application provenance, persisted with the payload. It
        /// is not a callback, publication decision, or execution permission.
        application_manifest: ?*const fn (ptr: *anyopaque) []const u8 = null,
        deinit: *const fn (ptr: *anyopaque) void,
    };

    pub fn len(self: Artifact) u64 {
        return self.vtable.len(self.ptr);
    }

    pub fn writeTo(self: Artifact, writer: *std.Io.Writer) !void {
        return try self.vtable.write_to(self.ptr, writer);
    }

    pub fn readAll(self: Artifact, alloc: std.mem.Allocator) ![]u8 {
        return try self.vtable.read_all(self.ptr, alloc);
    }

    pub fn applicationManifest(self: Artifact) []const u8 {
        return if (self.vtable.application_manifest) |get| get(self.ptr) else "";
    }

    pub fn deinit(self: Artifact) void {
        self.vtable.deinit(self.ptr);
    }
};

pub const Materialization = union(enum) {
    bytes: []u8,
    artifact: Artifact,

    pub fn len(self: Materialization) u64 {
        return switch (self) {
            .bytes => |bytes| bytes.len,
            .artifact => |artifact| artifact.len(),
        };
    }

    pub fn deinit(self: *Materialization, alloc: std.mem.Allocator) void {
        switch (self.*) {
            .bytes => |bytes| if (bytes.len > 0) alloc.free(bytes),
            .artifact => |artifact| artifact.deinit(),
        }
        self.* = undefined;
    }
};

/// A point-in-time view captured synchronously by the application before
/// handing the pin to a worker. The owner must outlive the pin. Cancellation
/// may race with materialization and must return promptly. The owner must
/// quiesce both before releasing the pin, which can happen on another thread.
/// The protocol decides which checkpoint is safe to capture or install.
pub const Pin = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        materialize: *const fn (ptr: *anyopaque, alloc: std.mem.Allocator) anyerror!Materialization,
        /// Qualify the exact encoded length before writing. Return that length
        /// without flushing; the caller may be composing an authenticated file.
        write_to: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, writer: *std.Io.Writer, limit: u64) anyerror!u64 = null,
        cancel: ?*const fn (ptr: *anyopaque) void = null,
        deinit: *const fn (ptr: *anyopaque) void,
    };

    pub fn materialize(self: Pin, alloc: std.mem.Allocator) !Materialization {
        return try self.vtable.materialize(self.ptr, alloc);
    }

    pub fn writeTo(self: Pin, alloc: std.mem.Allocator, writer: *std.Io.Writer, limit: u64) !u64 {
        if (self.vtable.write_to) |write| return try write(self.ptr, alloc, writer, limit);
        var payload = try self.materialize(alloc);
        defer payload.deinit(alloc);
        const len = payload.len();
        if (len > limit) return error.SnapshotTooLarge;
        switch (payload) {
            .bytes => |bytes| try writer.writeAll(bytes),
            .artifact => |artifact| try artifact.writeTo(writer),
        }
        return len;
    }

    pub fn cancel(self: Pin) void {
        const cancel_fn = self.vtable.cancel orelse return;
        cancel_fn(self.ptr);
    }

    pub fn deinit(self: Pin) void {
        self.vtable.deinit(self.ptr);
    }
};
