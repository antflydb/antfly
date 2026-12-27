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

//! All filesystem workflow stores inherit the session mount. Runtime stores
//! remain borrowed from the owner that opened their backend.
const std = @import("std");
const local = @import("antfly_local_sources");
const Managed = local.common_directory_key.Managed;
const DocStore = local.storage_docstore.DocStore;
const FsStore = @import("../serverless/artifacts/fs_store.zig").FsStore;

pub const Role = enum {
    join,
    artifact_reprocess,
    document,
    research,
    retrieval,
    repair,
    restore,

    /// Stable across relocation. Each role gets its own envelope and data
    /// key even when two stores share the same provider and session root.
    pub fn owner(role: Role, session_owner: []const u8) [64]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/api-workflow/v1/");
        hash.update(@tagName(role));
        hash.update("/");
        hash.update(session_owner);
        return std.fmt.bytesToHex(hash.finalResult(), .lower);
    }
};

pub const Context = struct {
    session: ?Managed,

    pub fn open(self: Context, a: std.mem.Allocator, role: Role, path: []const u8) !OpenedStore {
        var key = self.session;
        const owner = if (key) |*managed| try a.dupe(u8, &role.owner(managed.owner)) else null;
        errdefer if (owner) |bytes| a.free(bytes);
        if (key) |*managed| managed.owner = owner.?;
        const path_z = try a.dupeSentinel(u8, path, 0);
        errdefer a.free(path_z);
        const docs = try a.create(DocStore);
        errdefer a.destroy(docs);
        docs.* = try DocStore.open(a, path_z, .{ .directory_key = key });
        return .{ .alloc = a, .docstore = docs, .path_z = path_z, .owner = owner };
    }

    pub fn documents(self: Context, a: std.mem.Allocator, path: []const u8) !FsStore {
        const key = self.session orelse return FsStore.init(a, path);
        // The artifact envelope has a distinct scope from the job directory.
        const owner = Role.document.owner(key.owner);
        const config = FsStore.Protection{ .provider = key.provider, .owner = &owner };
        const cwd = std.Io.Dir.cwd();
        const stat = cwd.statFile(key.io, path, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => {
                if (std.fs.path.dirname(path)) |parent| try cwd.createDirPath(key.io, parent);
                return FsStore.createProtected(a, path, config);
            },
            else => return err,
        };
        if (stat.kind != .directory) return error.InvalidArtifactKey;
        // Never initialize a missing envelope over existing objects.
        return FsStore.openProtected(a, path, config);
    }
};

pub const OpenedStore = struct {
    alloc: std.mem.Allocator,
    path_z: ?[:0]u8 = null,
    owner: ?[]u8 = null,
    docstore: *DocStore,

    /// Test fixtures without an API owner. Production filesystem callers
    /// must choose the workflow role through Context.open.
    pub fn open(a: std.mem.Allocator, path: []const u8) !OpenedStore {
        if (!@import("builtin").is_test) @compileError("use the API workflow storage context");
        return (Context{ .session = null }).open(a, .join, path);
    }

    pub fn openRuntime(a: std.mem.Allocator, runtime: *local.storage_backend_erased.Store) !OpenedStore {
        const docs = try a.create(DocStore);
        errdefer a.destroy(docs);
        docs.* = try DocStore.openRuntime(a, runtime);
        return .{ .alloc = a, .docstore = docs };
    }

    pub fn deinit(self: *OpenedStore) void {
        self.docstore.close();
        self.alloc.destroy(self.docstore);
        if (self.path_z) |path| self.alloc.free(path);
        if (self.owner) |owner| self.alloc.free(owner);
        self.* = undefined;
    }
};
