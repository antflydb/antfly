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

//! Borrow the mounted primary for the lifetime of the child stores.
//! Resolving scopes never copies the primary key or calls a provider.
const std = @import("std");
const lsm_backend_mod = @import("../lsm_backend/mod.zig");
const Kind = @import("types.zig").IndexKind;
const persistent = @import("../persistent.zig");
const sparse = if (@import("builtin").os.tag == .freestanding) @import("sparse_stub.zig") else @import("../../sparse/sparse.zig");
const Posting = @import("../posting_segment_store.zig").DirectoryScope;
const Rebuild = @import("backfill_state.zig").RebuildState;

/// Resolved once per mount. A WAL-only key protects no durable index
/// domain. It still requires disposable encrypted scratch. Directory
/// enrollment comes exclusively from the authenticated mounted root.
pub const IndexProtection = union(enum) {
    plaintext,
    scratch_only,
    directory: *const lsm_backend_mod.WalProtection,

    pub fn owner(self: IndexProtection) ?*const lsm_backend_mod.WalProtection {
        const parent = switch (self) {
            .plaintext, .scratch_only => return null,
            .directory => |parent| parent,
        };
        return if (parent.index_format == .graph) parent else null;
    }

    pub fn protectScratch(self: IndexProtection) bool {
        return self != .plaintext;
    }

    /// Maintenance only needs to know whether durable index WALs are
    /// enrolled. The storage bindings retain the key and directory scope.
    pub fn protectsIndexWals(self: IndexProtection) bool {
        return self.owner() != null;
    }

    /// A policy can cross mounts, a borrowed key cannot. Inspect only the
    /// tag, since the previous owner may already have closed.
    pub fn scratchRequirement(self: IndexProtection) IndexProtection {
        return if (self.protectScratch()) .scratch_only else .plaintext;
    }

    /// Exhaustive even for an index stored entirely in the primary.
    fn Binding(comptime kind: Kind) type {
        return switch (kind) {
            .full_text => struct {
                directory: @FieldType(persistent.PersistentIndexOptions, "directory_text"),
                protected_scratch: bool,
            },
            .dense_vector => struct {
                posting: ?Posting,
                leann: @FieldType(@import("../leann_store.zig").Options, "directory_index"),
            },
            .sparse_vector => struct { directory: @FieldType(sparse.SparseIndexOptions, "directory_index") },
            .graph => struct { parent: ?*const lsm_backend_mod.WalProtection },
            .algebraic => void,
        };
    }

    /// An algebraic index stays in the primary. All other kinds allocate
    /// separate storage and must never fall back to plaintext on a managed mount.
    pub fn requireIndex(self: IndexProtection, kind: Kind) !void {
        if (kind != .algebraic and self == .directory and !self.protectsIndexWals())
            return error.LsmDirectoryIndexProtectionRequired;
    }

    pub fn openIndex(self: IndexProtection, comptime kind: Kind, name: []const u8) !Binding(kind) {
        try self.requireIndex(kind);
        return switch (kind) {
            .full_text => .{
                .directory = if (self.owner()) |parent| .{ .parent = parent, .index_name = name } else null,
                .protected_scratch = self.protectScratch(),
            },
            .dense_vector => .{
                .posting = if (self.owner()) |parent| try Posting.init(parent, name) else null,
                .leann = if (self.owner()) |parent| .{ .parent = parent, .name = name } else null,
            },
            .sparse_vector => .{ .directory = if (self.owner()) |parent| .{ .parent = parent, .index_name = name } else null },
            .graph => .{ .parent = self.owner() },
            .algebraic => {},
        };
    }

    /// Spills may require protection even without durable vector keys.
    /// Preserve primary-only owners so both stores reject that role.
    pub fn vectors(self: IndexProtection) @import("../vector_block_store.zig").Protection {
        return .{ .directory = self.directoryParent(), .protected_scratch = self.protectScratch() };
    }

    /// Checkpoint and generation metadata retain the primary-only role.
    /// Index payloads must go through openIndex to enforce admission.
    pub fn directoryParent(self: IndexProtection) ?*const lsm_backend_mod.WalProtection {
        return switch (self) {
            .directory => |parent| parent,
            .plaintext, .scratch_only => null,
        };
    }

    /// Generation manifests derive a separate key per publication path.
    pub fn bindGeneration(self: IndexProtection, files: ?lsm_backend_mod.Storage) @import("derived/index_generation_manifest.zig").Context {
        return .{ .files = files, .parent = self.directoryParent() };
    }

    pub fn bindRebuild(self: IndexProtection, state: Rebuild, name: []const u8, kind: Kind) Rebuild {
        return switch (self) {
            .directory => |mount| state.withProtection(mount, name, @tagName(kind)),
            .plaintext, .scratch_only => state.forPlaintext(),
        };
    }

    pub fn scratchDirectory(self: IndexProtection, base: []const u8, fallback: []const u8, storage: ?lsm_backend_mod.Storage) ?[]const u8 {
        const path = if (self.protectScratch()) base else fallback;
        return if (storage) |s| s.privateScratchDirectory(path) else path;
    }
};

pub const Mount = struct {
    primary: ?*lsm_backend_mod.Backend,
    pub fn journal(self: Mount) ?*const lsm_backend_mod.WalProtection {
        const backend = self.primary orelse return null;
        return backend.options.wal_protection;
    }

    pub fn indexes(self: Mount) IndexProtection {
        const backend = self.primary orelse return .plaintext;
        if (backend.owned_directory_protection) |parent| return .{ .directory = parent };
        return if (backend.options.wal_protection != null) .scratch_only else .plaintext;
    }

    /// Never reuse a borrowed owner copied from another table's options.
    pub fn openIndexes(self: Mount, alloc: std.mem.Allocator, path: []const u8, input: @import("config.zig").IndexBackendOptions) !@import("catalog/index_manager.zig").IndexManager {
        const Manager = @import("catalog/index_manager.zig").IndexManager;
        return Manager.initMounted(alloc, path, input, self);
    }

    /// Borrow one provider for the whole read, including any retained files.
    /// A later operation observes a completed rewrap through the same mount.
    pub fn directoryKeyForRead(self: Mount) ?lsm_backend_mod.DirectoryKey {
        const backend = self.primary orelse return null;
        return backend.directoryKeyForRead();
    }

    pub fn checkpoint(self: Mount, io: std.Io, artifact_version: u32) !lsm_backend_mod.Options {
        var opts = lsm_backend_mod.Options{
            .backend = .{ .read_only = true, .create_if_missing = false },
            .read_runtime = lsm_backend_mod.storage_io.ReadRuntime.init(io),
        };
        if (@import("../lsm_backend/wal_checkpoint.zig").isManagedVersion(artifact_version)) {
            opts.directory_key = self.directoryKeyForRead() orelse return error.LsmDirectoryKeyRequired;
        } else if (artifact_version >= 2) {
            const owner = self.primary orelse return error.LsmWalKeyRequired;
            opts.wal_protection = owner.options.wal_protection orelse return error.LsmWalKeyRequired;
        }
        return opts;
    }
};
