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

const std = @import("std");
const Allocator = std.mem.Allocator;
const backend_types = @import("../backend_types.zig");
const lsm_backend = @import("../lsm_backend/mod.zig");
const resource_manager_mod = @import("../resource_manager.zig");

pub const SparseVector = struct {
    indices: []const u32,
    values: []const f32,
};

pub const SparseWrite = struct {
    doc_id: []const u8,
    vec: SparseVector,
    doc_num: ?u32 = null,
};

pub const SearchResult = struct {
    doc_id: []u8,
    doc_num: ?u32 = null,
    score: f32,
};

pub const SearchConstraints = struct {
    filter_doc_ids: []const []const u8 = &.{},
    exclude_doc_ids: []const []const u8 = &.{},
    filter_doc_nums: []const u32 = &.{},
    exclude_doc_nums: []const u32 = &.{},
};

pub const SplitRebuildResult = struct {
    doc_ids: [][]u8,
    select_docs_ns: u64 = 0,
    terms_ns: u64 = 0,
    commit_ns: u64 = 0,

    pub fn deinit(self: *SplitRebuildResult, alloc: Allocator) void {
        for (self.doc_ids) |doc_id| alloc.free(doc_id);
        alloc.free(self.doc_ids);
        self.* = undefined;
    }
};

pub const SparseIndexOptions = struct {
    directory_index: ?struct { parent: *const lsm_backend.WalProtection, index_name: []const u8 } = null,
    map_size: usize = 256 * 1024 * 1024,
    chunk_size: u32 = 1024,
    no_sync: bool = false,
    no_meta_sync: bool = false,
    backend: SparseBackend = .lsm,
    lsm_storage: ?lsm_backend.Storage = null,
    lsm_cache: ?*lsm_backend.Cache = null,
    lsm_options: lsm_backend.Options = .{ .flush_threshold = 1 },
    lsm_root_generation: u64 = 0,
    /// Type parity with `sparse/sparse.zig`'s real `SparseIndexOptions` only
    /// -- this platform's `open` always returns `error.UnsupportedPlatform`
    /// regardless of backend, so `.native_catalog` is never actually
    /// exercised here.
    main_native_catalog_sink: ?NativeCatalogSink = null,
};

/// See `sparse/sparse.zig`'s identically-named alias.
pub const NativeCatalogSink = @import("../native_catalog_backend.zig").Sink;

pub const SparseBackend = enum {
    mem,
    lsm_memory,
    lsm,
    /// See `sparse/sparse.zig`'s identically-named variant's doc comment.
    /// Unreachable on this stub platform (`open` always returns
    /// `error.UnsupportedPlatform`), kept only so `config.zig`'s shared
    /// `IndexBackendOptions.sparse_backend` field type-checks identically
    /// across platforms.
    native_catalog,
};

pub const BatchOptions = struct {
    defer_term_range_updates: bool = false,
    backend_batch_options: backend_types.BatchOptions = .{},
    prefer_bulk_build: bool = false,
    assume_new_doc_ids: bool = false,
};

pub const WriteProfile = struct {
    batch_calls: u64 = 0,
    incremental_calls: u64 = 0,
    bulk_append_calls: u64 = 0,
    bulk_append_fallbacks: u64 = 0,
    writes: u64 = 0,
    deletes: u64 = 0,
    postings: u64 = 0,
    terms: u64 = 0,
    reserve_ns: u64 = 0,
    dedupe_ns: u64 = 0,
    existence_check_ns: u64 = 0,
    doc_num_ns: u64 = 0,
    fwd_rev_put_ns: u64 = 0,
    posting_collect_ns: u64 = 0,
    posting_sort_ns: u64 = 0,
    posting_write_ns: u64 = 0,
    chunk_read_ns: u64 = 0,
    chunk_encode_ns: u64 = 0,
    chunk_put_ns: u64 = 0,
    range_meta_encode_ns: u64 = 0,
    range_meta_put_ns: u64 = 0,
    term_meta_ns: u64 = 0,
    commit_ns: u64 = 0,
    incremental_delete_ns: u64 = 0,
    incremental_insert_ns: u64 = 0,
    incremental_refresh_ns: u64 = 0,
    incremental_commit_ns: u64 = 0,

    pub fn delta(after: WriteProfile, before: WriteProfile) WriteProfile {
        _ = after;
        _ = before;
        return .{};
    }
};

pub const SparseIndex = struct {
    /// Stub builds never publish sparse writes inline.
    pub const InlineSparsePublication = struct {
        pub fn pendingMutations(_: *const InlineSparsePublication) []const @import("../native_catalog_backend.zig").Mutation {
            return &.{};
        }

        pub fn abort(_: *InlineSparsePublication) void {}
    };

    pub fn applyInlinePublicationToView(_: *SparseIndex, _: *const InlineSparsePublication) !void {
        return error.InlineSparsePublicationUnsupported;
    }

    pub fn installInlineSparsePublication(_: *SparseIndex, _: *InlineSparsePublication) !void {}

    /// Stub builds have no native-catalog sparse index.
    pub fn refreshPeerDelta(_: *SparseIndex, _: []const @import("../native_catalog_backend.zig").Mutation) !void {
        return error.UnsupportedRefresh;
    }

    pub fn nativeCatalogScope(_: *const SparseIndex) ?[]const u8 {
        return null;
    }

    doc_count: u64 = 0,
    next_doc_num: u64 = 0,
    chunk_size: u32 = 1024,

    pub const Stats = struct {
        doc_count: u64 = 0,
        term_count: u64 = 0,
    };

    pub const SegmentCompactionOptions = struct {
        min_segments: usize = 32,
        max_segments: usize = 128,
        scratch: ?@import("../../spill_sort.zig").Options = null,
        background_publication: bool = false,
    };

    pub const SegmentCompactionTask = struct {
        pub fn deinit(self: *SegmentCompactionTask, _: Allocator) void {
            self.* = undefined;
        }
    };

    pub const SegmentCompactionResult = struct {
        pub fn deinit(self: *SegmentCompactionResult, _: Allocator) void {
            self.* = undefined;
        }
    };

    pub const MaintenanceGate = struct {
        ptr: *anyopaque,
        enter: *const fn (*anyopaque) anyerror!void,
        leave: *const fn (*anyopaque) void,
    };
    pub fn publishSegmentCompactionTask(_: *SparseIndex, _: *const SegmentCompactionTask, _: *SegmentCompactionResult) !bool {
        return error.UnsupportedPlatform;
    }
    pub fn completeSegmentCompactionTask(_: Allocator, _: *const SegmentCompactionTask, _: *const SegmentCompactionResult, _: ?MaintenanceGate) !void {
        return error.UnsupportedPlatform;
    }

    pub fn open(_: Allocator, _: [*:0]const u8, _: SparseIndexOptions) !SparseIndex {
        return error.UnsupportedPlatform;
    }

    pub fn close(_: *SparseIndex) void {}

    pub fn abandonAfterCrash(_: *SparseIndex) void {}

    pub fn sync(_: *SparseIndex, _: bool) !void {}

    pub fn checkpointLsmWalAfterDurableBoundary(_: *SparseIndex) !void {
        return error.UnsupportedPlatform;
    }

    pub fn syncReplayState(_: *SparseIndex) !void {
        return error.UnsupportedPlatform;
    }

    pub fn attachResourceManager(_: *SparseIndex, _: *resource_manager_mod.ResourceManager) void {}

    pub fn getWriteProfile(_: *SparseIndex) WriteProfile {
        return .{};
    }

    pub fn beginBulkIngestSession(_: *SparseIndex) !void {
        return error.UnsupportedPlatform;
    }

    pub fn finishBulkIngestSessionWithOptions(_: *SparseIndex, _: backend_types.BulkIngestFinishOptions) !void {
        return error.UnsupportedPlatform;
    }

    pub fn abortBulkIngestSession(_: *SparseIndex) void {}

    pub fn stats(_: *SparseIndex) Stats {
        return .{};
    }

    pub fn refreshPersistedStatsFromScan(_: *SparseIndex) !void {
        return error.UnsupportedPlatform;
    }

    pub fn persistBackfillDocCount(_: *SparseIndex, _: u64) !void {
        return error.UnsupportedPlatform;
    }

    pub fn batch(_: *SparseIndex, _: []const SparseWrite, _: []const []const u8) !void {
        return error.UnsupportedPlatform;
    }

    pub fn batchWithOptions(_: *SparseIndex, _: []const SparseWrite, _: []const []const u8, _: BatchOptions) !void {
        return error.UnsupportedPlatform;
    }

    pub fn beginSegmentCompactionTask(_: *SparseIndex, _: Allocator, _: SegmentCompactionOptions) !?SegmentCompactionTask {
        return null;
    }

    pub fn executeSegmentCompactionTask(_: Allocator, _: *SegmentCompactionTask, _: u32) !SegmentCompactionResult {
        return error.UnsupportedPlatform;
    }

    pub fn finishSegmentCompactionTask(_: *SparseIndex, _: *const SegmentCompactionTask, _: *SegmentCompactionResult) !bool {
        return error.UnsupportedPlatform;
    }

    pub const ReadTxn = @import("../backend_erased.zig").ReadTxn;

    pub fn beginReadTxn(_: *SparseIndex) !ReadTxn {
        return error.UnsupportedPlatform;
    }

    pub fn matchesProjection(_: *SparseIndex, _: Allocator, _: []const u8, _: ?[]const u8) !bool {
        return error.UnsupportedPlatform;
    }

    pub fn nextDocNumAt(_: *ReadTxn) !u64 {
        return error.UnsupportedPlatform;
    }

    pub fn search(_: *SparseIndex, _: Allocator, _: *const SparseVector, _: u32) ![]SearchResult {
        return error.UnsupportedPlatform;
    }

    pub fn searchConstrained(_: *SparseIndex, _: Allocator, _: *const SparseVector, _: u32, _: SearchConstraints) ![]SearchResult {
        return error.UnsupportedPlatform;
    }

    pub fn searchConstrainedAt(_: *SparseIndex, _: *ReadTxn, _: Allocator, _: *const SparseVector, _: u32, _: SearchConstraints) ![]SearchResult {
        return error.UnsupportedPlatform;
    }

    pub fn debugDocNumForDocId(_: *SparseIndex, _: []const u8) !?u32 {
        return error.UnsupportedPlatform;
    }

    pub fn freeResults(alloc: Allocator, results: []SearchResult) void {
        for (results) |hit| alloc.free(hit.doc_id);
        alloc.free(results);
    }

    pub fn handoffRangeInto(
        _: *SparseIndex,
        _: *SparseIndex,
        _: Allocator,
        _: []const u8,
        _: []const u8,
        _: bool,
    ) !SplitRebuildResult {
        return error.UnsupportedPlatform;
    }

    pub fn handoffPreparedDocIdsInto(
        _: *SparseIndex,
        _: *SparseIndex,
        _: Allocator,
        _: []const []const u8,
        _: []const u8,
        _: []const u8,
        _: bool,
    ) !SplitRebuildResult {
        return error.UnsupportedPlatform;
    }
};
