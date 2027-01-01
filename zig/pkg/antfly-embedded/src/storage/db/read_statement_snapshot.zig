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

//! Owner-local retained visibility cut. It never crosses the native boundary.
const Source = @import("read_session_source_types").types;
pub const Graph = struct {
    owner: *Source.GraphReadOwner,
    read: Source.graph_types.GraphIndex.RetainedEdgeRead,
    proof: @import("read_session_types").types.graph_snapshot.Proof,

    pub fn deinit(self: *@This()) void {
        self.read.deinit();
        self.owner.release();
    }
};
pub const Implementation = struct {
    /// A delayed scan must use the physical owner of this local cut. A
    /// restored copy can have the same logical frontier and schema.
    pub fn requireOwner(self: *const @This(), store: *Source.store.DocStore) !void {
        if (!self.read.belongsTo(store)) return error.PreparedGenerationChanged;
    }
    read_at_ns: u64 = 0,
    graphs: []Graph = &.{},
    text: ?Source.text_rows.Projection = null,
    graph_allocator: ?@import("std").mem.Allocator = null,
    /// Optional immutable index authority captured with the primary cut.
    /// Legacy delayed SQL readers deliberately retain only the primary path.
    index_catalog_captured: bool = false,
    indexes: ?Source.index_catalog.WriteSnapshot = null,
    row_policy_lease: ?Source.row_policy_gate.Gate.Lease = null,
    row_policy_phase: Source.table_catalog.RowPolicyPhase = .disabled,
    row_policy_generation: u64 = 0,
    row_policy_catalog_epoch: u64 = 0,
    read: Source.store.DocStore.Txn,
    schema_version: u32,
    document: bool = false,

    pub fn deinit(self: *@This()) void {
        if (self.indexes) |*indexes| indexes.deinit();
        if (self.text) |text| text.deinit();
        for (self.graphs) |*graph| graph.deinit();
        if (self.graph_allocator) |alloc| alloc.free(self.graphs);
        if (self.row_policy_lease) |*lease| lease.release();
        // Keep the storage mount and its key dependencies through graph
        // owner release, which may reclaim the last retired generation.
        self.read.abort();
        self.* = undefined;
    }
};
