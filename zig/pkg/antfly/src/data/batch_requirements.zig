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

//! Admission requirements for a replicated table batch. Each engine proves
//! the required reader support against its own current membership.
const std = @import("std");
const local = @import("antfly_local_sources");
const types = local.storage_db_types;
const protocol = @import("../common/data_raft_protocol.zig");

pub const ArtifactReader = enum(u16) {
    model_rotation = protocol.model_rotation_protocol,
    ordered_repair = protocol.ordered_repair_protocol,
    statement_audience = protocol.statement_audience_protocol,

    // A merge installs its source catalog once. Later pages still need a
    // suitable decoder, but must not re-probe the membership on every page.
    fn installation(req: types.BatchRequest) ?ArtifactReader {
        if (req.context_dependency) |command| if (command.carries_statement_audience) return .statement_audience;
        if (types.carriesStatementAudiencePage(req)) return .statement_audience;
        if (!types.installsCatalogEffectProtocol(req, protocol.model_rotation_protocol)) return null;
        return if (types.installsCatalogEffectProtocol(req, protocol.ordered_repair_protocol)) .ordered_repair else .model_rotation;
    }
};

pub const BatchRequirements = struct {
    // Resolution has no original transforms or predicates. A seed vote must
    // persist the admitted effects before voting to commit.
    pub const SeedPreparation = enum { none, explicit, vote, check_mappings };

    version: u16,
    seed_preparation: SeedPreparation,
    artifact_reader: ?ArtifactReader,
    exact_prepare: bool,

    pub fn init(req: types.BatchRequest, version: u16, preparation: SeedPreparation) BatchRequirements {
        return .{
            .version = version,
            .seed_preparation = preparation,
            .artifact_reader = ArtifactReader.installation(req),
            .exact_prepare = local.api_internal_batch.requiresExactPrepareProtocol(req),
        };
    }

    /// A statement replays the chosen postimage, even on a table without
    /// seed mappings. Preserve policy-checked postimages on a participant
    /// without predicates as well. The seed candidate excludes trigger
    /// signatures, already frozen writes and propose-only envelopes.
    pub fn needsStatementPacket(self: BatchRequirements, req: types.BatchRequest) bool {
        const guarded = req.transaction != null and (req.predicates.len != 0 or req.row_policy_principal_proof.len != 0);
        return self.seed_preparation != .none and (req.transforms.len != 0 or guarded);
    }

    /// A command captures either one complete packet or none. Resolve this
    /// only for new row effects. A receipt lookup or reservation never asks
    /// the current producer to re-evaluate an earlier request.
    pub const Packet = enum { none, explicit, mapped, required };
    pub fn packet(self: BatchRequirements, req: types.BatchRequest, statement: bool) Packet {
        if (req.prepared_enrichments_json != null or req.relational_topology != null) return .none;
        if (req.transaction) |control| if (control != .prepare) return .none;
        if (req.commit_requires == .direct_enrichments) return .required;
        if (statement and self.needsStatementPacket(req)) return .required;
        return switch (self.seed_preparation) {
            .none => .none,
            .explicit => .explicit,
            .vote => .required,
            .check_mappings => .mapped,
        };
    }

    /// Apply the outer envelope floor after any engine-specific adjustment
    /// to the underlying mutation version.
    pub fn envelopeVersion(self: BatchRequirements) u16 {
        return protocol.withExactEnvelopeFloor(self.version, self.exact_prepare).?;
    }
};

pub fn mutatesDocuments(req: types.BatchRequest) bool {
    return req.graph_endpoint_cleanup or req.writes.len != 0 or req.deletes.len != 0 or req.transforms.len != 0 or
        req.graph_writes.len != 0 or req.graph_deletes.len != 0 or req.transaction != null;
}

/// Own only the bytes captured by this attempt. A caller-supplied frozen
/// packet stays borrowed. Neither a failed capture nor a cancelled attempt
/// may leave an envelope pointing at a discarded packet.
pub const PreparedRows = struct {
    bytes: ?[]u8 = null,

    pub fn deinit(self: *PreparedRows, alloc: std.mem.Allocator) void {
        if (self.bytes) |bytes| alloc.free(bytes);
        self.* = .{};
    }

    pub fn freeze(
        self: *PreparedRows,
        alloc: std.mem.Allocator,
        owner: anytype,
        group: u64,
        table: []const u8,
        request: *types.BatchRequest,
        deadline_ns: u64,
        cancellation: types.CancellationToken,
    ) !void {
        if (self.bytes != null or request.prepared_enrichments_json != null) return error.InvalidBatchRequest;
        try cancellation.check();
        var captured = request.*;
        if (mutatesDocuments(captured)) captured.document_version_scheme = .revision_v1;
        const bytes = try owner.prepareEnrichments(alloc, group, table, captured, deadline_ns, cancellation);
        errdefer alloc.free(bytes);
        try cancellation.check();
        self.bytes = bytes;
        captured.prepared_enrichments_json = bytes;
        request.* = captured;
    }
};
