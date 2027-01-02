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

//! Mount a durable catalog replica on a metadata peer listener.
const catalog = @import("quepaxa_catalog.zig");
const topology_protocol = @import("topology_protocol.zig");
const ProofPolicy = @import("hybrid_proof.zig").Policy;
const replica = @import("quepaxa_replica_host.zig");
const incarnation = @import("antfly_local_sources").metadata_incarnation;

pub const Profile = struct {
    group: u64,
    incarnation: incarnation.MetadataClusterIncarnation,
    mode: enum { provision, recover } = .recover,
    // A cold replacement changes the peer transport generation on all
    // three disks. Older binaries must reject this configuration.
    voter_generation: ?[32]u8 = null,
    /// Requires explicit activation before serving cast or routine snapshots.
    quorum_ranked_sql: bool = false,
    /// Enable on a catalog whose voters can all apply the initial placement
    /// command. Older catalog executables understand the original log only.
    initial_placement: bool = false,
    /// Enable after the data voters run executables with five-voter shard hosting.
    five_voter_shards: bool = false,
    reconcile_successors: bool = false,
    /// Replace covered command payloads with an authenticated checkpoint
    /// after this many new applied entries. Live compaction waits for every
    /// voter to learn the cut. Restart can also install a donor checkpoint.
    compact_after_entries: ?u64 = null,
    /// Discover and reserve replacements for committed drain/offline records.
    repair_placements: bool = false,
    /// Also repair after sustained loss of both registered endpoints.
    repair_failed_stores: bool = false,
    initial_placement_backend: @import("initial_placement.zig").Backend = .raft,

    pub fn runsSuccessorWorker(self: Profile) bool {
        return self.reconcile_successors or self.repair_placements or self.repair_failed_stores;
    }
};

const CatalogProfile = Profile;
const Application = struct {
    // The largest collection must fit both a proposal and a certified
    // catch-up record, including the transition and peer envelopes.
    pub const max_frame_bytes = @max(
        2 * @import("store_report_baseline.zig").max_chunk_bytes,
        @import("secret_store.zig").max_command_bytes + 64 * 1024,
    );
    pub const Profile = CatalogProfile;
    pub const Voter = catalog.Voter;
    pub const id = catalog.application_id;
    pub const decoder_version = topology_protocol.current_version;
    pub const invalid_profile = error.InvalidConfiguration;
    pub const activate = activateCatalog;
};

pub fn Host(comptime voters: usize) type {
    return replica.Host(voters, Application);
}

fn activateCatalog(host: anytype) !void {
    try host.voter.catalog.activate();
}

test "QuePaxa proof decoder advertisement matches catalog admission" {
    const testing = @import("std").testing;
    try testing.expect(Application.decoder_version >= topology_protocol.guarded_vector_merge_version);
    try testing.expect(topology_protocol.statement_version > topology_protocol.lost_native_settlement_version);
    const mounted = topology_protocol.statement_version;
    try testing.expectEqual(@as(?u16, mounted), catalog.catalogDecoderVersion(mounted));
    const stream = topology_protocol.stream_progress_version;
    try testing.expect(stream > mounted);
    try testing.expectEqual(@as(?u16, stream), catalog.catalogDecoderVersion(stream));
    try testing.expect(stream <= Application.decoder_version);
    try testing.expectEqual(topology_protocol.current_version, Application.decoder_version);
    try testing.expect(topology_protocol.native_return_cutover_version < topology_protocol.native_fk_lifetime_version);
    try testing.expect(topology_protocol.native_fk_lifetime_version < mounted);
    try testing.expectEqual(topology_protocol.graph_rules_version, Application.decoder_version);
    try testing.expectEqual(@as(?u16, topology_protocol.graph_rules_version), catalog.catalogDecoderVersion(topology_protocol.graph_rules_version));
    for ([_]u16{ topology_protocol.native_fk_lifetime_version, mounted }) |version| {
        try testing.expectEqual(@as(?u16, version), catalog.topologyActivationDecoder(version));
    }
    try testing.expectEqual(@as(?u16, null), catalog.topologyActivationDecoder(topology_protocol.native_return_cutover_version));
    // A proof can be checked under a higher active floor without being an
    // independently admissible activation. Keep these two cases distinct.
    inline for (comptime @import("std").meta.tags(ProofPolicy).*) |policy| {
        const version = policy.version();
        const decoder: ?u16 = switch (policy) {
            .managed_file,
            .sql_binding,
            .native_initial_child,
            .index_publication,
            .fk_generation,
            .schema_validation,
            .logical_capture,
            .logical_collection,
            => version,
            .initial_fk_retirement, .native_restore, .native_reporter => null,
        };
        try testing.expectEqual(decoder, catalog.catalogDecoderVersion(version));
        if (decoder) |required| try testing.expect(required <= Application.decoder_version);
    }
}
