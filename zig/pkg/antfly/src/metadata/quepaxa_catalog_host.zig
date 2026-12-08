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
const replica = @import("quepaxa_replica_host.zig");
const incarnation = @import("antfly_local_sources").metadata_incarnation;

pub const Profile = struct {
    group: u64,
    incarnation: incarnation.MetadataClusterIncarnation,
    mode: enum { provision, recover } = .recover,
    /// Enable on a catalog whose voters can all apply the initial placement
    /// command. Older catalog executables understand the original log only.
    initial_placement: bool = false,
    initial_placement_backend: @import("initial_placement.zig").Backend = .raft,
};

const CatalogProfile = Profile;
const Application = struct {
    // Baseline batches need the chunk budget plus command and peer framing.
    pub const max_frame_bytes = 2 * @import("store_report_baseline.zig").max_chunk_bytes;
    pub const Profile = CatalogProfile;
    pub const Voter = catalog.Voter;
    pub const id = catalog.application_id;
    pub const decoder_version = catalog.hidden_placement_decoder_version;
    pub const invalid_profile = error.InvalidConfiguration;
    pub const activate = activateCatalog;
};

pub fn Host(comptime voters: usize) type {
    return replica.Host(voters, Application);
}

fn activateCatalog(host: anytype) !void {
    try host.voter.catalog.activate();
}
