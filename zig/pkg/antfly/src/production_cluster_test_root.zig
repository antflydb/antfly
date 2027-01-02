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

// Production VOPR runs DataServer against the same linked owner as the
// server binary. The in-process physical profile has no statement installer.
pub const storage_backend_erased = @import("antfly_local_sources").storage_backend_erased;
pub const lsm_backend = @import("antfly_local_sources").storage_lsm_backend;
pub const antfly_sources = @import("source_owner_control.zig");

// Match the distributed runtime's inline lake owner. This test root owns
// the coordinator's source implementation without adding physical storage
// implementations to the control catalog shared by native consumers.
pub const lake_execution_backend = @import("api/lake_execution_build_impl.zig");

// VoprIo owns the standby log's filesystem and clock. Pass the same
// implementation to all users of the replication WAL in this test root.
pub const simulation_wal = @import("antfly_local_sources").storage_wal;
pub const consumer_tests_only = true;

pub const linked_owner_fixture = @import("api/linked_owner_test_fixture.zig");

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};

comptime {
    @import("antfly_platform").time.Simulation.provide();
    if (@hasDecl(@import("root"), "exportHostedData"))
        @import("root").exportHostedData(@import("metadata/vopr_harness.zig").DistributedDataCampaign);
}

test {
    _ = @import("vopr/full_cluster.zig");
    _ = @import("metadata/vopr_harness.zig");
    _ = @import("data/statement_merge.zig");
    _ = @import("api/integration_test.zig");
}
