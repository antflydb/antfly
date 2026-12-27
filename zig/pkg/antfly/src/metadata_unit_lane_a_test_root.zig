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

const reconciler = @import("metadata/reconciler.zig");
const state = @import("metadata/state.zig");
const runtime = @import("metadata/runtime.zig");
const authority = @import("metadata/authority.zig");
const incarnation = @import("antfly_local_sources").metadata_incarnation;
const reconcile_lease = @import("metadata/reconcile_lease.zig");
const store_observer = @import("metadata/store_observer.zig");
const server = @import("metadata/server.zig");
const table_provisioner = @import("metadata/table_provisioner.zig");
const storage = @import("metadata/storage/mod.zig");

test {
    _ = reconciler;
    _ = state;
    _ = runtime;
    _ = @import("metadata/quepaxa_successor_reconciliation.zig");
    _ = authority;
    _ = incarnation;
    _ = reconcile_lease;
    _ = store_observer;
    _ = server;
    _ = table_provisioner;
    _ = storage;
}

/// Implementation source choices for this compilation root.
pub const antfly_sources = @import("source_owner_physical.zig");

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};
