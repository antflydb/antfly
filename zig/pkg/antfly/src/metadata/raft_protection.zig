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

//! One catalog keyring selection for live Raft metadata and offline recovery.
//! Keep the WAL and projection owners distinct even when sharing a wrapping key.
const std = @import("std");
const raft = @import("../raft/storage/mod.zig");
const storage = @import("storage/mod.zig");

const RaftCatalog = @import("../storage/replica_protection.zig").RaftCatalog;
pub const Owner = RaftCatalog.Owner;

/// The provider borrows the owner until shutdown.
pub fn journal(owner: *Owner, group: u64, node: u64, provision: bool) !raft.WalReplicaStateConfig {
    var cfg: raft.WalReplicaStateConfig = .{};
    if (try @import("../storage/wal_runtime.zig").keyringPath("ANTFLY_RAFT_METADATA_KEYRING")) |path| {
        const catalog: RaftCatalog = .{ .group = group, .node = node };
        cfg.wal.directory_keyring = .{
            .owner = try catalog.encode(owner, .wal),
            .keyring_path = path,
            .create_if_missing = provision,
        };
    }
    return cfg;
}

/// Reuse the journal's resolved policy. Other Raft hosts can have their own
/// managed data journal and must never inherit the catalog key domain.
pub fn openProjection(a: std.mem.Allocator, options: storage.ApplyStoreConfig, state: raft.WalReplicaStateConfig) !storage.ApplyStore {
    var cfg = options;
    var owner: Owner = undefined;
    if (state.wal.directory_keyring) |keys| {
        if (try RaftCatalog.parseJournal(keys.owner)) |catalog| {
            cfg.directory_keyring = .{
                .owner = try catalog.encode(&owner, .apply),
                .keyring_path = keys.keyring_path,
                .create_if_missing = keys.create_if_missing,
            };
        }
    }
    return storage.ApplyStore.init(a, cfg);
}
