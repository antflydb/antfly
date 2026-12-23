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

//! Source selector for runtime durability owners. Control-only compilation
//! sees the opaque client; the storage archive and ordinary tests retain the
//! concrete WAL implementation.

const storage_source_options = @import("storage_source_options");
const native = @import("antfly_local_sources").storage_wal;
const client = @import("kernel_wal_client.zig");

const Process = @import("antfly_local_sources").storage_write_amplification_trace.Process;
extern fn antfly_process_write_totals_v2(out: *Process.Totals) callconv(.c) void;

extern fn antfly_replication_bytes_v1(raft: u64, checkpoint: u64, quepaxa: u64) callconv(.c) void;
pub fn recordReplication(raft: u64, checkpoint: u64, quepaxa: u64) void {
    if (storage_source_options.control_only) {
        antfly_replication_bytes_v1(raft, checkpoint, quepaxa);
    } else {
        Process.record(.raft_bytes, raft);
        Process.record(.raft_checkpoint_bytes, checkpoint);
        Process.record(.quepaxa_bytes, quepaxa);
    }
}

// Metadata, data, and SQL can each be linked as separate archives. Keep
// all replication events in the same storage owner as the byte counters.
pub const RaftEvent = enum(u8) {
    raft_checkpoint_records,
    raft_checkpoint_size,
    raft_checkpoint_time,
    raft_checkpoint_snapshot,
    raft_checkpoint_flush,
    raft_retained_entries,
    raft_retained_bytes,
    raft_folded_records,
    raft_incremental_syncs,
    raft_replay_ns,
    raft_replay_bytes,
};
extern fn antfly_raft_event_v1(event: RaftEvent, value: u64) callconv(.c) void;
pub fn recordRaftEvent(event: RaftEvent, value: u64) callconv(.c) void {
    if (value == 0) return;
    if (storage_source_options.control_only) {
        antfly_raft_event_v1(event, value);
    } else switch (event) {
        inline else => |tag| Process.record(@field(@import("std").meta.FieldEnum(Process.Totals), @tagName(tag)), value),
    }
}

pub fn recordRaft(bytes: usize, checkpoint: bool) void {
    recordReplication(bytes, if (checkpoint) bytes else 0, 0);
}

pub fn processWriteTotals() Process.Totals {
    var totals = Process.snapshot();
    // Split builds link two independent owners. A monolithic test process
    // already sees both control and storage through a single module.
    if (storage_source_options.control_only) {
        var storage: Process.Totals = undefined;
        antfly_process_write_totals_v2(&storage);
        totals.add(storage);
    }
    return totals;
}

pub const WAL = if (storage_source_options.control_only) client.WAL else native.WAL;
pub const WalOptions = if (storage_source_options.control_only) client.WalOptions else native.WalOptions;
pub const WalEntry = if (storage_source_options.control_only) client.WalEntry else native.WalEntry;
pub const WalStats = if (storage_source_options.control_only) client.WalStats else native.WalStats;
pub const BatchAppendResult = native.BatchAppendResult;
pub const CommitBackend = if (storage_source_options.control_only) client.CommitBackend else native.CommitBackend;
pub const StorageBackend = if (storage_source_options.control_only) client.StorageBackend else native.StorageBackend;

pub fn appendAt(wal: *WAL, expected_lsn: u64, data: []const u8) !u64 {
    return wal.appendAt(expected_lsn, data);
}

pub fn keyringPath(variable: [:0]const u8) !?[]const u8 {
    const path = @import("antfly_platform").env.getenvSlice(variable) orelse return null;
    if (path.len == 0) return error.InvalidConfiguration;
    return path;
}
