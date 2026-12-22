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
const platform_clock = @import("antfly_platform").clock;
const transactions_mod = @import("antfly_local_sources").storage_transactions;

pub const ResolveParticipantFn = *const fn (*anyopaque, transactions_mod.TxnId, []const u8, transactions_mod.TxnStatus, u64) anyerror!void;

pub const Scope = struct {
    ctx: *anyopaque,
    close: *const fn (*anyopaque) void,
};

pub const Config = struct {
    enabled: bool = false,
    lease_owned: bool = false,
    owner_id: []const u8 = "local",
    lease_ttl_ms: u64 = 30_000,
    interval_ms: u64 = 30_000,
    cutoff_ns: u64 = 5 * std.time.ns_per_min,
    /// Stable transaction sessions may be retried for seven days. Retain the
    /// terminal decision for an extra day so boundary retries cannot reapply.
    retained_terminal_ns: u64 = 8 * std.time.ns_per_day,
    /// Bound each background pass; a cursor rotates across the keyspace so
    /// retained idempotency decisions cannot create unbounded allocations or
    /// periodic CPU spikes.
    max_records_per_run: usize = 16_384,
    clock: platform_clock.Clock = platform_clock.Clock.real(),
    resolver_ctx: ?*anyopaque = null,
    resolve_participant_fn: ?ResolveParticipantFn = null,
    /// The storage bridge only enqueues copied observations. The job
    /// revalidates its own consensus authority before any mutation. Direct
    /// resolvers must still acquire their original recovery scope.
    timeline_enqueue_only: bool = false,
    /// Expiration is a hint only. The current leader must recheck the
    /// pending identity and timeout under proposal admission before abort.
    recover_pending_fn: ?*const fn (
        *anyopaque,
        transactions_mod.RecoveryOwner,
        transactions_mod.TxnId,
        transactions_mod.ParticipantState,
    ) anyerror!void = null,
    /// Borrowed for this call only. Revalidate the active route, lineage,
    /// physical owner and transaction before ordered delivery, ACK and GC.
    /// Return true only after all work has finished durably.
    recover_timeline_fn: ?*const fn (
        *anyopaque,
        transactions_mod.RecoveryOwner,
        transactions_mod.CoordinatorDecision,
        u64, // conservative retry cutoff for this scan, zero before expiry
    ) anyerror!bool = null,
    /// External votes require the exact durable admission on every delivery.
    /// Missing support retains recovery debt rather than dropping authority.
    resolve_external_participant_fn: ?*const fn (
        *anyopaque,
        transactions_mod.TxnId,
        []const u8,
        transactions_mod.TxnStatus,
        u64,
        transactions_mod.ExternalDecisionOwner,
    ) anyerror!void = null,
    /// Replicated DBs route all transaction metadata changes through their
    /// coordinator Raft group. Standalone stores keep the direct local path.
    replicated_metadata: bool = false,
    /// Copies an original-owner observation into a bounded deferred job. Success
    /// is scheduling only; it cannot acknowledge participants or release debt.
    enqueue_completion_fn: ?*const fn (*anyopaque, @import("antfly_local_sources").storage_history_recovery_wire.Request) anyerror!void = null,
    owns_recovery_fn: ?*const fn (ctx: *anyopaque, owner_participant: []const u8) bool = null,
    /// Hold the same authority across this record's deliveries and acknowledgements.
    open_scope_fn: ?*const fn (ctx: *anyopaque, owner_participant: []const u8) anyerror!?Scope = null,
    acknowledge_participant_fn: ?*const fn (
        ctx: *anyopaque,
        txn_id: transactions_mod.TxnId,
        owner_participant: []const u8,
        participant: []const u8,
    ) anyerror!void = null,
    /// Optional bounded coordinator ACK capability. Unsupported is a
    /// pre-admission feature result; uncertain delivery must retain debt.
    acknowledge_participants_fn: ?*const fn (
        ctx: *anyopaque,
        txn_id: transactions_mod.TxnId,
        owner_participant: []const u8,
        participants: []const []const u8,
    ) anyerror!void = null,
    cleanup_transaction_fn: ?*const fn (
        ctx: *anyopaque,
        txn_id: transactions_mod.TxnId,
        owner_participant: []const u8,
        cutoff_timestamp: u64,
        retained_cutoff_timestamp: u64,
    ) anyerror!void = null,
    /// Participant represented by the DB currently being recovered. Local
    /// effects are resolved through the DB pipeline before notifications, so
    /// this participant can be acknowledged without recursively routing back
    /// through the table-write source.
    local_participant: ?[]const u8 = null,
    local_resolution_ctx: ?*anyopaque = null,
    resolve_local_fn: ?*const fn (
        ctx: *anyopaque,
        txn_id: transactions_mod.TxnId,
        status: transactions_mod.TxnStatus,
        commit_version: u64,
    ) anyerror!void = null,
    resolution_extra_hooks: transactions_mod.TxnManager.RecoveryExtraBatchHooks = .{},
};
