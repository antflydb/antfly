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

//! Metadata session transactions over the QuePaxa catalog projection.
//! Use the elected work generation for ownership and the configuration
//! epoch plus committed slot for the exact compare-and-set result.
const std = @import("std");
const local = @import("antfly_local_sources");
const Context = local.api_operation.RequestContext;
const Read = local.storage_backend_erased.ReadTxn;
const Host = @import("transaction_session_store.zig").Host;
const runCatalogRequest = @import("quepaxa_catalog_http.zig").runCatalogRequest;
const WorkToken = @import("job_state.zig").WorkToken;
const records = @import("transaction_session_record.zig");

pub fn host(group: anytype) Host {
    const Group = @TypeOf(group.*);
    const Adapter = struct {
        fn cast(raw: *anyopaque) *Group {
            return @ptrCast(@alignCast(raw));
        }

        fn read(raw: *anyopaque, a: std.mem.Allocator) !Read {
            return readControlled(raw, a, .{});
        }

        fn readControlled(raw: *anyopaque, a: std.mem.Allocator, context: Context) !Read {
            const catalog = cast(raw);
            try context.ensureActive();
            // Only the token crosses the cancellation boundary. A read
            // transaction must always have an owner to release its snapshot.
            const owner = try runCatalogRequest(WorkToken, catalog, context, Group.acquireWork, .{catalog});
            try context.ensureActive();
            var txn = try catalog.store.openSessionRead(a, owner.group);
            errdefer txn.abort();
            // A new assignment may have applied between the quorum read and
            // opening the projection. Do not expose a successor's snapshot.
            if (!catalog.locallyHoldsWork(owner.generation)) return error.NotLeader;
            try context.ensureActive();
            return txn;
        }

        fn term(raw: *anyopaque, context: Context) !?u64 {
            try context.ensureActive();
            const catalog = cast(raw);
            const owner = runCatalogRequest(WorkToken, catalog, context, Group.acquireWork, .{catalog}) catch |err| switch (err) {
                error.NotLeader => return null,
                else => return err,
            };
            try context.ensureActive();
            return owner.generation;
        }

        fn propose(raw: *anyopaque, bytes: []const u8, generation: u64, submitted: *bool, context: Context) !bool {
            const catalog = cast(raw);
            // Join the task before the caller inspects submitted or releases
            // bytes. A timeout after dispatch must retain its unknown outcome.
            return runCatalogRequest(bool, catalog, context, publishAndObserve, .{ catalog, bytes, generation, submitted, context });
        }

        fn publishAndObserve(catalog: *Group, bytes: []const u8, generation: u64, submitted: *bool, context: Context) !bool {
            const a = catalog.peer.alloc;
            const entropy: std.Random.IoSource = .{ .io = catalog.peer.io };
            const id = entropy.interface().int(u128) | 1;
            for (0..4) |_| {
                const receipt = catalog.publishSession(generation, id, bytes, submitted, context) catch |err| switch (err) {
                    error.PrefixChanged => if (!submitted.*) continue else return err,
                    else => return err,
                };
                try context.ensureActive();
                _ = try catalog.waitForApplied(receipt);
                try context.ensureActive();
                var txn = try catalog.store.openSessionRead(a, receipt.group);
                defer txn.abort();
                // A later mutation can replace the single result slot. In
                // that case the caller must resolve an unknown outcome.
                return records.readApplyResult(&txn, a, receipt.group, catalog.peer.log.config.epoch, receipt.index);
            }
            return error.PrefixChanged;
        }
    };
    return .{ .ptr = group, .read = Adapter.read, .controlled_read = Adapter.readControlled, .term = Adapter.term, .propose = Adapter.propose };
}
