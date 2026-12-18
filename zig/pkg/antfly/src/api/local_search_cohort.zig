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

//! Short-lived physical owner callbacks. The table coordinator retains all
//! underlying DB leases until the last ranked reader has been retired.
const std = @import("std");
const sc = @import("search_cohort.zig");

pub fn Group(comptime DB: type, comptime Request: type) type {
    return struct {
        db: *DB,
        request: *const Request,
        group_id: u64,
        table_id: u64,
        topology_epoch: u64,
        held: ?DB.StatementReadFence = null,
        target: ?u64 = null,

        const Self = @This();
        const Pin = DB.RankedStatement;

        pub fn participant(self: *Self) sc.Participant(Pin) {
            return .{ .ctx = self, .group_id = self.group_id, .admit = admit, .capture = capture, .pin = pin };
        }

        fn from(raw: *anyopaque) *Self {
            return @ptrCast(@alignCast(raw));
        }

        fn admit(raw: *anyopaque) !void {
            // The table coordinator has already completed the Raft barrier
            // and acquired a generation-matched physical lease.
            const self = from(raw);
            if (self.held != null or self.target != null) return error.CatalogGenerationChanged;
        }

        fn capture(raw: *anyopaque, _: std.mem.Allocator) !?sc.Fence {
            const self = from(raw);
            self.held = (try self.db.tryRankedStatementReadFence()) orelse return null;
            return .{ .ptr = raw, .validate_fn = validate, .release_fn = release };
        }

        fn release(raw: *anyopaque) void {
            const self = from(raw);
            self.held.?.release();
            self.held = null;
            self.target = null;
        }

        fn validate(raw: *anyopaque) !void {
            const self = from(raw);
            const current = try self.db.statementFenceSequence(&self.held.?);
            if (current != self.target) return error.CatalogGenerationChanged;
        }

        fn pin(raw: *anyopaque, alloc: std.mem.Allocator, fence: sc.Fence) !sc.Reader(Pin) {
            const self = from(raw);
            if (raw != fence.ptr or self.held == null) return error.CatalogGenerationChanged;
            const target = try self.db.statementFenceSequence(&self.held.?);
            self.target = target;
            const target_identity = try self.db.currentIdentityReadGenerationForRequest(null);
            var statement = try self.db.captureRankedStatementAtFence(alloc, self.request.*, &self.held.?);
            errdefer statement.deinit();
            return .{ .value = statement, .proof = .{
                .table_id = self.table_id,
                .group_id = self.group_id,
                .topology_epoch = self.topology_epoch,
                .read_revision = statement.revision(),
                .target_revision = target,
                .schema_version = statement.schemaVersion(),
                .identity_generation = statement.identity(),
                .target_identity_generation = target_identity,
                .projection_ready = statement.projectionReady(),
                .publication = statement.publicationId(),
                .visibility_window = if (@hasDecl(Pin, "visibilityWindow")) try statement.visibilityWindow() else null,
                .sequence_domain = if (@hasDecl(@TypeOf(statement), "sequenceDomain")) statement.sequenceDomain() else null,
                .range_digest = @import("antfly_local_sources").storage_statement_read_fence.RankedRead.rangeDigest(statement.owner_range.start, statement.owner_range.end),
            } };
        }
    };
}
