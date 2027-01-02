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

//! Physical query-lease ownership. This private layout is source-backend only.
const std = @import("std");
const Types = @import("read_session_types").types;
const Source = @import("read_session_source_types").types;
const types = Types.types;
pub fn For(comptime DB: type, comptime SearchResult: type) type {
    return struct {
        const QueryReadLease = @This();
        pub const Result = SearchResult;
        pub const Protocol = Types.query_lease.Protocol(SearchResult);
        pub const PolicyLease = Types.query_lease.PolicyLease;
        db: *DB,
        generation_exposed: bool = false,
        row_policy_lease: PolicyLease,

        pub fn retainPolicy(self: *const QueryReadLease) !PolicyLease {
            return self.row_policy_lease.clone();
        }

        /// Capture a primary typed reader under this lease's existing apply
        /// fence. Do not recursively acquire the fence behind a queued writer.
        pub fn relationalRows(self: *QueryReadLease, alloc: std.mem.Allocator, fields: []const []const u8, schema_version: u32) !DB.RelationalRows.Reader {
            self.generation_exposed = true;
            var view = self.db.core.acquireSchemaView() orelse return error.RelationalTableRequired;
            defer view.release();
            const store = self.db.core.store;
            const read = try store.beginStatementRead(self.db, .retain);
            var reader = try DB.RelationalRows.Reader.openSnapshot(alloc, read, store.valuesAreAuthenticated(), view, null, .{
                .fields = fields,
                .expected_schema_version = schema_version,
            }, DB.queryLeaseClockNowNs());
            reader.row_policy_lease = self.row_policy_lease.clone();
            return reader;
        }

        pub fn documentRows(self: *QueryReadLease, alloc: std.mem.Allocator, schema_version: u32) !DB.DocumentRows {
            self.generation_exposed = true;
            var view = self.db.core.acquireSchemaView() orelse return error.PreparedGenerationChanged;
            errdefer view.release();
            if (view.storageMode() != .document or view.version() != schema_version) return error.PreparedGenerationChanged;
            const privacy_backing = Source.platform.allocator.reclaimingScratch(alloc);
            var privacy_arena: ?*std.heap.ArenaAllocator = try privacy_backing.create(std.heap.ArenaAllocator);
            privacy_arena.?.* = .init(privacy_backing);
            errdefer if (privacy_arena) |arena| {
                arena.deinit();
                privacy_backing.destroy(arena);
            };
            const privacy_policy = try Source.privacy_read.capture(self.db, privacy_arena.?.allocator());
            if (privacy_policy == null) {
                // No captured policy owns parser pointers. Do not retain an
                // empty arena allocation across otherwise released SQL pages.
                privacy_arena.?.deinit();
                privacy_backing.destroy(privacy_arena.?);
                privacy_arena = null;
            }
            var read = try self.db.core.store.beginStatementRead(self.db, .retain);
            errdefer read.abort();
            return .{ .db = self.db, .read = read, .schema = view, .policy = self.row_policy_lease.clone(), .privacy_arena = privacy_arena, .privacy_policy = privacy_policy, .window = .init(alloc), .directory_arena = .init(Source.platform.allocator.reclaimingScratch(alloc)), .metadata = .init(Source.platform.allocator.reclaimingScratch(alloc)) };
        }

        pub fn search(self: *QueryReadLease, alloc: std.mem.Allocator, req: types.SearchRequest) !SearchResult {
            try self.row_policy_lease.checkCurrent();
            var result = try self.db.queryLeaseSearchOwned(alloc, req, !self.generation_exposed);
            errdefer result.result.deinit();
            try self.row_policy_lease.checkCurrent();
            self.generation_exposed = true;
            return result;
        }

        pub fn release(self: *QueryReadLease) void {
            const db = self.db;
            db.core.unlockApplyShared();
            if (db.async_context.resource_manager) |manager| manager.finishForegroundQuery();
            self.row_policy_lease.release();
            self.* = undefined;
        }
    };
}
