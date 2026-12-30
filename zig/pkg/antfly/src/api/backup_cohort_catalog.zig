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

//! The admitted backup coordinator owns the internal checkpoint journal.
//! The journal grant covers the compare, outcome read and recovery scan.
//! Preserve the caller's assignment, principal, cancellation and remaining
//! deadline without granting the surrounding request general catalog access.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const Doc = @import("antfly_local_sources").storage_docstore;
const Context = @import("antfly_local_sources").api_operation.RequestContext;
const Call = @import("../system_catalog/server_call.zig").Call;

pub fn Callbacks(comptime dispatch: anytype) type {
    return struct {
        fn send(ptr: *anyopaque, alloc: std.mem.Allocator, request: Context, input: Call) ![]u8 {
            try request.ensureActive();
            switch (input) {
                .backup_cohort_read, .backup_cohort_first, .backup_cohort_write => {},
                else => return error.Forbidden,
            }
            var internal = request;
            internal.setting_admin = true;
            return dispatch(ptr, alloc, internal, input);
        }

        pub fn get(ptr: *anyopaque, alloc: std.mem.Allocator, id: u64, request: Context) !?[]u8 {
            const bytes = try send(ptr, alloc, request, .{ .backup_cohort_read = id });
            if (!std.mem.eql(u8, bytes, "null")) return bytes;
            alloc.free(bytes);
            return null;
        }

        pub fn list(ptr: *anyopaque, alloc: std.mem.Allocator, after: ?[]const u8, limit: usize, request: Context) ![]Doc.OwnedKVPair {
            if (limit == 0 or limit > 64) return error.InvalidBackupCohort;
            var rows: std.ArrayList(Doc.OwnedKVPair) = .empty;
            errdefer {
                for (rows.items) |row| {
                    alloc.free(row.key);
                    alloc.free(row.value);
                }
                rows.deinit(alloc);
            }
            var cursor = after;
            while (rows.items.len < limit) {
                const bytes = try send(ptr, alloc, request, .{ .backup_cohort_first = .{ .after = cursor } });
                defer alloc.free(bytes);
                var parsed = try record_reader.parseFromSlice(?Doc.OwnedKVPair, alloc, bytes, .{});
                defer parsed.deinit();
                const row = parsed.value orelse break;
                if (cursor) |last| if (std.mem.order(u8, last, row.key) != .lt) return error.InvalidBackupCohort;
                try rows.ensureUnusedCapacity(alloc, 1);
                const key = try alloc.dupe(u8, row.key);
                errdefer alloc.free(key);
                const value = try alloc.dupe(u8, row.value);
                rows.appendAssumeCapacity(.{ .key = key, .value = value });
                cursor = key;
            }
            return rows.toOwnedSlice(alloc);
        }

        pub fn compareAndSet(ptr: *anyopaque, alloc: std.mem.Allocator, write: @import("../metadata/storage/apply_store.zig").BackupCohortWrite, request: Context) !void {
            const bytes = try send(ptr, alloc, request, .{ .backup_cohort_write = write });
            defer alloc.free(bytes);
            if (!std.mem.eql(u8, bytes, "true")) return error.MetadataMutationOutcomeUnknown;
        }
    };
}

test "catalog client binds the backup checkpoint grant to readback, recovery and conditional writes" {
    const Target = struct {
        original: Context,
        calls: usize = 0,
        fail_write: bool = false,

        fn call(ptr: *anyopaque, alloc: std.mem.Allocator, request: Context, input: Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try input.authorizeDelegation(request);
            try std.testing.expect(request.setting_admin);
            try std.testing.expectEqualDeep(self.original.metadata_work, request.metadata_work);
            try std.testing.expectEqual(self.original.deadline_ns, request.deadline_ns);
            try std.testing.expectEqualStrings(self.original.principal.?.subject, request.principal.?.subject);
            self.calls += 1;
            return switch (input) {
                .backup_cohort_read => |id| alloc.dupe(u8, if (id == 42) "record" else "null"),
                .backup_cohort_first => |page| if (page.after == null)
                    std.json.Stringify.valueAlloc(alloc, .{ .key = "key", .value = "record" }, .{})
                else
                    alloc.dupe(u8, "null"),
                .backup_cohort_write => if (self.fail_write) error.MetadataMutationOutcomeUnknown else alloc.dupe(u8, "true"),
                else => error.UnexpectedCall,
            };
        }
    };
    const Client = Callbacks(Target.call);
    const a = std.testing.allocator;
    inline for (.{ .raft, .quepaxa }) |engine| {
        const request = Context{
            .principal = .{ .kind = .internal, .subject = "backup-coordinator" },
            .deadline_ns = std.math.maxInt(u64),
            .metadata_work = .{ .engine = engine, .group = 1, .node = 2, .incarnation = @splat(1), .generation = 7 },
        };
        var target = Target{ .original = request };
        const read: Call = .{ .backup_cohort_read = 42 };
        try std.testing.expectError(error.Forbidden, read.authorizeDelegation(request));
        const write = @import("../metadata/storage/apply_store.zig").BackupCohortWrite{ .job_id = 42, .expected_revision = 1, .value = "journal" };
        try Client.compareAndSet(&target, a, write, request);
        const data = (try Client.get(&target, a, 42, request)).?;
        defer a.free(data);
        try std.testing.expectEqualStrings("record", data);
        try std.testing.expect(try Client.get(&target, a, 1, request) == null);
        const page = try Client.list(&target, a, null, 2, request);
        defer Doc.DocStore.freeResults(a, page);
        try std.testing.expectEqual(@as(usize, 1), page.len);
        try std.testing.expectEqualStrings("record", page[0].value);
        target.fail_write = true;
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, Client.compareAndSet(&target, a, write, request));
        try std.testing.expectEqual(@as(usize, 6), target.calls);
        try std.testing.expectError(error.Forbidden, read.authorizeDelegation(request));
    }
}
