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

//! Transport-neutral metadata table lifecycle operations.

const std = @import("std");
const operation = @import("antfly_local_sources").api_operation;
const backups_api = @import("../api/backups.zig");
const tables_api = @import("../api/tables.zig");
const table_manager = @import("table_manager.zig");
const metadata_api = @import("api.zig");

pub const RestoreRequest = struct {
    backup_id: []const u8,
    artifact_backup_id: []const u8,
    location: []const u8,
    connection: []const u8,
    manifest: backups_api.TableBackupManifest,
};

pub const SplitRequest = struct {
    split_key: []const u8,
    source_group_id: ?u64 = null,
    destination_group_id: ?u64 = null,
    transition_id: ?u64 = null,
};

pub const MergeRequest = struct {
    donor_group_id: u64,
    receiver_group_id: u64,
    transition_id: ?u64 = null,
    allow_doc_identity_reassignment: bool = false,
};

pub const ReseedExactCutoverResult = struct {
    slot_name: []u8,
    publication_name: []u8,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        alloc.free(self.slot_name);
        alloc.free(self.publication_name);
        self.* = undefined;
    }
};

pub const Source = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        create_table: *const fn (*anyopaque, std.mem.Allocator, []const u8, tables_api.CreateTableRequest) anyerror!void,
        create_table_with_context: ?*const fn (*anyopaque, std.mem.Allocator, operation.RequestContext, []const u8, tables_api.CreateTableRequest) anyerror!?@import("topology_protocol.zig").CreateReceipt = null,
        replace_definition: *const fn (*anyopaque, table_manager.TableRecord, table_manager.TableRecord) anyerror!void,
        replace_definition_stamped: ?*const fn (*anyopaque, table_manager.TableRecord, table_manager.TableRecord) anyerror!metadata_api.CatalogMutationStamp = null,
        replace_definition_with_context: ?*const fn (*anyopaque, operation.RequestContext, table_manager.TableRecord, table_manager.TableRecord) anyerror!?metadata_api.CatalogMutationStamp = null,
        restore_table: *const fn (*anyopaque, std.mem.Allocator, []const u8, RestoreRequest) anyerror!void,
        restore_table_with_context: ?*const fn (*anyopaque, std.mem.Allocator, operation.RequestContext, []const u8, RestoreRequest) anyerror!void = null,
        drop_table: *const fn (*anyopaque, std.mem.Allocator, []const u8) anyerror!void,
        drop_table_with_context: ?*const fn (*anyopaque, std.mem.Allocator, operation.RequestContext, []const u8) anyerror!void = null,
        update_schema: *const fn (*anyopaque, std.mem.Allocator, []const u8, []const u8) anyerror!void,
        mutate_schema: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, tables_api.SchemaMutationMode, []const u8, ?u32) anyerror!tables_api.SchemaMutationResult = null,
        mutate_schema_with_context: ?*const fn (*anyopaque, std.mem.Allocator, operation.RequestContext, []const u8, tables_api.SchemaMutationMode, []const u8, ?u32) anyerror!tables_api.SchemaMutationResult = null,
        create_index: *const fn (*anyopaque, std.mem.Allocator, []const u8, []const u8, []const u8) anyerror!void,
        drop_index: *const fn (*anyopaque, std.mem.Allocator, []const u8, []const u8) anyerror!void,
        mutate_index_with_context: ?*const fn (*anyopaque, std.mem.Allocator, operation.RequestContext, []const u8, []const u8, ?[]const u8) anyerror!?metadata_api.CatalogMutationStamp = null,
        put_enrichment: *const fn (*anyopaque, std.mem.Allocator, []const u8, []const u8, []const u8) anyerror!void,
        delete_enrichment: *const fn (*anyopaque, std.mem.Allocator, []const u8, []const u8) anyerror!void,
        validate_split: *const fn (*anyopaque, []const u8, SplitRequest) anyerror!void,
        request_split: *const fn (*anyopaque, std.mem.Allocator, []const u8, SplitRequest) anyerror!void,
        validate_merge: *const fn (*anyopaque, []const u8, MergeRequest) anyerror!void,
        request_merge: *const fn (*anyopaque, std.mem.Allocator, []const u8, MergeRequest) anyerror!void,
        reseed_exact_cutover: *const fn (*anyopaque, std.mem.Allocator, []const u8, u32) anyerror!ReseedExactCutoverResult,
    };
};

pub const Operations = struct {
    source: Source,

    pub fn create(self: Operations, alloc: std.mem.Allocator, ctx: operation.RequestContext, table_name: []const u8, request: tables_api.CreateTableRequest) !void {
        _ = try self.createWithReceipt(alloc, ctx, table_name, request);
    }

    pub fn createWithReceipt(self: Operations, alloc: std.mem.Allocator, ctx: operation.RequestContext, table_name: []const u8, request: tables_api.CreateTableRequest) !?@import("topology_protocol.zig").CreateReceipt {
        try validateNameAndContext(ctx, table_name);
        if (self.source.vtable.create_table_with_context) |create_fn|
            return try create_fn(self.source.ptr, alloc, ctx, table_name, request);
        try self.source.vtable.create_table(self.source.ptr, alloc, table_name, request);
        return null;
    }

    pub fn replaceDefinition(self: Operations, ctx: operation.RequestContext, table_name: []const u8, expected: table_manager.TableRecord, replacement: table_manager.TableRecord) !void {
        _ = try self.replaceDefinitionStamped(ctx, table_name, expected, replacement);
    }

    pub fn replaceDefinitionStamped(self: Operations, ctx: operation.RequestContext, table_name: []const u8, expected: table_manager.TableRecord, replacement: table_manager.TableRecord) !?metadata_api.CatalogMutationStamp {
        try validateNameAndContext(ctx, table_name);
        if (!std.mem.eql(u8, expected.name, table_name)) return error.ExpectedTableNameMismatch;
        if (!std.mem.eql(u8, replacement.name, table_name)) return error.TableNameMismatch;
        if (self.source.vtable.replace_definition_with_context) |replace_fn|
            return replace_fn(self.source.ptr, ctx, expected, replacement);
        if (self.source.vtable.replace_definition_stamped) |replace_fn|
            return try replace_fn(self.source.ptr, expected, replacement);
        try self.source.vtable.replace_definition(self.source.ptr, expected, replacement);
        return null;
    }

    pub fn restore(self: Operations, alloc: std.mem.Allocator, ctx: operation.RequestContext, table_name: []const u8, request: RestoreRequest) !void {
        try validateNameAndContext(ctx, table_name);
        try backups_api.validateBackupId(request.backup_id);
        try backups_api.validateBackupId(request.artifact_backup_id);
        if (request.location.len == 0 or request.location.len > 4096) return error.InvalidBackupRequest;
        if (request.connection.len == 0 or request.connection.len > 256) return error.InvalidBackupRequest;
        if (!std.mem.eql(u8, request.backup_id, request.manifest.backup_id)) return error.InvalidBackupRequest;
        try backups_api.validateTableManifest(alloc, &request.manifest, request.backup_id);
        // A large manifest can consume the remaining budget. Check before
        // either callback can submit, never after a possible commit.
        try ctx.ensureActive();
        if (self.source.vtable.restore_table_with_context) |restore_fn|
            return try restore_fn(self.source.ptr, alloc, ctx, table_name, request);
        try self.source.vtable.restore_table(self.source.ptr, alloc, table_name, request);
    }

    pub fn drop(self: Operations, alloc: std.mem.Allocator, ctx: operation.RequestContext, table_name: []const u8) !void {
        try validateNameAndContext(ctx, table_name);
        if (self.source.vtable.drop_table_with_context) |drop_fn|
            return try drop_fn(self.source.ptr, alloc, ctx, table_name);
        try self.source.vtable.drop_table(self.source.ptr, alloc, table_name);
    }

    pub fn updateSchema(self: Operations, alloc: std.mem.Allocator, ctx: operation.RequestContext, table_name: []const u8, schema_json: []const u8) !void {
        try validateNameAndContext(ctx, table_name);
        try self.source.vtable.update_schema(self.source.ptr, alloc, table_name, schema_json);
    }

    pub fn mutateSchema(
        self: Operations,
        alloc: std.mem.Allocator,
        ctx: operation.RequestContext,
        table_name: []const u8,
        mode: tables_api.SchemaMutationMode,
        body: []const u8,
        expected_version: ?u32,
    ) !tables_api.SchemaMutationResult {
        try validateNameAndContext(ctx, table_name);
        if (self.source.vtable.mutate_schema_with_context) |mutate|
            return mutate(self.source.ptr, alloc, ctx, table_name, mode, body, expected_version);
        const mutate = self.source.vtable.mutate_schema orelse return error.UnsupportedOperation;
        return try mutate(self.source.ptr, alloc, table_name, mode, body, expected_version);
    }

    pub fn createIndex(self: Operations, alloc: std.mem.Allocator, ctx: operation.RequestContext, table_name: []const u8, index_name: []const u8, index_json: []const u8) !void {
        try validateNameAndContext(ctx, table_name);
        if (index_name.len == 0) return error.InvalidArgument;
        if (self.source.vtable.mutate_index_with_context) |mutate| {
            _ = try mutate(self.source.ptr, alloc, ctx, table_name, index_name, index_json);
            return;
        }
        try self.source.vtable.create_index(self.source.ptr, alloc, table_name, index_name, index_json);
    }

    pub fn dropIndexStamped(self: Operations, alloc: std.mem.Allocator, ctx: operation.RequestContext, table_name: []const u8, index_name: []const u8) !?metadata_api.CatalogMutationStamp {
        try validateNameAndContext(ctx, table_name);
        if (index_name.len == 0) return error.InvalidArgument;
        if (self.source.vtable.mutate_index_with_context) |mutate|
            return mutate(self.source.ptr, alloc, ctx, table_name, index_name, null);
        try self.source.vtable.drop_index(self.source.ptr, alloc, table_name, index_name);
        return null;
    }

    pub fn putEnrichment(self: Operations, alloc: std.mem.Allocator, ctx: operation.RequestContext, table_name: []const u8, enrichment_name: []const u8, enrichment_json: []const u8) !void {
        try validateNameAndContext(ctx, table_name);
        if (enrichment_name.len == 0) return error.InvalidArgument;
        try self.source.vtable.put_enrichment(self.source.ptr, alloc, table_name, enrichment_name, enrichment_json);
    }

    pub fn deleteEnrichment(self: Operations, alloc: std.mem.Allocator, ctx: operation.RequestContext, table_name: []const u8, enrichment_name: []const u8) !void {
        try validateNameAndContext(ctx, table_name);
        if (enrichment_name.len == 0) return error.InvalidArgument;
        try self.source.vtable.delete_enrichment(self.source.ptr, alloc, table_name, enrichment_name);
    }

    pub fn requestSplit(self: Operations, alloc: std.mem.Allocator, ctx: operation.RequestContext, table_name: []const u8, request: SplitRequest) !void {
        try validateNameAndContext(ctx, table_name);
        try self.source.vtable.validate_split(self.source.ptr, table_name, request);
        try ctx.ensureActive();
        try self.source.vtable.request_split(self.source.ptr, alloc, table_name, request);
    }

    pub fn requestMerge(self: Operations, alloc: std.mem.Allocator, ctx: operation.RequestContext, table_name: []const u8, request: MergeRequest) !void {
        try validateNameAndContext(ctx, table_name);
        try self.source.vtable.validate_merge(self.source.ptr, table_name, request);
        try ctx.ensureActive();
        try self.source.vtable.request_merge(self.source.ptr, alloc, table_name, request);
    }

    pub fn reseedExactCutover(self: Operations, alloc: std.mem.Allocator, ctx: operation.RequestContext, table_name: []const u8, source_ordinal: u32) !ReseedExactCutoverResult {
        try validateNameAndContext(ctx, table_name);
        return try self.source.vtable.reseed_exact_cutover(self.source.ptr, alloc, table_name, source_ordinal);
    }
};

fn validateNameAndContext(ctx: operation.RequestContext, name: []const u8) !void {
    try ctx.ensureActive();
    if (name.len == 0) return error.InvalidArgument;
}

test "metadata table operations enforce cancellation before source calls" {
    const Fake = struct {
        calls: usize = 0,
        fn unsupportedCreate(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: tables_api.CreateTableRequest) !void {
            return error.UnsupportedOperation;
        }
        fn unsupportedReplace(_: *anyopaque, _: table_manager.TableRecord, _: table_manager.TableRecord) !void {
            return error.UnsupportedOperation;
        }
        fn unsupportedRestore(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: RestoreRequest) !void {
            return error.UnsupportedOperation;
        }
        fn drop(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
        }
        fn unsupportedSchema(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8) !void {
            return error.UnsupportedOperation;
        }
        fn unsupportedIndex(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8) !void {
            return error.UnsupportedOperation;
        }
        fn unsupportedDropIndex(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8) !void {
            return error.UnsupportedOperation;
        }
        fn unsupportedValidateSplit(_: *anyopaque, _: []const u8, _: SplitRequest) !void {
            return error.UnsupportedOperation;
        }
        fn unsupportedSplit(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: SplitRequest) !void {
            return error.UnsupportedOperation;
        }
        fn unsupportedValidateMerge(_: *anyopaque, _: []const u8, _: MergeRequest) !void {
            return error.UnsupportedOperation;
        }
        fn unsupportedMerge(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: MergeRequest) !void {
            return error.UnsupportedOperation;
        }
        fn unsupportedReseed(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: u32) !ReseedExactCutoverResult {
            return error.UnsupportedOperation;
        }
    };
    var source = Fake{};
    const ops = Operations{ .source = .{ .ptr = &source, .vtable = &.{
        .create_table = Fake.unsupportedCreate,
        .replace_definition = Fake.unsupportedReplace,
        .restore_table = Fake.unsupportedRestore,
        .drop_table = Fake.drop,
        .update_schema = Fake.unsupportedSchema,
        .create_index = Fake.unsupportedIndex,
        .drop_index = Fake.unsupportedDropIndex,
        .put_enrichment = Fake.unsupportedIndex,
        .delete_enrichment = Fake.unsupportedDropIndex,
        .validate_split = Fake.unsupportedValidateSplit,
        .request_split = Fake.unsupportedSplit,
        .validate_merge = Fake.unsupportedValidateMerge,
        .request_merge = Fake.unsupportedMerge,
        .reseed_exact_cutover = Fake.unsupportedReseed,
    } } };
    var canceled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(error.Canceled, ops.drop(std.testing.allocator, .{
        .cancellation = operation.CancellationToken.fromAtomic(&canceled),
    }, "docs"));
    try std.testing.expectEqual(@as(usize, 0), source.calls);
}

test "metadata table operations preserve deadlines through contextual sources" {
    const Fake = struct {
        observed_deadline_ns: ?u64 = null,

        fn unsupportedCreate(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: tables_api.CreateTableRequest) !void {
            return error.TestUnexpectedResult;
        }
        fn createWithContext(ptr: *anyopaque, _: std.mem.Allocator, ctx: operation.RequestContext, _: []const u8, _: tables_api.CreateTableRequest) !?@import("topology_protocol.zig").CreateReceipt {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.observed_deadline_ns = ctx.deadline_ns;
            return .{ .table_id = 41, .fence = .{ .transition = 3 } };
        }
        fn unsupportedReplace(_: *anyopaque, _: table_manager.TableRecord, _: table_manager.TableRecord) !void {
            return error.UnsupportedOperation;
        }
        fn unsupportedRestore(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: RestoreRequest) !void {
            return error.UnsupportedOperation;
        }
        fn unsupportedDrop(_: *anyopaque, _: std.mem.Allocator, _: []const u8) !void {
            return error.UnsupportedOperation;
        }
        fn unsupportedSchema(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8) !void {
            return error.UnsupportedOperation;
        }
        fn unsupportedIndex(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8) !void {
            return error.UnsupportedOperation;
        }
        fn unsupportedDropIndex(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8) !void {
            return error.UnsupportedOperation;
        }
        fn unsupportedValidateSplit(_: *anyopaque, _: []const u8, _: SplitRequest) !void {
            return error.UnsupportedOperation;
        }
        fn unsupportedSplit(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: SplitRequest) !void {
            return error.UnsupportedOperation;
        }
        fn unsupportedValidateMerge(_: *anyopaque, _: []const u8, _: MergeRequest) !void {
            return error.UnsupportedOperation;
        }
        fn unsupportedMerge(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: MergeRequest) !void {
            return error.UnsupportedOperation;
        }
        fn unsupportedReseed(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: u32) !ReseedExactCutoverResult {
            return error.UnsupportedOperation;
        }
    };
    var source = Fake{};
    const ops = Operations{ .source = .{ .ptr = &source, .vtable = &.{
        .create_table = Fake.unsupportedCreate,
        .create_table_with_context = Fake.createWithContext,
        .replace_definition = Fake.unsupportedReplace,
        .restore_table = Fake.unsupportedRestore,
        .drop_table = Fake.unsupportedDrop,
        .update_schema = Fake.unsupportedSchema,
        .create_index = Fake.unsupportedIndex,
        .drop_index = Fake.unsupportedDropIndex,
        .put_enrichment = Fake.unsupportedIndex,
        .delete_enrichment = Fake.unsupportedDropIndex,
        .validate_split = Fake.unsupportedValidateSplit,
        .request_split = Fake.unsupportedSplit,
        .validate_merge = Fake.unsupportedValidateMerge,
        .request_merge = Fake.unsupportedMerge,
        .reseed_exact_cutover = Fake.unsupportedReseed,
    } } };
    const created = try ops.createWithReceipt(std.testing.allocator, .{ .deadline_ns = std.math.maxInt(u64) }, "docs", .{});
    try std.testing.expectEqual(@as(u64, 41), created.?.table_id);
    try std.testing.expectEqual(@as(u64, 3), created.?.fence.transition);
    try std.testing.expectEqual(@as(?u64, std.math.maxInt(u64)), source.observed_deadline_ns);
}
