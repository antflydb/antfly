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

//! Pure client facades over complete owner-issued read operations. DB and
//! engine layout checks occur only at issuance, never while pulling a page.
const std = @import("std");
const Types = @import("read_session_types").types;
const contract = Types.contract;
const A = std.mem.Allocator;
const ReaderValues = Types.reader_values;
const SessionValues = Types.values;
const native = @import("antfly_runtime_abi").native_abi;
pub const StatementReadFence = struct {
    handle: ?contract.Handle,
    owner: ?*const anyopaque,
    pub fn fromHandle(handle: contract.Handle, owner: *const anyopaque) !StatementReadFence {
        try handle.validate(.statement_fence);
        return .{ .handle = handle, .owner = owner };
    }
    pub fn captureStatement(self: *const StatementReadFence) !Statement {
        const handle = self.handle orelse return error.InvalidArgument;
        return Statement.fromIssued(try contract.call("capture_statement", .statement_fence, handle, .{handle}));
    }
    pub fn release(self: *StatementReadFence) void {
        const handle = self.handle orelse return;
        contract.call("close", .statement_fence, handle, .{handle}) catch @panic("incompatible statement fence owner");
        self.handle = null;
        self.owner = null;
    }
};
pub const GraphStatementSnapshot = opaque {};
pub const Statement = struct {
    document: bool,
    handle: contract.Handle,
    schema_version: u32,
    pub fn fromIssued(value: contract.Statement) !Statement {
        try value.handle.validate(.statement);
        return .{ .handle = value.handle, .schema_version = value.schema_version, .document = value.document };
    }
    pub fn deinit(self: *Statement) void {
        contract.call("close", .statement, self.handle, .{self.handle}) catch @panic("incompatible read session owner");
        self.* = undefined;
    }
};
pub const Relational = struct {
    handle: contract.Handle,
    metadata: Types.values.RelationalMetadata,
    alloc: A,
    pub fn fromHandle(alloc: A, handle: contract.Handle) !*Relational {
        try handle.validate(.relational);
        errdefer contract.call("close", .relational, handle, .{handle}) catch @panic("incompatible read session owner");
        const metadata = try contract.call("metadata", .relational, handle, .{handle});
        const self = try alloc.create(Relational);
        self.* = .{ .alloc = alloc, .handle = handle, .metadata = metadata };
        return self;
    }
    pub fn deinit(self: *Relational) void {
        contract.call("close", .relational, self.handle, .{self.handle}) catch @panic("incompatible read session owner");
        self.alloc.destroy(self);
    }
    pub fn schemaVersion(self: *const Relational) u32 {
        return self.metadata.schema_version;
    }
    pub fn indexName(self: *const Relational) ?[]const u8 {
        return self.metadata.index_name;
    }
    pub fn setReadTime(self: *Relational, now: u64) !void {
        return contract.call("set_read_time", .relational, self.handle, .{ self.handle, now });
    }
    pub fn nextPage(self: *Relational, alloc: A, io: ?std.Io, budget: Types.values.Budget) !Types.values.Page {
        var retained_io = io;
        const borrow: ?contract.IoBorrow = if (retained_io) |*value| .init(value) else null;
        return contract.call("next_page", .relational, self.handle, .{ self.handle, alloc, borrow, budget });
    }
    pub fn seekPrefix(self: *Relational, values: []const std.json.Value, after: ?[]const u8) !void {
        return contract.call("seek_prefix", .relational, self.handle, .{ self.handle, values, after });
    }
    pub fn visitCypherRows(self: *Relational, alloc: A, limit: usize, visitor: Types.types.ScanVisitor) !void {
        return contract.call("visit_cypher", .relational, self.handle, .{ self.handle, alloc, limit, visitor });
    }
    pub fn checkpoint(self: *const Relational) !void {
        return contract.call("checkpoint", .relational, self.handle, .{self.handle});
    }
    pub fn rangeProofs(self: *Relational, alloc: A) ![]Types.range_protection.Proof {
        return contract.call("range_proofs", .relational, self.handle, .{ self.handle, alloc });
    }
    pub fn normalizeRows(self: *Relational, alloc: A, writes: []const Types.types.BatchWrite) ![]Types.types.BatchWrite {
        return contract.call("normalize", .relational, self.handle, .{ self.handle, alloc, writes });
    }
    pub fn normalizeDomainRows(self: *Relational, alloc: A, writes: []const Types.types.BatchWrite, admissions: []const ?ReaderValues.domain_row.Admission, output: *ReaderValues.domain_handoff.Contract) ![]Types.types.BatchWrite {
        return contract.call("normalize_domains", .relational, self.handle, .{ self.handle, alloc, writes, admissions, output });
    }

    pub fn lookupSqlBatch(self: *Relational, alloc: A, keys: []const []const u8, layout: *const ReaderValues.TypedLayout, budget: ReaderValues.LookupBudget) !ReaderValues.Hydrated {
        return contract.call("lookup_batch", .relational, self.handle, .{ self.handle, alloc, keys, layout, budget });
    }
    pub fn nextTypedPage(self: *Relational, alloc: A, io: ?std.Io, budget: Types.values.Budget) !Types.values.Page {
        var retained_io = io;
        const borrow: ?contract.IoBorrow = if (retained_io) |*value| .init(value) else null;
        return contract.call("next_typed", .relational, self.handle, .{ self.handle, alloc, borrow, budget });
    }
    pub fn nextViewPage(self: *Relational, alloc: A, limit: u32) !Types.view.Page {
        return contract.call("next_view", .relational, self.handle, .{ self.handle, alloc, limit });
    }
};
pub const Document = struct {
    text_filter_digest: ?[32]u8,
    required_indexes_digest: ?[32]u8,
    handle: contract.Handle,
    alloc: A,
    pub fn fromHandle(alloc: A, handle: contract.Handle) !*Document {
        try handle.validate(.document);
        errdefer contract.call("close", .document, handle, .{handle}) catch @panic("incompatible read session owner");
        const self = try alloc.create(Document);
        errdefer alloc.destroy(self);
        const metadata = try contract.call("document_metadata", .document, handle, .{handle});
        self.* = .{ .alloc = alloc, .handle = handle, .text_filter_digest = metadata.text_filter_digest, .required_indexes_digest = metadata.required_indexes_digest };
        return self;
    }
    pub fn requiredIndexesDigest(self: *const Document) ?[32]u8 {
        return self.required_indexes_digest;
    }
    pub fn textFilterDigest(self: *const Document) ?[32]u8 {
        return self.text_filter_digest;
    }
    pub fn deinit(self: *Document) void {
        contract.call("close", .document, self.handle, .{self.handle}) catch @panic("incompatible read session owner");
        self.alloc.destroy(self);
    }
    pub fn rangeProofs(self: *Document, alloc: A) ![]Types.range_protection.Proof {
        return contract.call("range_proofs", .document, self.handle, .{ self.handle, alloc });
    }
    pub fn normalizeRows(self: *Document, alloc: A, writes: []const Types.types.BatchWrite) ![]Types.types.BatchWrite {
        return contract.call("normalize", .document, self.handle, .{ self.handle, alloc, writes });
    }
    pub fn countRows(self: *Document) !?u64 {
        return contract.call("count_document_rows", .document, self.handle, .{self.handle});
    }
    pub fn next(self: *Document, alloc: A, limit: u32) !Types.view.Page {
        return contract.call("next_view", .document, self.handle, .{ self.handle, alloc, limit });
    }
};

/// Source-compatible reader namespace with no private Reader implementation.
pub const RelationalRows = struct {
    pub const Value = Types.reader_values.Value;
    pub const Condition = Types.reader_values.Condition;
    pub const Bound = Types.reader_values.Bound;
    pub const PrimaryBound = Types.reader_values.PrimaryBound;
    pub const RowFilter = Types.reader_values.RowFilter;
    pub const Request = Types.reader_values.Request;
    pub const Budget = Types.values.Budget;
    pub const Row = Types.values.Row;
    pub const Page = Types.values.Page;
    pub const ExpressionEquality = ReaderValues.ExpressionEquality;
    pub const NullabilityPage = ReaderValues.NullabilityPage;
    pub const NullabilityResume = ReaderValues.NullabilityResume;
    pub const NullabilityReplayBoundary = ReaderValues.NullabilityReplayBoundary;
    pub const ForeignKeyValidationPage = ReaderValues.ForeignKeyValidationPage;
    pub const ForeignKeyReplayBoundary = ReaderValues.ForeignKeyReplayBoundary;
    pub const Reader = struct {
        pub fn nextNullabilityPage(self: *Reader, a: std.mem.Allocator, io: ?std.Io, budget: SessionValues.Budget, plan: *const ReaderValues.nullability.Plan, control: ReaderValues.nullability.Control) !ReaderValues.NullabilityPage {
            var retained_io = io;
            const borrow: ?contract.IoBorrow = if (retained_io) |*value| .init(value) else null;
            return contract.call("nullability_page", .reader, self.handle, .{ self.handle, a, borrow, budget, plan, control });
        }
        pub fn nextNullabilityReplayPage(self: *Reader, a: std.mem.Allocator, io: ?std.Io, expected: ReaderValues.NullabilityReplayBoundary, plan: *const ReaderValues.nullability.Plan, control: ReaderValues.nullability.Control) !ReaderValues.NullabilityPage {
            var retained_io = io;
            const borrow: ?contract.IoBorrow = if (retained_io) |*value| .init(value) else null;
            return contract.call("nullability_replay", .reader, self.handle, .{ self.handle, a, borrow, expected, plan, control });
        }
        pub fn nextForeignKeyValidationPage(self: *Reader, a: std.mem.Allocator, io: ?std.Io, budget: SessionValues.Budget, plan: *ReaderValues.foreign_validation.ChildPlan, control: ReaderValues.nullability.Control) !ReaderValues.ForeignKeyValidationPage {
            var retained_io = io;
            const borrow: ?contract.IoBorrow = if (retained_io) |*value| .init(value) else null;
            return contract.call("foreign_validation_page", .reader, self.handle, .{ self.handle, a, borrow, budget, plan, control });
        }
        pub fn nextForeignKeyValidationReplayPage(self: *Reader, a: std.mem.Allocator, io: ?std.Io, expected: ReaderValues.ForeignKeyReplayBoundary, plan: *ReaderValues.foreign_validation.ChildPlan, control: ReaderValues.nullability.Control) !ReaderValues.ForeignKeyValidationPage {
            var retained_io = io;
            const borrow: ?contract.IoBorrow = if (retained_io) |*value| .init(value) else null;
            return contract.call("foreign_validation_replay", .reader, self.handle, .{ self.handle, a, borrow, expected, plan, control });
        }
        pub fn resumeNullabilityScan(self: *Reader, plan: *const ReaderValues.nullability.Plan, continuation: ReaderValues.NullabilityResume, control: ReaderValues.nullability.Control) !void {
            return contract.call("resume_nullability", .reader, self.handle, .{ self.handle, plan, continuation, control });
        }
        pub fn resumeForeignKeyValidationScan(self: *Reader, plan: *const ReaderValues.foreign_validation.ChildPlan, continuation: ReaderValues.NullabilityResume, control: ReaderValues.nullability.Control) !void {
            return contract.call("resume_foreign_validation", .reader, self.handle, .{ self.handle, plan, continuation, control });
        }

        handle: contract.Handle,
        pub const Hydrated = Types.reader_values.Hydrated;
        pub fn fromHandle(handle: contract.Handle) !Reader {
            try handle.validate(.reader);
            return .{ .handle = handle };
        }
        pub fn deinit(self: *Reader) void {
            contract.call("close", .reader, self.handle, .{self.handle}) catch @panic("incompatible read owner");
            self.* = undefined;
        }
        pub fn orderedApplyReceipt(self: *Reader) !?Types.types.OrderedApplyReceipt {
            return contract.call("reader_ordered_apply_receipt", .reader, self.handle, .{self.handle});
        }
        pub fn seekPrefix(self: *Reader, values: []const Types.reader_values.Value, after: ?[]const u8) !void {
            return contract.call("reader_seek_prefix", .reader, self.handle, .{ self.handle, values, after });
        }
        pub fn nextPage(self: *Reader, alloc: A, io: ?std.Io, budget: Budget) !Page {
            var retained_io = io;
            const borrow: ?contract.IoBorrow = if (retained_io) |*value| .init(value) else null;
            return contract.call("next_page", .reader, self.handle, .{ self.handle, alloc, borrow, budget });
        }
        pub fn nextTypedPage(self: *Reader, alloc: A, io: ?std.Io, budget: Budget) !Page {
            var retained_io = io;
            const borrow: ?contract.IoBorrow = if (retained_io) |*value| .init(value) else null;
            return contract.call("next_typed", .reader, self.handle, .{ self.handle, alloc, borrow, budget });
        }
        pub fn lookupTypedRow(self: *Reader, alloc: A, key: []const u8) !?Row {
            return contract.call("lookup_one", .reader, self.handle, .{ self.handle, alloc, key, false, null });
        }
        pub fn lookupSqlRow(self: *Reader, alloc: A, key: []const u8) !?Row {
            return contract.call("lookup_one", .reader, self.handle, .{ self.handle, alloc, key, true, null });
        }
        pub fn lookupSqlRowWithLayout(self: *Reader, alloc: A, key: []const u8, shared: *?*const Types.reader_values.TypedLayout) !?Row {
            return contract.call("lookup_one", .reader, self.handle, .{ self.handle, alloc, key, true, shared });
        }
        pub fn lookupSqlBatch(self: *Reader, alloc: A, keys: []const []const u8, layout: *const Types.reader_values.TypedLayout, budget: Types.reader_values.LookupBudget) !Hydrated {
            return contract.call("lookup_batch", .reader, self.handle, .{ self.handle, alloc, keys, layout, budget });
        }
    };
};

pub fn QueryReadLease(comptime DB: type, comptime SearchResult: type) type {
    return struct {
        const Self = @This();
        pub const Result = SearchResult;
        pub const Protocol = Types.query_lease.Protocol(SearchResult);
        pub const PolicyLease = Types.query_lease.PolicyLease;
        handle: Protocol.Handle,
        pub fn fromHandle(handle: Protocol.Handle) !Self {
            try handle.validate();
            return .{ .handle = handle };
        }
        pub fn release(self: *Self) void {
            Protocol.call("close", self.handle, .{self.handle}) catch @panic("incompatible query lease owner");
            self.* = undefined;
        }
        pub fn relationalRows(self: *const Self, alloc: A, fields: []const []const u8, version: u32) !RelationalRows.Reader {
            return RelationalRows.Reader.fromHandle(try Protocol.call("reader", self.handle, .{ self.handle, alloc, fields, version }));
        }
        pub fn documentRows(self: *const Self, alloc: A, version: u32) !DB.DocumentRows {
            return DB.DocumentRows.fromHandle(try Protocol.call("documents", self.handle, .{ self.handle, alloc, version }));
        }
        pub fn retainPolicy(self: *const Self) !PolicyLease {
            return Protocol.call("retain_policy", self.handle, .{self.handle});
        }
        pub fn search(self: Self, alloc: A, req: Types.types.SearchRequest) !SearchResult {
            return Protocol.call("search", self.handle, .{ self.handle, alloc, req });
        }
    };
}

// Physical bounded windows never occur in a client module graph.
pub const DocumentPrimaryReadWindow = void;
pub fn DocumentRows(comptime DB: type) type {
    _ = DB;
    return struct {
        const Self = @This();
        const Values = Types.document_values;
        pub const Source = Values.Source;
        pub const Batch = Values.Batch;
        pub const ProjectedBatch = Values.ProjectedBatch;
        handle: contract.Handle,
        pub fn fromHandle(handle: contract.Handle) !Self {
            try handle.validate(.document_reader);
            return .{ .handle = handle };
        }
        pub fn lookup(self: *Self, key: []const u8) ![]const u8 {
            return contract.call("lookup_document", .document_reader, self.handle, .{ self.handle, key });
        }
        pub fn lookupBatch(self: *Self, keys: []const []const u8, max_bytes: usize) !Batch {
            return contract.call("lookup_documents", .document_reader, self.handle, .{ self.handle, keys, max_bytes });
        }
        pub fn lookupProjectedBatch(self: *Self, keys: []const []const u8, fields: []const []const u8, max_bytes: usize) !ProjectedBatch {
            return contract.call("lookup_projected_documents", .document_reader, self.handle, .{ self.handle, keys, fields, max_bytes });
        }
        pub fn releasePage(self: *Self) void {
            contract.call("release_page", .document_reader, self.handle, .{self.handle}) catch @panic("incompatible document reader owner");
        }
        pub fn deinit(self: *Self) void {
            contract.call("close", .document_reader, self.handle, .{self.handle}) catch @panic("incompatible document reader owner");
            self.* = undefined;
        }
    };
}

pub const PublicationReadLease = Types.values.PublicationReadLease;
pub fn issuePublicationReadLease(_: std.mem.Allocator, _: anytype, _: []const u8, _: u64, _: ?std.Io.File, _: ?std.Io, comptime _: anytype) !PublicationReadLease {
    @compileError("publication leases must be issued by the physical owner");
}
pub fn installPublicationReadLeaseLock(_: PublicationReadLease, _: anytype, comptime _: anytype, _: std.Io.File, _: ?std.Io) !void {
    @compileError("publication locks must be installed by the physical owner");
}
