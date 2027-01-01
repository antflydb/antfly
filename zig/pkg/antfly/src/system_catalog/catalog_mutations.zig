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

//! Exact identities for prepared ordinary catalog DDL. Preparation resolves
//! physical identities once; retries submit or observe that same command.
const std = @import("std");
const A = std.mem.Allocator;
pub const outcomes = @import("sequence_outcomes.zig");
pub const Outcome = outcomes.Outcome;
pub const Preparation = struct {
    request: @import("antfly_local_sources").system_catalog_domain.Request,
    nonce: [16]u8,
    command_fence: ?@import("command_fence.zig").Fence = null,
    view: ?@import("views.zig").Request = null,
    relation: ?@import("relations.zig").Intent = null,
    security_label: ?@import("security_labels.zig").Intent = null,

    pub fn nativeJsonSkipField(self: Preparation, comptime field: []const u8) bool {
        return std.mem.eql(u8, field, "security_label") and self.security_label == null;
    }

    pub fn jsonStringify(self: Preparation, writer: anytype) @TypeOf(writer.*).Error!void {
        try @import("antfly_local_sources").storage_db_relational_integrity_json.write(self, writer);
    }

    /// Remote preparation carries its original fence in the authenticated
    /// request body. In-process callers additionally pin it in their context.
    /// This read does not authorize an effect: native admission independently
    /// joins this exact fence to the live command before applying the DDL.
    pub fn requireCommandFence(self: Preparation, current: ?*const @import("command_fence.zig").Fence) !void {
        if (self.command_fence) |fence| try fence.validate();
        if (current) |fence| {
            try fence.validate();
            if (!std.meta.eql(self.command_fence, @as(?@import("command_fence.zig").Fence, fence.*))) return error.InvalidCatalogMutation;
        }
    }
};
pub const Admission = struct {
    request: outcomes.Admission,
    incarnation: [16]u8,
    pub fn validate(self: @This()) !void {
        try self.request.validate();
        if (std.mem.allEqual(u8, &self.incarnation, 0)) return error.InvalidCatalogMutation;
    }
};
/// Authorization labels are part of the retained native digest, not a token's
/// unauthenticated description of some other resource's outcome.
pub const Target = struct {
    kind: @import("antfly_local_sources").system_catalog_domain.Kind,
    action: @import("antfly_local_sources").system_catalog_domain.Action,
    database: []const u8,
    namespace: []const u8,
    name: []const u8,
    table_id: u64,
    pub fn validateLabels(self: @This()) !void {
        const domain = @import("antfly_local_sources").system_catalog_domain;
        switch (self.kind) {
            .table, .database, .namespace, .tablespace, .query_source, .view, .collation => {},
            .publication, .subscription => if (self.action != .create and self.action != .alter and self.action != .drop) return error.InvalidCatalogMutation,
            .routine => if (self.action != .alter) return error.InvalidCatalogMutation,
            else => return error.InvalidCatalogMutation,
        }
        try domain.validateResourceName(self.kind, self.name);
        try domain.validateName(self.database);
        try domain.validateName(self.namespace);
    }
    pub fn validate(self: @This()) !void {
        try self.validateLabels();
        if (self.kind != .table and self.table_id != 0) return error.InvalidCatalogMutation;
        if (self.kind == .table and (self.action == .create or self.action == .drop) and self.table_id == 0) return error.InvalidCatalogMutation;
    }
};
pub const Observation = struct {
    admission: Admission,
    target: Target,
    expected_revision: u64,
    revision_delta: u1 = 1,
    digest: [32]u8,
    pub fn validate(self: @This()) !void {
        try self.admission.validate();
        try self.target.validate();
        if (self.expected_revision == std.math.maxInt(u64) and self.revision_delta != 0) return error.InvalidCatalogMutation;
        if (std.mem.allEqual(u8, &self.digest, 0)) return error.InvalidCatalogMutation;
    }
};
const Command = @import("../metadata/storage/raft_apply_contract.zig").SystemCatalogCommand;
fn hash(tag: []const u8, value: anytype) ![32]u8 {
    return canonicalDigest(tag, value);
}
pub fn canonicalDigest(tag: []const u8, value: anytype) ![32]u8 {
    var state = std.crypto.hash.sha2.Sha256.init(.{});
    state.update(tag);
    var buffer: [4096]u8 = undefined;
    var count = std.Io.Writer.Discarding.init(&.{});
    var hashing = std.Io.Writer.Hashed(std.crypto.hash.sha2.Sha256).initHasher(&count.writer, state, &buffer);
    try std.json.Stringify.value(value, .{}, &hashing.writer);
    try hashing.writer.flush();
    if (count.fullCount() > @import("antfly_local_sources").system_catalog_domain.max_command_bytes) return error.CatalogCommandTooLarge;
    return hashing.hasher.finalResult();
}

fn requirePublicationEnvelope(command: Command) !void {
    inline for (@typeInfo(Command).@"struct".field_names) |field| {
        if (comptime std.mem.eql(u8, field, "version") or std.mem.eql(u8, field, "expected_revision") or
            std.mem.eql(u8, field, "mutation") or std.mem.eql(u8, field, "sql_catalog_admission") or
            std.mem.eql(u8, field, "sql_publication_ddl") or std.mem.eql(u8, field, "sql_publication_advance") or std.mem.eql(u8, field, "sql_publication_collection_ack") or std.mem.eql(u8, field, "sql_publication_slot_control")) continue;
        const value = @field(command, field);
        switch (@typeInfo(@TypeOf(value))) {
            .optional => if (value != null) return error.InvalidCatalogMutation,
            .pointer => if (value.len != 0) return error.InvalidCatalogMutation,
            else => @compileError("publication command field requires explicit admission"),
        }
    }
}

pub fn publicationCollectionAckCommand(ack: @import("../api/logical_replication_publisher_attestation.zig").CollectionReceipt) Command {
    return .{ .expected_revision = 0, .mutation = .{ .kind = .publication, .action = .alter, .name = "publication_collection" }, .sql_publication_collection_ack = ack };
}

pub fn publicationSlotControlCommand(request: @import("replication/decision_journal.zig").ControlRequest) Command {
    return .{ .expected_revision = 0, .mutation = .{ .kind = .publication, .action = .alter, .name = "publication_slot_control" }, .sql_publication_slot_control = request };
}

pub fn validate(command: Command) !void {
    if (command.sql_publication_slot_control) |request| {
        try request.validate();
        const expected = publicationSlotControlCommand(request);
        if (command.version != 1 or command.expected_revision != 0 or command.sql_publication_ddl != null or command.sql_publication_advance != null or
            command.sql_publication_collection_ack != null or command.sql_catalog_admission != null or
            !std.mem.eql(u8, &try hash("publication-envelope", command.mutation), &try hash("publication-envelope", expected.mutation)))
            return error.InvalidCatalogMutation;
        return requirePublicationEnvelope(command);
    }
    if (command.sql_publication_collection_ack) |ack| {
        const expected = publicationCollectionAckCommand(ack);
        if (command.version != 1 or command.expected_revision != 0 or command.sql_publication_ddl != null or command.sql_publication_advance != null or
            command.sql_catalog_admission != null or !std.mem.eql(u8, &try hash("publication-envelope", command.mutation), &try hash("publication-envelope", expected.mutation)))
            return error.InvalidCatalogMutation;
        return requirePublicationEnvelope(command);
    }
    if (command.sql_publication_advance) |advance| {
        try advance.validate();
        const expected = publicationAdvanceCommand(advance);
        if (command.version != 1 or command.expected_revision != 0 or command.sql_catalog_admission != null or
            command.sql_publication_ddl != null or !std.mem.eql(u8, &try hash("publication-envelope", command.mutation), &try hash("publication-envelope", expected.mutation)))
            return error.InvalidCatalogMutation;
        return requirePublicationEnvelope(command);
    }
    if (command.mutation.kind == .publication or command.sql_publication_ddl != null) {
        const request = command.sql_publication_ddl orelse return error.InvalidCatalogMutation;
        const admission = command.sql_catalog_admission orelse return error.InvalidCatalogMutation;
        try request.validate();
        try admission.validate();
        const expected = publicationCommand(command.expected_revision, request);
        if (command.version != 1 or request.kind() != .publication or
            !std.meta.eql(admission, expected.sql_catalog_admission.?) or
            !std.mem.eql(u8, &try hash("publication-envelope", command.mutation), &try hash("publication-envelope", expected.mutation)))
            return error.InvalidCatalogMutation;
        return requirePublicationEnvelope(command);
    }
    if (command.mutation.kind == .subscription or command.sql_subscription_ddl != null) {
        if (command.version != 1 or command.mutation.kind != .subscription or command.sql_subscription_ddl == null or (command.mutation.action != .create and command.mutation.action != .alter and command.mutation.action != .drop)) return error.InvalidCatalogMutation;
        try (command.sql_catalog_admission orelse return error.InvalidCatalogMutation).validate();
        inline for (@typeInfo(Command).@"struct".field_names) |field| {
            if (comptime std.mem.eql(u8, field, "version") or std.mem.eql(u8, field, "expected_revision") or std.mem.eql(u8, field, "mutation") or std.mem.eql(u8, field, "sql_catalog_admission") or std.mem.eql(u8, field, "sql_subscription_ddl")) continue;
            const value = @field(command, field);
            switch (@typeInfo(@TypeOf(value))) {
                .optional => if (value != null) return error.InvalidCatalogMutation,
                .pointer => if (value.len != 0) return error.InvalidCatalogMutation,
                else => @compileError("subscription command field requires explicit admission"),
            }
        }
        return;
    }

    if (command.mutation.kind == .collation or command.sql_collation_ddl != null) {
        if (command.mutation.kind != .collation or command.sql_collation_ddl == null or command.version != 1) return error.InvalidCatalogMutation;
        inline for (@typeInfo(Command).@"struct".field_names) |field| {
            if (comptime std.mem.eql(u8, field, "sql_collation_ddl") or @import("security_labels.zig").isEnvelopeField(field) and !std.mem.eql(u8, field, "sql_security_label")) continue;
            const value = @field(command, field);
            switch (@typeInfo(@TypeOf(value))) {
                .optional => if (value != null) return error.InvalidCatalogMutation,
                .pointer => if (value.len != 0) return error.InvalidCatalogMutation,
                else => @compileError("collation command field requires explicit admission"),
            }
        }
        try (command.sql_catalog_admission orelse return error.InvalidCatalogMutation).validate();
        switch (command.mutation.action) {
            .create, .rename, .drop => {},
            else => return error.InvalidCatalogMutation,
        }
        if (command.mutation.table_id != 0 or command.mutation.storage_name.len != 0) return error.InvalidCatalogMutation;
        return;
    }
    if (command.sql_security_label != null) return @import("security_labels.zig").validateCommand(command);
    switch (command.mutation.kind) {
        .table, .database, .namespace, .tablespace, .query_source, .view => {},
        // These have their own typed native journals and preparation proofs.
        else => return error.InvalidCatalogMutation,
    }
    try (command.sql_catalog_admission orelse return error.InvalidCatalogMutation).validate();
    if (command.sql_native_index != null or command.sql_authorization != null or command.sql_type != null or command.sql_cast != null or command.sql_routine != null or command.sql_sequence != null) return error.InvalidCatalogMutation;
    if (command.version != 1 and command.version != 2 and command.version != 3 and command.version != Command.creation_sources_version) return error.InvalidCatalogMutation;
    try command.validateCreationSources();
    if (command.sql_relation) |relation| {
        try relation.validate();
        if (relation.change == .sql_index_retirement and command.sql_catalog_admission.?.request.command_fence == null) return error.InvalidCatalogMutation;
        const expected = @import("relations.zig").mutation(relation.guard(), relation.action());
        if (command.version != 1 or command.sql_view != null or command.topology != null or command.placement_update != null or command.constraint_name_admission != null or command.column_sequences.len != 0 or !std.mem.eql(u8, &command.sql_catalog_admission.?.incarnation, &relation.guard().incarnation) or !std.mem.eql(u8, &try hash("antfly:sql-catalog-intent:v1", command.mutation), &try hash("antfly:sql-catalog-intent:v1", expected))) return error.InvalidCatalogMutation;
    }
    if (command.sql_view) |view| {
        try view.validate();
        const expected = @import("views.zig").command(.{ .expected_revision = command.expected_revision, .mutation = view });
        if (!std.mem.eql(u8, &try hash("antfly:sql-catalog-intent:v1", command.mutation), &try hash("antfly:sql-catalog-intent:v1", expected.mutation)) or command.version != 2 or command.topology != null or command.placement_update != null or command.column_sequences.len != 0 or command.constraint_name_admission != null or command.mutation.table_id != 0 or command.mutation.storage_name.len != 0) return error.InvalidCatalogMutation;
    } else if (command.mutation.kind == .view) return error.InvalidCatalogMutation;
}

pub fn subscriptionDecoderVersion(command: Command) u16 {
    const features: @import("replication/logical_replication.zig").SubscriptionFeatures = .{
        .apply = command.sql_subscription_ddl.?.subscription_apply,
        .credential_issuer = command.sql_subscription_ddl.?.subscription_credential_issuer,
    };
    return features.decoderVersion();
}
pub fn publicationAdvanceCommand(request: @import("replication/installation.zig").Command) Command {
    return .{ .expected_revision = 0, .mutation = .{ .kind = .publication, .action = .alter, .name = "publication_capture" }, .sql_publication_advance = request };
}

pub fn publicationCommand(revision: u64, request: @import("replication/logical_replication.zig").Request) Command {
    return .{
        .expected_revision = revision,
        .mutation = .{
            .kind = .publication,
            .database = request.database,
            .name = request.name,
            .expected_parent_id = request.database_id,
            .action = switch (request.operation) {
                .create_publication => .create,
                .alter_publication => .alter,
                .drop_publication => .drop,
                else => .create,
            },
        },
        .sql_publication_ddl = request,
        .sql_catalog_admission = .{ .request = request.admission, .incarnation = request.incarnation },
    };
}

pub fn observation(_: A, command: Command) !Observation {
    try validate(command);
    const result: Observation = .{ .admission = command.sql_catalog_admission.?, .target = .{ .kind = command.mutation.kind, .action = command.mutation.action, .database = command.mutation.database, .namespace = command.mutation.namespace, .name = command.mutation.name, .table_id = if (command.mutation.kind == .table) command.mutation.table_id else 0 }, .expected_revision = command.expected_revision, .revision_delta = if (command.sql_relation != null and command.sql_relation.?.action() == .comment) 0 else 1, .digest = try hash("antfly:sql-catalog-command:v1", command) };
    try result.validate();
    return result;
}
pub fn matchesIntent(_: A, prepared: @import("antfly_local_sources").system_catalog_domain.Mutation, requested: @import("antfly_local_sources").system_catalog_domain.Mutation) !bool {
    var logical = prepared;
    logical.table_id = requested.table_id;
    logical.storage_name = requested.storage_name;
    return std.mem.eql(u8, &try hash("antfly:sql-catalog-intent:v1", logical), &try hash("antfly:sql-catalog-intent:v1", requested));
}
pub fn matchesViewIntent(_: A, prepared: ?@import("views.zig").Mutation, requested: ?@import("views.zig").Mutation) !bool {
    return std.mem.eql(u8, &try hash("antfly:sql-view-intent:v1", prepared), &try hash("antfly:sql-view-intent:v1", requested));
}
/// Collation DDL pins the lookup revision and the journal head on both
/// clustered and standalone metadata owners.
pub fn prepareSubscriptionDdl(alloc: A, store: anytype, group: u64, preparation: Preparation) ![]u8 {
    const request = preparation.request;
    try request.validateBinding();
    if (preparation.relation != null or preparation.view != null or preparation.security_label != null or
        request.create_table_json != null or request.physical_name != null or request.generated_constraint_names.len != 0 or request.column_sequences.len != 0)
        return error.InvalidCatalogMutation;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const features = try @import("replication/logical_replication.zig").subscriptionFeatures(arena.allocator(), request.mutation);
    const cut = try store.systemCatalogAdmission(arena.allocator(), group, request.mutation);
    const command: Command = .{
        .expected_revision = cut.meta.revision,
        .mutation = request.mutation,
        .sql_subscription_ddl = .{ .subscription_apply = features.apply, .subscription_credential_issuer = features.credential_issuer },
        .sql_catalog_admission = .{
            .request = .{ .nonce = preparation.nonce, .head = cut.meta.sequence_outcome_head orelse 0, .command_fence = preparation.command_fence },
            .incarnation = cut.incarnation,
        },
    };
    try validate(command);
    const preview = try store.prepareSystemCatalogResult(arena.allocator(), group, command);
    arena.allocator().free(preview);
    const bytes = try std.json.Stringify.valueAlloc(alloc, command, .{});
    errdefer alloc.free(bytes);
    if (bytes.len > @import("antfly_local_sources").system_catalog_domain.max_command_bytes) return error.CatalogCommandTooLarge;
    return bytes;
}

pub fn prepareCollation(alloc: A, store: anytype, group: u64, preparation: Preparation) ![]u8 {
    const request = preparation.request;
    try request.validateBinding();
    if (request.mutation.kind != .collation or preparation.relation != null or preparation.view != null or preparation.security_label != null or
        request.create_table_json != null or request.physical_name != null or request.generated_constraint_names.len != 0 or request.column_sequences.len != 0)
        return error.InvalidCatalogMutation;
    const revision = request.collation_revision orelse return error.InvalidCatalogMutation;
    const cut = try store.systemCatalogAdmission(alloc, group, request.mutation);
    if (cut.meta.revision != revision) return error.CatalogGenerationChanged;
    const command: @import("../metadata/storage/raft_apply_contract.zig").SystemCatalogCommand = .{
        .expected_revision = revision,
        .mutation = request.mutation,
        .sql_collation_ddl = .{},
        .sql_catalog_admission = .{
            .request = .{ .nonce = preparation.nonce, .head = cut.meta.sequence_outcome_head orelse 0, .command_fence = preparation.command_fence },
            .incarnation = cut.incarnation,
        },
    };
    try validate(command);
    const preview = try store.prepareSystemCatalogResult(alloc, group, command);
    alloc.free(preview);
    const bytes = try std.json.Stringify.valueAlloc(alloc, command, .{});
    errdefer alloc.free(bytes);
    if (bytes.len > @import("antfly_local_sources").system_catalog_domain.max_command_bytes) return error.CatalogCommandTooLarge;
    return bytes;
}

/// One read cut binds the immutable view intent to the native journal head.
/// Publication repeats all semantic checks against its expected revision.
pub fn prepareView(alloc: A, store: anytype, group: u64, request: Preparation) ![]u8 {
    const view = request.view orelse return error.InvalidCatalogMutation;
    const cut = try store.systemCatalogAdmission(alloc, group, request.request.mutation);
    if (cut.meta.revision != view.expected_revision) return error.CatalogGenerationChanged;
    var command = @import("views.zig").command(view);
    if (!try matchesIntent(alloc, command.mutation, request.request.mutation)) return error.InvalidCatalogMutation;
    command.sql_catalog_admission = .{ .request = .{ .nonce = request.nonce, .head = cut.meta.sequence_outcome_head orelse 0, .command_fence = request.command_fence }, .incarnation = cut.incarnation };
    try validate(command);
    if (view.mutation.operation == .publish and view.mutation.operation.publish.definition.requiredFormat() >= 3) {
        // The caller can safely retry a missing owner proof at preparation.
        // The reducer rechecks the proof before changing catalog state.
        const preview = try store.prepareSystemCatalogResult(alloc, group, command);
        alloc.free(preview);
    }
    const bytes = try std.json.Stringify.valueAlloc(alloc, command, .{});
    errdefer alloc.free(bytes);
    if (bytes.len > @import("antfly_local_sources").system_catalog_domain.max_command_bytes) return error.CatalogCommandTooLarge;
    return bytes;
}

pub fn boundDigest(_: A, request: Observation) ![32]u8 {
    try request.validate();
    return hash("antfly:sql-catalog-outcome:v1", request);
}

test "SQL command fence catalog identity binds the whole prepared command without duplicating intent" {
    const a = std.testing.allocator;
    const command: Command = .{ .expected_revision = 9, .mutation = .{ .kind = .namespace, .action = .create, .name = "scoped" }, .sql_catalog_admission = .{ .request = .{ .nonce = @splat(1), .head = 4 }, .incarnation = @splat(2) } };
    const Probe = struct {
        fn run(alloc: A, value: Command) !void {
            const original = try observation(alloc, value);
            const digest = try boundDigest(alloc, original);
            const bytes = try std.json.Stringify.valueAlloc(alloc, value, .{});
            defer alloc.free(bytes);
            var decoded = try std.json.parseFromSlice(Command, alloc, bytes, .{});
            defer decoded.deinit();
            try std.testing.expectEqualDeep(original, try observation(alloc, decoded.value));
            for (0..6) |field| {
                var different = value;
                switch (field) {
                    0 => different.mutation.name = "other",
                    1 => different.expected_revision += 1,
                    2 => different.sql_catalog_admission.?.request.nonce = @splat(3),
                    3 => different.sql_catalog_admission.?.request.head += 1,
                    4 => different.sql_catalog_admission.?.incarnation = @splat(4),
                    5 => different.mutation.description = "changed",
                    else => unreachable,
                }
                try std.testing.expect(!std.mem.eql(u8, &digest, &try boundDigest(alloc, try observation(alloc, different))));
            }
            var invalid = value;
            invalid.sql_catalog_admission = null;
            try std.testing.expectError(error.InvalidCatalogMutation, observation(alloc, invalid));
            invalid = value;
            invalid.sql_catalog_admission.?.incarnation = @splat(0);
            try std.testing.expectError(error.InvalidCatalogMutation, observation(alloc, invalid));
        }
    };
    try std.testing.checkAllAllocationFailures(a, Probe.run, .{command});
}

test "SQL command fence catalog hashing streams large canonical definitions with zero heap allocation" {
    const a = std.testing.allocator;
    const payload = try a.alloc(u8, 1024 * 1024);
    defer a.free(payload);
    @memset(payload, 'a');
    const command: Command = .{ .expected_revision = 1, .mutation = .{ .kind = .query_source, .action = .create, .name = "source", .source_json = payload }, .sql_catalog_admission = .{ .request = .{ .nonce = @splat(1), .head = 0 }, .incarnation = @splat(2) } };
    const observed = try observation(std.testing.failing_allocator, command);
    const bytes = try std.json.Stringify.valueAlloc(a, command, .{});
    defer a.free(bytes);
    var reference = std.crypto.hash.sha2.Sha256.init(.{});
    reference.update("antfly:sql-catalog-command:v1");
    reference.update(bytes);
    try std.testing.expectEqualDeep(reference.finalResult(), observed.digest);
    _ = try boundDigest(std.testing.failing_allocator, observed);
    const too_large = try a.alloc(u8, @import("antfly_local_sources").system_catalog_domain.max_command_bytes);
    defer a.free(too_large);
    @memset(too_large, 'a');
    var invalid = command;
    invalid.mutation.source_json = too_large;
    try std.testing.expectError(error.CatalogCommandTooLarge, observation(std.testing.failing_allocator, invalid));
}

test "SQL command fence view journal serialization binds definitions and rejects mixed envelopes" {
    const a = std.testing.allocator;
    var command = @import("views.zig").command(.{ .expected_revision = 7, .mutation = .{ .target = .{ .table = "retained" }, .operation = .{ .publish = .{ .definition = .{
        .format = 1,
        .query = "SELECT 1::BIGINT AS id",
        .owner = .auth_disabled,
        .security = .invoker,
        .security_barrier = true,
        .catalog_revision = null,
        .setting_epoch = null,
        .columns = &.{.{ .name = "id", .type = .integer, .element_type = .int64 }},
        .sources = &.{},
    } } } } });
    command.sql_catalog_admission = .{ .request = .{ .nonce = @splat(1), .head = 0 }, .incarnation = @splat(2) };
    const original = try observation(std.testing.failing_allocator, command);
    const bytes = try std.json.Stringify.valueAlloc(a, command, .{});
    defer a.free(bytes);
    var decoded = try std.json.parseFromSlice(Command, a, bytes, .{});
    defer decoded.deinit();
    try std.testing.expectEqualDeep(original, try observation(std.testing.failing_allocator, decoded.value));
    try std.testing.expect(decoded.value.sql_view != null);
    var altered = command;
    altered.sql_view.?.operation.publish.definition.query = "SELECT 2::BIGINT AS id";
    try std.testing.expect(!try matchesViewIntent(std.testing.failing_allocator, command.sql_view, altered.sql_view));
    try std.testing.expect(!std.mem.eql(u8, &original.digest, &(try observation(std.testing.failing_allocator, altered)).digest));
    altered = command;
    altered.mutation.name = "substituted";
    try std.testing.expectError(error.InvalidCatalogMutation, observation(a, altered));
    altered = command;
    altered.mutation.table_id = 8;
    try std.testing.expectError(error.InvalidCatalogMutation, observation(a, altered));
    altered = command;
    altered.sql_view = null;
    try std.testing.expectError(error.InvalidCatalogMutation, observation(a, altered));
}

test "SQL command fence relation packets bind full records and annotation epoch policy without heap hashing" {
    const a = std.testing.allocator;
    const relations = @import("relations.zig");
    const guard: @import("antfly_local_sources").system_catalog_domain.RelationMutationGuard = .{ .target = .{ .name = "rows" }, .logical_table = "rows", .owner = .{ .kind = .table, .table_id = 7, .schema_version = 1, .schema_digest = @splat(1) }, .incarnation = @splat(2) };
    const table: @import("../metadata/table_manager.zig").TableRecord = .{ .table_id = 7, .name = "table:7", .schema_json = "{\"version\":1}" };
    const intent: relations.Intent = .{ .description = .{ .guard = guard, .description = "a note" } };
    const command: Command = .{ .expected_revision = 8, .mutation = relations.mutation(guard, .comment), .sql_relation = .{ .intent_digest = try intent.digest(), .change = .{ .description = .{ .guard = guard, .expected = try relations.tableDigest(table), .value = "a note" } } }, .sql_catalog_admission = .{ .request = .{ .nonce = @splat(4), .head = 0 }, .incarnation = @splat(2) } };
    try std.testing.expect(try command.sql_relation.?.matches(intent));
    var foreign = command.sql_relation.?;
    foreign.change.description.value = "different text with the same claimed digest";
    try std.testing.expect(!try foreign.matches(intent));
    const observed = try observation(std.testing.failing_allocator, command);
    try std.testing.expectEqual(@as(u1, 0), observed.revision_delta);
    const bytes = try std.json.Stringify.valueAlloc(a, command, .{});
    defer a.free(bytes);
    try std.testing.expect(bytes.len < 4096);
    const large_schema = try a.alloc(u8, 64 * 1024);
    defer a.free(large_schema);
    @memset(large_schema, ' ');
    @memcpy(large_schema[large_schema.len - table.schema_json.len ..], table.schema_json);
    var large_table = table;
    large_table.schema_json = large_schema;
    var large_command = command;
    large_command.sql_relation.?.change.description.expected = try relations.tableDigest(large_table);
    const compact = try std.json.Stringify.valueAlloc(a, large_command, .{});
    defer a.free(compact);
    try std.testing.expect(compact.len < 4096);
    const complete = try std.json.Stringify.valueAlloc(a, large_table, .{});
    defer a.free(complete);
    try std.testing.expect(complete.len > 64 * 1024);
    var parsed = try std.json.parseFromSlice(Command, a, bytes, .{});
    defer parsed.deinit();
    try std.testing.expectEqualDeep(observed, try observation(std.testing.failing_allocator, parsed.value));
    var substituted = observed;
    substituted.revision_delta = 1;
    try std.testing.expect(!std.mem.eql(u8, &try boundDigest(a, observed), &try boundDigest(a, substituted)));
    var different = table;
    different.full_text_read_index = "changed-source";
    try std.testing.expect(!std.mem.eql(u8, &try relations.tableDigest(table), &try relations.tableDigest(different)));
    different = table;
    different.sql_native_indexes_json = "[\"changed-name\"]";
    try std.testing.expect(!std.mem.eql(u8, &try relations.tableDigest(table), &try relations.tableDigest(different)));
}
