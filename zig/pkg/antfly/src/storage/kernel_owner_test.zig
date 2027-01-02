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

const hot_standby_write_gate_adapter = @import("../replication/hot_standby/write_gate.zig");
const hot_standby_publisher_adapter = @import("hot_standby/db_commit.zig");
const std = @import("std");
const abi = @import("kernel_owner_abi");
const error_identity = @import("kernel_error_identity");
const local_query_client = @import("local_query_client");
const client = @import("kernel_owner_client.zig");
const wal_client = @import("kernel_wal_client.zig");
const data_apply_client = @import("data_raft_apply_client.zig");
const metadata_apply_client = @import("metadata_raft_apply_client.zig");

const applyCommittedOwnerEntry = @import("committed_entry_fixture.zig").apply;

test "compiled plan admission requires authority on owners without grouped sources" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    var owner = try client.Owner.open(.{
        .path = .fromSlice(path),
        .table_name = .fromSlice("docs"),
        .group_id = 7001,
        .has_identity_namespace = 1,
        .identity_table_id = 7,
        .identity_shard_id = 11,
        .identity_range_id = 13,
        .schema_json = .fromSlice("{}"),
        .indexes_json = .fromSlice("{}"),
    });
    defer owner.deinit();
    const namespace = @import("antfly_local_sources").storage_db_online_source_contract.namespaceBytes(.{ .table_id = 7, .shard_id = 11, .range_id = 13 });
    try std.testing.expect(!try owner.preflightWriteAdmissionJson("docs", ""));
    try std.testing.expectError(error.ArtifactCatalogDrift, owner.preflightPlanAdmission("docs", .{ .namespace = namespace, .epoch = 1, .catalog_digest = @splat(255) }));
    try std.testing.expectError(error.IdentityNamespaceMismatch, owner.preflightPlanAdmission("docs", .{ .namespace = @splat(255), .epoch = std.math.maxInt(u64), .catalog_digest = @splat(255) }));
    var flags: u8 = 0;
    const oversized: [513]u8 = @splat(0);
    for ([_][]const u8{ "", "{}", &oversized }) |invalid| {
        try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_owner_preflight_write_admission(owner.handle, &.{
            .version = abi.plan_admission_version,
            .table_name = .fromSlice("docs"),
            .request_json = .fromSlice(invalid),
        }, &flags));
    }
    try owner.preflightWriteAdmission("docs");
}

test "compiled ordered history grant observations preserve scope and survive reopen" {
    const a = std.testing.allocator;
    const source = @import("antfly_local_sources").api_local_table_writes.table_write_source;
    const control = source.history_consumer;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    const options: abi.OpenRequest = .{ .path = .fromSlice(path), .table_name = .fromSlice("docs"), .group_id = 7001, .has_identity_namespace = 1, .identity_table_id = 7, .identity_shard_id = 11, .identity_range_id = 13, .schema_json = .fromSlice("{}"), .indexes_json = .fromSlice("{}") };
    var owner = try client.Owner.open(options);
    var opened = true;
    defer if (opened) owner.deinit();
    var namespace: [24]u8 = undefined;
    std.mem.writeInt(u64, namespace[0..8], 7, .big);
    std.mem.writeInt(u64, namespace[8..16], 11, .big);
    std.mem.writeInt(u64, namespace[16..24], 13, .big);
    const admission_wire = @import("antfly_local_sources").storage_history_admission_wire;
    const admission_query: admission_wire.Query = .{ .owner = .{ .metadata_group_id = 1, .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .namespace = namespace, .table_binding = @splat(3), .root_generation = 0, .group_id = 7001, .topology_epoch = 1 } };
    try std.testing.expectError(error.ChangefeedCapabilityUnsupported, owner.historyAdmission(a, "docs", admission_query));
    var grant: control.Grant = .{ .namespace = namespace, .authority = @splat(1), .consumer = @splat(2), .definition = @splat(3), .sequence = 1, .expires_at_seconds = 1000, .policy_revision = 1 };
    const identity = control.GrantIdentity.fromGrant(grant);
    try std.testing.expectError(error.InvalidHistoryAdmission, owner.orderedHistoryGrant(a, "docs", identity, 0));
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, owner.orderedHistoryGrant(a, "docs", identity, 1));
    var invalid = grant;
    invalid.limit = 1;
    const invalid_json = try std.json.Stringify.valueAlloc(a, control.Command{ .enroll = invalid }, .{});
    defer a.free(invalid_json);
    var rejected = try owner.orderedHistoryControlJson("docs", invalid_json, 1, 1);
    rejected.deinit();
    try std.testing.expectEqual(.unbound, try owner.orderedHistoryGrant(a, "docs", identity, 1));
    const enrollment = try std.json.Stringify.valueAlloc(a, control.Command{ .enroll = grant }, .{});
    defer a.free(enrollment);
    var enrolled = try owner.orderedHistoryControlJson("docs", enrollment, 1, 2);
    enrolled.deinit();
    const active = try owner.orderedHistoryGrant(a, "docs", identity, 2);
    const decision_wire = @import("antfly_local_sources").storage_history_decision_wire;
    const decision_query: decision_wire.Query = .{ .owner = admission_query.owner, .transaction_id = @splat(89), .minimum_applied_index = 2 };
    var absent_decision = try owner.historyDecision(a, "docs", decision_query);
    defer absent_decision.deinit();
    try std.testing.expect(absent_decision.value.decision == null);
    try std.testing.expectEqual(@as(u64, 2), absent_decision.value.cut.index);
    var lagged_decision = decision_query;
    lagged_decision.minimum_applied_index = 3;
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, owner.historyDecision(a, "docs", lagged_decision));
    lagged_decision = decision_query;
    lagged_decision.owner.root_generation += 1;
    try std.testing.expectError(error.HistoryResynchronizationRequired, owner.historyDecision(a, "docs", lagged_decision));
    const qualified_admission = try owner.historyAdmission(a, "docs", admission_query);
    try qualified_admission.validate(admission_query);
    try std.testing.expectEqual(@as(u64, 1), qualified_admission.cut.term);
    try std.testing.expectEqual(@as(u64, 2), qualified_admission.cut.index);
    try std.testing.expectEqual(grant.limit, qualified_admission.retention_limit_bytes);
    try std.testing.expectEqualDeep(qualified_admission, try owner.historyAdmission(a, "docs", admission_query));
    var changed_admission = admission_query;
    changed_admission.minimum_applied_index = 3;
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, owner.historyAdmission(a, "docs", changed_admission));
    changed_admission = admission_query;
    changed_admission.owner.root_generation += 1;
    try std.testing.expectError(error.HistoryResynchronizationRequired, owner.historyAdmission(a, "docs", changed_admission));
    changed_admission = admission_query;
    changed_admission.owner.namespace[0] ^= 1;
    try std.testing.expectError(error.HistoryResynchronizationRequired, owner.historyAdmission(a, "docs", changed_admission));
    try std.testing.expectEqual(@as(u64, 1), active.active.consumer.epoch);
    const resolution_request: source.history_resolution_wire.Request = .{ .authority = .raft, .namespace = namespace, .transaction_id = @splat(9), .owner_fence = @splat(4), .manifest_digest = @splat(5), .commit_version = 6, .minimum_applied_index = 2 };
    const absent_resolution = try owner.historyResolution(a, "docs", resolution_request);
    try std.testing.expect(absent_resolution.resolution == null);
    try std.testing.expectEqual(@as(u64, 2), absent_resolution.cut.index);
    const history = @import("antfly_local_sources").storage_committed_history;
    const publication_query: history.CompletionPublicationQuery = .{ .owner = .{ .metadata_group_id = 1, .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .namespace = namespace, .table_binding = @splat(2), .root_generation = 0, .group_id = 7001, .topology_epoch = 1 }, .transaction_id = @splat(9), .manifest_digest = @splat(5), .commit_version = 6, .minimum_applied_index = 2 };
    const absent_publication = try owner.historyPublication(a, "docs", publication_query);
    try absent_publication.validate(publication_query);
    try std.testing.expect(absent_publication.publication == null);
    try std.testing.expectEqual(@as(u64, 2), absent_publication.cut.index);
    var invalid_publication = publication_query;
    invalid_publication.minimum_applied_index = 3;
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, owner.historyPublication(a, "docs", invalid_publication));
    invalid_publication = publication_query;
    invalid_publication.owner.root_generation += 1;
    try std.testing.expectError(error.HistoryResynchronizationRequired, owner.historyPublication(a, "docs", invalid_publication));
    var ahead_resolution = resolution_request;
    ahead_resolution.minimum_applied_index = 3;
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, owner.historyResolution(a, "docs", ahead_resolution));
    ahead_resolution = resolution_request;
    ahead_resolution.namespace[0] ^= 1;
    try std.testing.expectError(error.HistoryResynchronizationRequired, owner.historyResolution(a, "docs", ahead_resolution));
    ahead_resolution = resolution_request;
    ahead_resolution.authority = .native;
    ahead_resolution.minimum_applied_index = 0;
    try std.testing.expectError(error.OnlineSourceScopeChanged, owner.historyResolution(a, "docs", ahead_resolution));
    try std.testing.expectError(error.OnlineSourceScopeChanged, owner.nativeHistoryGrant(a, "docs", identity));
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, owner.orderedHistoryGrant(a, "docs", identity, 3));
    var wrong = identity;
    wrong.consumer = @splat(4);
    try std.testing.expectEqual(@as(u64, 0), (try owner.orderedHistoryGrant(a, "docs", wrong, 2)).absent);
    wrong = identity;
    wrong.sequence += 1;
    try std.testing.expectEqual(@as(u64, 1), (try owner.orderedHistoryGrant(a, "docs", wrong, 2)).other_grant.grant);
    wrong = identity;
    wrong.namespace[0] ^= 1;
    try std.testing.expectError(error.HistoryResynchronizationRequired, owner.orderedHistoryGrant(a, "docs", wrong, 2));
    wrong = identity;
    wrong.policy_revision += 1;
    try std.testing.expectError(error.HistoryConsumerConflict, owner.orderedHistoryGrant(a, "docs", wrong, 2));
    owner.deinit();
    opened = false;
    owner = try client.Owner.open(options);
    opened = true;
    try std.testing.expectEqualDeep(active, try owner.orderedHistoryGrant(a, "docs", identity, 2));
    try std.testing.expectEqualDeep(qualified_admission, try owner.historyAdmission(a, "docs", admission_query));
    try std.testing.expectEqualDeep(absent_resolution, try owner.historyResolution(a, "docs", resolution_request));
    try std.testing.expectEqualDeep(absent_publication, try owner.historyPublication(a, "docs", publication_query));
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, owner.orderedHistoryGrant(a, "docs", identity, 3));
    const retired: control.Command = .{ .retire = .{ .namespace = namespace, .authority = grant.authority, .consumer = grant.consumer, .definition = grant.definition, .sequence = 2, .grant = 1 } };
    const retirement = try std.json.Stringify.valueAlloc(a, retired, .{});
    defer a.free(retirement);
    var closed = try owner.orderedHistoryControlJson("docs", retirement, 1, 3);
    closed.deinit();
    try std.testing.expectEqual(@as(u64, 2), (try owner.orderedHistoryGrant(a, "docs", identity, 3)).retired);
    grant.sequence = 3;
    try std.testing.expectEqual(@as(u64, 2), (try owner.orderedHistoryGrant(a, "docs", control.GrantIdentity.fromGrant(grant), 3)).absent);
    const recovered = try owner.orderedHistoryOutcome(a, "docs", .{ .command = retired, .entry = .{ .term = 1, .index = 3 }, .minimum_applied_index = 3 });
    try std.testing.expect(recovered == .applied);
    var response: abi.OwnedBytes = .{};
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_owner_history_admission(owner.handle, &.{ .version = abi.abi_version - 1 }, &response));
    try std.testing.expectEqual(@as(u64, 0), response.len);
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_owner_history_admission(owner.handle, &.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice("{}") }, &response));
    try std.testing.expectEqual(@as(u64, 0), response.len);
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_owner_history_publication(owner.handle, &.{ .version = abi.abi_version - 1 }, &response));
    try std.testing.expectEqual(@as(u64, 0), response.len);
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_owner_history_publication(owner.handle, &.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice("{}") }, &response));
    try std.testing.expectEqual(@as(u64, 0), response.len);
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_owner_history_grant(owner.handle, &.{ .version = abi.abi_version - 1 }, &response));
    try std.testing.expectEqual(@as(u64, 0), response.len);
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_owner_history_resolution(owner.handle, &.{ .version = abi.abi_version - 1 }, &response));
    try std.testing.expectEqual(@as(u64, 0), response.len);
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_owner_history_resolution(owner.handle, &.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice("{}") }, &response));
    try std.testing.expectEqual(@as(u64, 0), response.len);
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_owner_history_grant(owner.handle, &.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice("{}") }, &response));
    try std.testing.expectEqual(@as(u64, 0), response.len);
    const native_path = try std.fmt.allocPrint(a, "{s}/standalone", .{path});
    defer a.free(native_path);
    var native_options = options;
    native_options.path = .fromSlice(native_path);
    native_options.online_source_authority = 2;
    var native = try client.Owner.open(native_options);
    defer native.deinit();
    // An unused root has no durable document namespace yet. A read cannot
    // provision it from the open request or manufacture an unbound grant.
    try std.testing.expectError(error.HistoryResynchronizationRequired, native.nativeHistoryGrant(a, "docs", identity));
    try std.testing.expectError(error.OnlineSourceScopeChanged, native.orderedHistoryGrant(a, "docs", identity, 1));
}

test "compiled ordered history pages preserve cut bounds and owned images across reopen" {
    const a = std.testing.allocator;
    const source = @import("antfly_local_sources").api_local_table_writes.table_write_source;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    const options: abi.OpenRequest = .{ .path = .fromSlice(path), .table_name = .fromSlice("docs"), .group_id = 7001, .has_identity_namespace = 1, .identity_table_id = 7, .identity_shard_id = 11, .identity_range_id = 13, .schema_json = .fromSlice("{}"), .indexes_json = .fromSlice("{}") };
    var owner = try client.Owner.open(options);
    var owner_open = true;
    defer if (owner_open) owner.deinit();
    var namespace: [24]u8 = undefined;
    std.mem.writeInt(u64, namespace[0..8], 7, .big);
    std.mem.writeInt(u64, namespace[8..16], 11, .big);
    std.mem.writeInt(u64, namespace[16..24], 13, .big);
    const grant: source.history_consumer.Grant = .{ .namespace = namespace, .authority = @splat(1), .sequence = 1, .consumer = @splat(2), .definition = @splat(3), .expires_at_seconds = 1000, .policy_revision = 1 };
    const enrollment = try std.json.Stringify.valueAlloc(a, source.history_consumer.Command{ .enroll = grant }, .{});
    defer a.free(enrollment);
    var enrolled = try owner.orderedHistoryControlJson("docs", enrollment, 1, 1);
    enrolled.deinit();
    var lookup: source.history_ordered.Lookup = .{ .command = .{ .enroll = grant }, .entry = .{ .term = 1, .index = 1 }, .minimum_applied_index = 1 };
    const original = try owner.orderedHistoryOutcome(a, "docs", lookup);
    try std.testing.expectEqual(@as(u64, 1), original.applied.consumer.?.epoch);

    const mutation = try @import("antfly_local_sources").api_internal_batch.encodeBatchRequest(a, .{ .writes = &.{.{ .key = "one", .value = "{\"v\":1}" }} });
    defer a.free(mutation);
    var written = try applyRaftEntryEventually(&owner, "docs", mutation, 1, 2);
    written.deinit();
    lookup.minimum_applied_index = 2;
    try std.testing.expectEqualDeep(original, try owner.orderedHistoryOutcome(a, "docs", lookup));
    var wrong = lookup;
    wrong.command.enroll.sequence += 1;
    try std.testing.expectError(error.ConflictingOrderedApplyReceipt, owner.orderedHistoryOutcome(a, "docs", wrong));
    wrong = lookup;
    wrong.entry.term += 1;
    try std.testing.expectError(error.ConflictingOrderedApplyReceipt, owner.orderedHistoryOutcome(a, "docs", wrong));
    wrong = lookup;
    wrong.minimum_applied_index = 3;
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, owner.orderedHistoryOutcome(a, "docs", wrong));
    wrong = lookup;
    wrong.entry.index = 3;
    try std.testing.expectError(error.InvalidHistoryAdmission, owner.orderedHistoryOutcome(a, "docs", wrong));

    const request: source.history_page.Request = .{ .reference = .{ .namespace = namespace, .authority = grant.authority, .consumer = grant.consumer, .epoch = 1, .grant = grant.sequence, .definition = grant.definition }, .after = .{}, .now_seconds = 100 };
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, owner.orderedHistoryPage(a, "docs", request, 3));
    try std.testing.expectError(error.InvalidHistoryAdmission, owner.orderedHistoryPage(a, "docs", request, 0));
    var small = request;
    small.max_bytes = 1;
    try std.testing.expectError(error.HistoryTooLarge, owner.orderedHistoryPage(a, "docs", small, 2));
    var expired = request;
    expired.now_seconds = grant.expires_at_seconds;
    try std.testing.expectError(error.HistoryResynchronizationRequired, owner.orderedHistoryPage(a, "docs", expired, 2));
    var page = try owner.orderedHistoryPage(a, "docs", request, 2);
    defer page.deinit();
    try std.testing.expectEqual(@as(usize, 1), page.events.len);
    try std.testing.expectEqualStrings("{\"v\":1}", page.events[0].after.?);
    owner.deinit();
    owner_open = false;
    owner = try client.Owner.open(options);
    owner_open = true;
    try std.testing.expectEqualStrings("{\"v\":1}", page.events[0].after.?);
    var replay = try owner.orderedHistoryPage(a, "docs", request, 2);
    defer replay.deinit();
    try std.testing.expectEqualDeep(page.header, replay.header);
    try std.testing.expectEqualDeep(page.events, replay.events);
    try std.testing.expectEqualDeep(page.next, replay.next);
    try std.testing.expectEqualDeep(original, try owner.orderedHistoryOutcome(a, "docs", lookup));
    // Recovery itself never advances the native entry marker.
    wrong = lookup;
    wrong.minimum_applied_index = 3;
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, owner.orderedHistoryOutcome(a, "docs", wrong));
    const rejected_command: source.history_consumer.Command = .{ .acknowledge = .{ .reference = request.reference, .previous = 0, .next = 99 } };
    const rejected_json = try std.json.Stringify.valueAlloc(a, rejected_command, .{});
    defer a.free(rejected_json);
    var rejected = try owner.orderedHistoryControlJson("docs", rejected_json, 1, 3);
    rejected.deinit();
    const recovered_rejection = try owner.orderedHistoryOutcome(a, "docs", .{ .command = rejected_command, .entry = .{ .term = 1, .index = 3 }, .minimum_applied_index = 3 });
    try std.testing.expectEqual(.checkpoint_conflict, recovered_rejection.rejected);
    lookup.minimum_applied_index = 3;
    try std.testing.expectEqual(.superseded, try owner.orderedHistoryOutcome(a, "docs", lookup));

    var response: abi.OwnedBytes = .{};
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_owner_ordered_history_page(owner.handle, &.{ .version = abi.abi_version - 1 }, &response));
    try std.testing.expectEqual(@as(u64, 0), response.len);
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_owner_ordered_history_outcome(owner.handle, &.{ .version = abi.abi_version - 1 }, &response));
    try std.testing.expectEqual(@as(u64, 0), response.len);

    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_owner_ordered_history_page(owner.handle, &.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice("{}") }, &response));
    try std.testing.expectEqual(@as(u64, 0), response.len);
}

test "borrowed document batches cross compiled owner without payload ownership transfer" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(path);
    // The shared control header keeps its own version when owner layouts
    // advance. Reject a stale nested header before opening the physical DB.
    try std.testing.expectError(error.InvalidAbiVersion, client.Owner.open(.{
        .path = .fromSlice(path),
        .table_name = .fromSlice("docs"),
        .group_id = 1,
        .initial_range_control = .{ .version = abi.query_abi_version - 1 },
    }));
    var owner = try client.Owner.open(.{ .path = .fromSlice(path), .table_name = .fromSlice("docs"), .group_id = 1 });
    defer owner.deinit();
    const document = try alloc.dupe(u8, "{\"id\":9007199254740993,\"text\":\"borrowed\"}");
    defer alloc.free(document);
    const writes = [_]abi.BorrowedDocumentWrite{.{ .key = .fromSlice("a"), .document_json = .fromSlice(document) }};
    var inserted = try owner.batchBorrowedDocuments(.{ .table_name = .fromSlice("docs"), .writes = &writes, .write_count = writes.len });
    inserted.deinit();
    @memset(document, 'x');
    var persisted = try owner.lookupJson("docs", "{\"key\":\"a\"}");
    defer persisted.deinit();
    try std.testing.expect(std.mem.indexOf(u8, persisted.bytes(), "9007199254740993") != null);

    const invalid = [_]abi.BorrowedDocumentWrite{
        .{ .key = .fromSlice("not-committed"), .document_json = .fromSlice("{}") },
        .{ .key = .fromSlice("bad"), .document_json = .fromSlice("[]") },
    };
    try std.testing.expectError(error.InvalidBatchRequest, owner.batchBorrowedDocuments(.{ .table_name = .fromSlice("docs"), .writes = &invalid, .write_count = invalid.len }));
    try std.testing.expectError(error.NotFound, owner.lookupJson("docs", "{\"key\":\"not-committed\"}"));
    var output: abi.OwnedBytes = .{};
    var failure: abi.FailureIdentity = .{};
    const invalid_status = abi.antfly_storage_owner_batch_borrowed_documents(owner.handle, &.{ .table_name = .fromSlice("docs"), .write_count = 1 }, &output, &failure);
    try error_identity.validateFailureEnvelope(invalid_status, &failure, abi.abi_version);
    try std.testing.expectEqualStrings("InvalidArgument", failure.errorName());
    try std.testing.expectEqual(@backingInt(abi.BorrowedBatchOperation.validate), failure.operation);
    try std.testing.expect(output.ptr == null);
    const old_status = abi.antfly_storage_owner_batch_borrowed_documents(owner.handle, &.{ .version = abi.abi_version - 1 }, &output, &failure);
    try error_identity.validateFailureEnvelope(old_status, &failure, abi.abi_version);
    try std.testing.expectEqualStrings("InvalidAbiVersion", failure.errorName());

    const deletes = [_]abi.BorrowedBytes{.fromSlice("a")};
    var deleted = try owner.batchBorrowedDocuments(.{ .table_name = .fromSlice("docs"), .deletes = &deletes, .delete_count = deletes.len });
    defer deleted.deinit();
    try std.testing.expect(std.mem.indexOf(u8, deleted.bytes(), "\"deleted\":1") != null);
}

test "opaque owner policy receipt controls retain verifier configuration" {
    const a = std.testing.allocator;
    var context: client.Context = .{};
    try context.ensure();
    defer context.deinit();
    for ([_]bool{ false, true }) |configured| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
        defer a.free(path);
        var owner = try client.Owner.open(.{
            .context = context.handle,
            .path = .fromSlice(path),
            .table_name = .fromSlice("rows"),
            .group_id = 72,
            .has_identity_namespace = 1,
            .identity_table_id = 7,
            .identity_shard_id = 72,
            .identity_range_id = 272,
            .row_policy_authority_secret = .fromSlice(if (configured) "01234567890123456789012345678901" else ""),
            .row_policy_authority_issuer = .fromSlice(if (configured) "test-policy-owner" else ""),
        });
        defer owner.deinit();
        try std.testing.expectError(if (configured) error.NotFound else error.RowPolicyAuthenticationRequired, owner.lookupJson("rows",
            \\{"key":"","row_policy_receipt":{"generation":1,"phase":"pending_install"}}
        ));
    }
}

test "opaque owner retained relational read crosses checked archive boundary" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(path);
    var context: client.Context = .{};
    try context.ensure();
    defer context.deinit();
    var owner = try client.Owner.open(.{
        .context = context.handle,
        .path = .fromSlice(path),
        .table_name = .fromSlice("rows"),
        .group_id = 72,
        .has_identity_namespace = 1,
        .identity_table_id = 7,
        .identity_shard_id = 172,
        .identity_range_id = 272,
        .schema_json = .fromSlice(
            \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
        ),
    });
    defer owner.deinit();
    var inserted = try owner.batchJson("rows",
        \\{"inserts":{"a":{"id":9007199254740993},"b":{"id":42}},"sync_level":"write"}
    );
    inserted.deinit();
    const provider = try @import("relational_read_provider.zig").acquire(owner.handle);
    const view = try provider.open(alloc, "rows", "", "", .{ .relational_query = .{ .schema_version = 1, .fields = &.{"id"} }, .limit = 1 });
    defer view.deinit();
    const normalized = try view.normalize(alloc, &.{.{ .key = "c", .value = "{\"id\":9007199254740993}" }});
    defer {
        for (normalized) |row| {
            alloc.free(row.key);
            alloc.free(row.value);
            for (row.json_null_fields) |field| alloc.free(field);
            if (row.json_null_fields.len != 0) alloc.free(row.json_null_fields);
        }
        alloc.free(normalized);
    }
    try std.testing.expectEqual(@as(usize, 1), normalized.len);
    try std.testing.expectEqualStrings("c", normalized[0].key);
    try std.testing.expect(std.mem.indexOf(u8, normalized[0].value, "9007199254740993") != null);
    var first = try view.next(alloc, 1);
    defer first.deinit();
    try std.testing.expectEqual(@as(usize, 1), first.rows.len);
    try std.testing.expectEqualStrings("a", first.rows[0].id);
    try std.testing.expect(first.rows[0].typed_cells != null and first.rows[0].value == .null);
    try std.testing.expectEqual(@as(i64, 9007199254740993), (try first.rows[0].cell("id")).value.integer);
    try std.testing.expect(first.after != null);
    var updated = try owner.batchJson("rows",
        \\{"inserts":{"b":{"id":99}},"sync_level":"write"}
    );
    updated.deinit();
    var second = try view.next(alloc, 1);
    defer second.deinit();
    try std.testing.expectEqual(@as(usize, 1), second.rows.len);
    try std.testing.expectEqualStrings("b", second.rows[0].id);
    try std.testing.expectEqual(@as(i64, 42), (try second.rows[0].cell("id")).value.integer);
    var end = try view.next(alloc, 1);
    defer end.deinit();
    try std.testing.expectEqual(@as(usize, 0), end.rows.len);
    try std.testing.expect(end.after == null);
    try std.testing.expectError(error.PreparedGenerationChanged, provider.open(alloc, "rows", "", "", .{ .relational_query = .{ .schema_version = 2, .fields = &.{} }, .limit = 1 }));
}

test "opaque owner conditional writes retain version and digest fences" {
    const alloc = std.testing.allocator;
    const batch = @import("antfly_local_sources").api_internal_batch;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    var owner = try client.Owner.open(.{
        .path = .fromSlice(root),
        .table_name = .fromSlice("docs"),
        .group_id = 7001,
    });
    defer owner.deinit();
    var inserted = try owner.batchJson("docs",
        \\{"inserts":{"entity/ada":{"value":"original"}},"_timestamp_ns":"5000","sync_level":"write"}
    );
    inserted.deinit();
    // Both observations must cross the compiled owner boundary unchanged.
    for ([_]u64{ 4999, 5000 }) |version| {
        const encoded = try batch.encodeOwnerBatchRequest(alloc, .{
            .writes = &.{.{ .key = "entity/ada", .value = "{\"value\":\"stale\"}" }},
            .predicates = &.{.{ .key = "entity/ada", .expected_version = version, .expected_content_digest = if (version == 5000) @as([32]u8, @splat(0)) else null }},
            .sync_level = .write,
        });
        defer alloc.free(encoded);
        try std.testing.expectError(error.VersionConflict, owner.batchJson("docs", encoded));
        var unchanged = try owner.lookupJson("docs", "{\"key\":\"entity/ada\"}");
        defer unchanged.deinit();
        try std.testing.expect(std.mem.indexOf(u8, unchanged.bytes(), "original") != null);
    }
    const matching = try batch.encodeOwnerBatchRequest(alloc, .{
        .writes = &.{.{ .key = "entity/ada", .value = "{\"value\":\"current\"}" }},
        .predicates = &.{.{ .key = "entity/ada", .expected_version = 5000 }},
        .sync_level = .write,
    });
    defer alloc.free(matching);
    var committed = try owner.batchJson("docs", matching);
    committed.deinit();
    var current = try owner.lookupJson("docs", "{\"key\":\"entity/ada\"}");
    defer current.deinit();
    try std.testing.expect(std.mem.indexOf(u8, current.bytes(), "current") != null);
}

test "opaque owner retains newer durable schema when reopening a stale descriptor" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const path = try std.fmt.allocPrint(alloc, "{s}/stale-schema", .{root});
    defer alloc.free(path);
    var options: abi.OpenRequest = .{
        .path = .fromSlice(path),
        .table_name = .fromSlice("docs"),
        .group_id = 7001,
        .schema_json = .fromSlice("{\"version\":1}"),
    };
    {
        var owner = try client.Owner.open(options);
        defer owner.deinit();
        var response = try owner.batchJson("docs", "{\"inserts\":{\"a\":{\"n\":1}},\"sync_level\":\"write\"}");
        response.deinit();
    }
    options.schema_json = .fromSlice("{\"version\":2}");
    {
        var owner = try client.Owner.open(options);
        owner.deinit();
    }
    // A stale ordinary descriptor must reload the authoritative catalog, not
    // silently open a different layout. Only explicit historical Raft apply
    // may reopen the pinned old descriptor while retaining the durable schema.
    var stale = options;
    stale.schema_json = .fromSlice("{\"version\":1}");
    try std.testing.expectError(error.StorageBusy, client.Owner.open(stale));
    stale.historical_raft_apply = 1;
    {
        var owner = try client.Owner.open(stale);
        owner.deinit();
    }
    {
        var owner = try client.Owner.open(options);
        defer owner.deinit();
        var row = try owner.lookupJson("docs", "{\"key\":\"a\"}");
        defer row.deinit();
        try std.testing.expect(std.mem.indexOf(u8, row.bytes(), "\"n\":1") != null);
    }
    // Reopening through the current descriptor does not invalidate historical
    // replay authority, nor grant that authority to ordinary opens.
    var owner = try client.Owner.open(stale);
    owner.deinit();
    stale.historical_raft_apply = 0;
    try std.testing.expectError(error.StorageBusy, client.Owner.open(stale));
}

test "opaque owner standalone rewrite authority is durable and cannot be selected by a request" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const path = try std.fmt.allocPrint(alloc, "{s}/group-72/table-db", .{root});
    defer alloc.free(path);
    var context: client.Context = .{};
    try context.ensure();
    defer context.deinit();
    var options: abi.OpenRequest = .{
        .context = context.handle,
        .path = .fromSlice(path),
        .table_name = .fromSlice("rows"),
        .group_id = 72,
        .has_identity_namespace = 1,
        .identity_table_id = 7,
        .identity_shard_id = 172,
        .identity_range_id = 272,
        .online_source_authority = 2,
        .schema_json = .fromSlice(
            \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
        ),
    };
    const wire = @import("antfly_local_sources").storage_db_online_merge_io_contract;
    const request: wire.Request = .{
        .scope = .{ .authority = .native, .fence = .{ .role = .rewrite_source, .transition_id = 1, .attempt = 0, .admission_epoch = 0, .owner_group_id = 72, .peer_group_id = 82, .namespace = .{ .table_id = 7, .shard_id = 172, .range_id = 272 }, .catalog_digest = @splat(0) }, .receiver_namespace = .{ .table_id = 8, .shard_id = 82, .range_id = 82 }, .consumer_epoch = 0, .copy_attempt = .{} },
        .operation = .{ .admission = .donor },
    };
    for (0..2) |_| {
        var owner = try client.Owner.open(options);
        defer owner.deinit();
        const encoded = try std.json.Stringify.valueAlloc(alloc, request, .{});
        defer alloc.free(encoded);
        var response = try owner.onlineMergeIoJson(.{ .table_name = .fromSlice("rows"), .request_json = .fromSlice(encoded) });
        defer response.deinit();
        const facts = try std.json.parseFromSlice(wire.AdmissionFacts, alloc, response.bytes(), .{});
        defer facts.deinit();
        try std.testing.expectEqual(@import("antfly_local_sources").storage_db_online_source_contract.Authority.native, facts.value.authority);
        try std.testing.expectEqual(@as(u64, 0), facts.value.donor_term);
        try std.testing.expect(facts.value.eligible);
        try std.testing.expectEqual(@as(usize, 1), facts.value.source_schemas.len);
        var forged = request;
        forged.scope.authority = .raft;
        const wrong = try std.json.Stringify.valueAlloc(alloc, forged, .{});
        defer alloc.free(wrong);
        try std.testing.expectError(error.OnlineSourceScopeChanged, owner.onlineMergeIoJson(.{ .table_name = .fromSlice("rows"), .request_json = .fromSlice(wrong) }));
    }
    options.online_source_authority = 1;
    try std.testing.expectError(error.OnlineSourceScopeChanged, client.Owner.open(options));
}

test "opaque owner cold reopen preserves frozen document and relational backup cohorts" {
    const alloc = std.testing.allocator;
    const topology = @import("antfly_local_sources").storage_db_relational_integrity_topology_contract;
    const json = @import("antfly_local_sources").storage_db_relational_integrity_handoff_contract;
    const transition = @import("antfly_local_sources").storage_db_relational_transition_contract;
    const seal = @import("antfly_local_sources").storage_db_native_backup_seal_contract;
    const Read = struct {
        fn call(comptime T: type, handle: ?*anyopaque, request: transition.Request) !std.json.Parsed(T) {
            const body = try json.encode(std.testing.allocator, request);
            defer std.testing.allocator.free(body);
            var response: abi.OwnedBytes = .{};
            try error_identity.statusToError(abi.antfly_storage_owner_relational_transition_read(handle, &.{ .table_name = .fromSlice("rows"), .request_json = .fromSlice(body) }, &response));
            defer abi.antfly_storage_owner_buffer_destroy(&response);
            return std.json.parseFromSlice(T, std.testing.allocator, response.slice(), .{ .allocate = .alloc_always });
        }
    };
    inline for (.{ false, true }) |relational| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
        defer alloc.free(root);
        const path = try std.fmt.allocPrint(alloc, "{s}/group-7117/table-db", .{root});
        defer alloc.free(path);
        const schema = if (relational)
            \\{"version":0,"storage_mode":"relational","default_type":"row","relational_indexes":[{"name":"by_id","keys":[{"column":"id"}]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
        else
            \\{"version":0,"storage_mode":"document","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
        ;
        const indexes = "{\"full_text_index_v0\":{\"type\":\"full_text\"}}";
        var context = client.Context{};
        try context.ensure();
        defer context.deinit();
        const options: abi.OpenRequest = .{
            .context = context.handle,
            .path = .fromSlice(path),
            .table_name = .fromSlice("rows"),
            .group_id = 7117,
            .has_identity_namespace = 1,
            .identity_table_id = 71,
            .identity_shard_id = 7117,
            .identity_range_id = 7117,
            .has_initial_range = 1,
            .initial_range_start = .fromSlice("a"),
            .initial_range_end = .fromSlice("m"),
            .schema_json = .fromSlice(schema),
            .indexes_json = .fromSlice(indexes),
        };
        var owner = try client.Owner.open(options);
        var owner_open = true;
        defer if (owner_open) owner.deinit();
        var inserted = try owner.batchJson("rows", "{\"inserts\":{\"a\":{\"id\":1}},\"sync_level\":\"write\"}");
        inserted.deinit();
        var identity = try Read.call(topology.Identity, owner.handle, .identity);
        defer identity.deinit();
        const fence: topology.Fence = .{
            .admission_epoch = identity.value.next_epoch,
            .transition_id = 117,
            .attempt = 1,
            .peer_group_id = 7117,
            .owner_group_id = 7117,
            .role = .backup_snapshot,
            .namespace = identity.value.namespace,
            .catalog_digest = identity.value.catalog_digest,
        };
        const begin = try json.encode(alloc, .{ ._relational_topology = topology.Command{ .action = .begin, .fence = fence } });
        defer alloc.free(begin);
        var frozen = try applyCommittedOwnerEntry(&owner, "rows", begin, 1, 1);
        frozen.deinit();
        var before = try Read.call(topology.Status, owner.handle, .status);
        defer before.deinit();
        try std.testing.expect(before.value.drained and before.value.fence.?.eql(fence));
        owner.deinit();
        owner_open = false;

        // Production backup routing may fault in a cold owner between freeze
        // and pin. Identical metadata rehydration must not become a write.
        owner = try client.Owner.open(options);
        owner_open = true;
        try owner.configure("rows", schema, indexes);
        var after = try Read.call(topology.Status, owner.handle, .status);
        defer after.deinit();
        try std.testing.expect(after.value.drained and after.value.fence.?.eql(fence));
        try std.testing.expectError(error.IntegrityTopologyBusy, owner.batchJson("rows", "{\"inserts\":{\"b\":{\"id\":2}}}"));
        const changed_schema = try std.mem.replaceOwned(u8, alloc, schema, "\"version\":0", "\"version\":1");
        defer alloc.free(changed_schema);
        // Configuration defers prospective descriptors on a frozen owner.
        // Explicit reconciliation reports that deferral to the scheduler.
        try owner.configure("rows", changed_schema, indexes);
        const reconciliation = try owner.reconcile("rows", changed_schema, indexes, null, false);
        try std.testing.expectEqual(abi.ReconcileState.busy, reconciliation.state);
        // A replica may continue local projection work for the existing cut.
        // Never admit unfenced repair, producer work or a descriptor refresh.
        const Check = struct {
            active: bool = false,
            calls: usize = 0,
            fn current(ptr: ?*anyopaque) callconv(.c) u8 {
                const check: *@This() = @ptrCast(@alignCast(ptr.?));
                check.calls += 1;
                return @intFromBool(check.active);
            }

            fn probe(self: *@This(), replica: *client.Owner, controls: abi.RepairControls) !abi.ReconcileState {
                const start = self.calls;
                for (0..100) |_| {
                    const result = try replica.repairBackupProjection("rows", null, controls);
                    // A cold writer may have the nonblocking apply lock. Only
                    // retry contention *before* the authority check. A stale
                    // token or an incomplete repair must remain observable.
                    if (result.state != .busy or self.calls != start) return result.state;
                    try std.testing.io.sleep(.fromMilliseconds(2), .awake);
                }
                return error.BackupRepairAdmissionTimeout;
            }
        };
        var check: Check = .{};
        const controls = abi.RepairControls{ .context = &check, .activation_allowed = Check.current };
        try std.testing.expectError(error.InvalidArgument, owner.repairBackupProjection("rows", null, .{}));
        var invalid: abi.ReconcileResult = .{};
        try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_owner_reconcile(owner.handle, &.{
            .version = abi.backup_repair_version,
            .repair_only = 1,
            .advance_index_repair = 1,
            .table_name = .fromSlice("rows"),
            .repair_controls = controls,
        }, &invalid));
        try std.testing.expectEqual(abi.ReconcileState.busy, try check.probe(&owner, controls));
        try std.testing.expectEqual(@as(usize, 1), check.calls);
        check.active = true;
        try std.testing.expectEqual(abi.ReconcileState.complete, try check.probe(&owner, controls));
        try std.testing.expectEqual(abi.ReconcileState.busy, (try owner.reconcile("rows", changed_schema, indexes, null, false)).state);
        var wrong = fence;
        wrong.attempt += 1;
        const wrong_request = try json.encode(alloc, seal.Request{ .seal = .{ .id = "wrong", .fence = wrong } });
        defer alloc.free(wrong_request);
        try std.testing.expectError(error.IntegrityTopologyChanged, owner.backupPinControlJson(.{ .table_name = .fromSlice("rows"), .request_json = .fromSlice(wrong_request) }));
        const request = try json.encode(alloc, seal.Request{ .seal = .{ .id = "cut", .fence = fence } });
        defer alloc.free(request);
        var pinned = try owner.backupPinControlJson(.{ .table_name = .fromSlice("rows"), .request_json = .fromSlice(request) });
        defer pinned.deinit();
        var handle = try std.json.parseFromSlice(seal.Handle, alloc, pinned.bytes(), .{});
        defer handle.deinit();
        try std.testing.expect(handle.value.fence.eql(fence));
        var retried = try owner.backupPinControlJson(.{ .table_name = .fromSlice("rows"), .request_json = .fromSlice(request) });
        defer retried.deinit();
        try std.testing.expectEqualStrings(pinned.bytes(), retried.bytes());
        const release = try json.encode(alloc, seal.Request{ .release = handle.value });
        defer alloc.free(release);
        var released = try owner.backupPinControlJson(.{ .table_name = .fromSlice("rows"), .request_json = .fromSlice(release) });
        released.deinit();
        const cancel = try json.encode(alloc, .{ ._relational_topology = topology.Command{ .action = .cancel, .fence = fence } });
        defer alloc.free(cancel);
        var canceled = try applyCommittedOwnerEntry(&owner, "rows", cancel, 1, 2);
        canceled.deinit();
        const calls_before_release_probe = check.calls;
        try std.testing.expectEqual(abi.ReconcileState.busy, (try owner.repairBackupProjection("rows", null, controls)).state);
        try std.testing.expectEqual(calls_before_release_probe, check.calls);
        // Once the fence is gone, a stale ordinary descriptor is rejected.
        // Reopen with version zero to prove version one never reached disk.
        owner.deinit();
        owner_open = false;
        owner = try client.Owner.open(options);
        owner_open = true;
        var resumed = try owner.batchJson("rows", "{\"inserts\":{\"b\":{\"id\":2}}}");
        resumed.deinit();
    }
}

test "local query identity relay preserves origin and attributes protocol defects to consumer" {
    const failure = error_identity.failureFromError(
        error.InvalidQueryRequest,
        .local_query,
        abi.query_abi_version,
        @backingInt(abi.LocalQueryOperation.parse_internal_request),
    );
    var forwarded: abi.FailureIdentity = .{};
    try local_query_client.acceptProviderFailure(
        failure.status,
        failure,
        .validate_provider_response,
        &forwarded,
    );
    try std.testing.expectEqualDeep(failure, forwarded);

    @import("antfly_test_error_logs").expectErrorLogs(1);
    var malformed = failure;
    malformed.operation = 0;
    var replacement: abi.FailureIdentity = .{};
    try std.testing.expectError(
        error.InvalidBoundaryFailureIdentity,
        local_query_client.acceptProviderFailure(
            malformed.status,
            malformed,
            .validate_provider_response,
            &replacement,
        ),
    );
    try std.testing.expectEqual(abi.Status.invalid_boundary_failure_identity, replacement.status);
    try std.testing.expectEqual(abi.FailureBoundary.storage_owner, replacement.boundary);
    try std.testing.expectEqual(abi.query_abi_version, replacement.boundary_version);
    try std.testing.expectEqual(
        @backingInt(abi.LocalQueryOperation.validate_provider_response),
        replacement.operation,
    );
    try std.testing.expectEqualStrings("InvalidBoundaryFailureIdentity", replacement.errorName());
}

test "opaque owner source artifact transfer resumes across replicas without donor inode authority" {
    const alloc = std.testing.allocator;
    const transfer = @import("antfly_local_sources").storage_db_source_artifact_transfer;
    const contract = @import("antfly_local_sources").api_local_query_contract;
    const batch = @import("antfly_local_sources").api_internal_batch;
    const source = @import("antfly_local_sources").storage_db_online_source_contract;
    const Call = struct {
        fn transport(ptr: *anyopaque, allocator: std.mem.Allocator, group: u64, table: []const u8, request: transfer.Request, context: @import("antfly_local_sources").api_operation.RequestContext) ![]u8 {
            try context.ensureActive();
            try std.testing.expectEqual(@as(u64, 7201), group);
            try std.testing.expectEqualStrings("docs", table);
            const owner: *client.Owner = @ptrCast(@alignCast(ptr));
            const json = try std.json.Stringify.valueAlloc(allocator, request, .{});
            defer allocator.free(json);
            var response = try owner.sourceArtifactJson(.{ .table_name = .fromSlice(table), .request_json = .fromSlice(json) });
            defer response.deinit();
            return allocator.dupe(u8, response.bytes());
        }
        fn run(comptime T: type, owner: *client.Owner, request: transfer.Request) !std.json.Parsed(T) {
            const json = try std.json.Stringify.valueAlloc(std.testing.allocator, request, .{});
            defer std.testing.allocator.free(json);
            var response = try owner.sourceArtifactJson(.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice(json) });
            defer response.deinit();
            return std.json.parseFromSlice(T, std.testing.allocator, response.bytes(), .{ .allocate = .alloc_always });
        }
        fn apply(owner: *client.Owner, request: @import("antfly_local_sources").storage_db_types.BatchRequest, index: u64) !void {
            const json = try batch.encodeBatchRequest(std.testing.allocator, request);
            defer std.testing.allocator.free(json);
            var response = try applyCommittedOwnerEntry(owner, "docs", json, 1, index);
            response.deinit();
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const donor_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/donor", .{tmp.sub_path});
    defer alloc.free(donor_path);
    const target_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/target", .{tmp.sub_path});
    defer alloc.free(target_path);
    const options: abi.OpenRequest = .{ .path = .fromSlice(donor_path), .table_name = .fromSlice("docs"), .group_id = 7201, .has_identity_namespace = 1, .identity_table_id = 72, .identity_shard_id = 7201, .identity_range_id = 7201, .schema_json = .fromSlice("{}") };
    var donor = try client.Owner.open(options);
    defer donor.deinit();
    var target_options = options;
    target_options.path = .fromSlice(target_path);
    var target = try client.Owner.open(target_options);
    defer target.deinit();
    // Incompressible printable JSON guarantees several physical transport
    // chunks without inflating the user-visible row or transport limits.
    const payload = try alloc.alloc(u8, 3 * 1024 * 1024);
    defer alloc.free(payload);
    var random = std.Random.DefaultPrng.init(419);
    for (payload) |*byte| byte.* = 'a' + random.random().uintLessThan(u8, 26);
    const document = try std.fmt.allocPrint(alloc, "{{\"text\":\"{s}\"}}", .{payload});
    defer alloc.free(document);
    for ([_]*client.Owner{ &donor, &target }) |owner| try Call.apply(owner, .{ .timestamp_ns = 123, .writes = &.{.{ .key = "row", .value = document }} }, 1);
    const identity_request = try contract.encodeStorageKernelLookupRequest(alloc, "", .{ .relational_topology_json = "{\"mode\":\"identity\"}" });
    defer alloc.free(identity_request);
    var identity_response = try donor.lookupJson("docs", identity_request);
    defer identity_response.deinit();
    var identity = try std.json.parseFromSlice(@import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Identity, alloc, identity_response.bytes(), .{});
    defer identity.deinit();
    const scope: source.Scope = .{ .fence = .{ .admission_epoch = identity.value.next_epoch, .transition_id = 57, .attempt = 1, .owner_group_id = 7201, .peer_group_id = 7202, .role = .merge_source, .namespace = identity.value.namespace, .catalog_digest = identity.value.catalog_digest }, .receiver_namespace = .{ .table_id = 72, .shard_id = 7202, .range_id = 7202 }, .consumer_epoch = 1, .copy_attempt = .{ .donor_term = 1, .sequence = 1 } };
    for ([_]*client.Owner{ &donor, &target }) |owner| try Call.apply(owner, .{ .online_source = .{ .admit = .{ .scope = scope } } }, 2);
    const pin_json = try std.json.Stringify.valueAlloc(alloc, scope, .{});
    defer alloc.free(pin_json);
    var publication = try donor.prepareSourcePinPublicationJson(.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice(pin_json) });
    defer publication.deinit();
    var certificate = try std.json.parseFromSlice(@import("antfly_local_sources").storage_source_snapshot.Certificate, alloc, publication.bytes(), .{});
    defer certificate.deinit();
    for ([_]*client.Owner{ &donor, &target }) |owner| try Call.apply(owner, .{ .online_source = .{ .publish_certificate = .{ .scope = scope, .certificate = certificate.value } } }, 3);
    // Simulate native-state transfer containing the durable published ledger
    // but none of another replica's filesystem pins or local stat receipts.
    target.deinit();
    const target_pin = try @import("antfly_local_sources").storage_db_source_pin.pathAlloc(alloc, target_path, scope);
    defer alloc.free(target_pin);
    try std.Io.Dir.cwd().deleteTree(std.testing.io, target_pin);
    target = try client.Owner.open(target_options);
    try std.testing.expectError(error.OnlineSourcePinMissing, target.prepareSourcePinPublicationJson(.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice(pin_json) }));
    var described = try Call.run(transfer.Descriptor, &donor, .{ .describe = scope });
    defer described.deinit();
    const descriptor = described.value;
    try std.testing.expect(descriptor.total_bytes > transfer.max_chunk_bytes);
    var wrong = descriptor;
    wrong.scope.copy_attempt.sequence += 1;
    try std.testing.expectError(error.OnlineSourceScopeChanged, Call.run(transfer.Status, &target, .{ .status = wrong }));
    var offset: u64 = 0;
    while (offset < descriptor.total_bytes) {
        if (offset != 0) {
            // Subsequent slices use the production replica-transfer adapter:
            // distinct endpoints, same donor group, one bounded chunk/call.
            try std.testing.expect(!try @import("../metadata/online_merge_artifact.zig").step(alloc, .{ .ptr = &donor, .request = Call.transport }, .{ .ptr = &target, .request = Call.transport }, "docs", .{ .scope = scope, .phase = .snapshot, .certificate = certificate.value, .acknowledged = certificate.value.cut.retained_start }, .{}));
            var observed = try Call.run(transfer.Status, &target, .{ .status = descriptor });
            defer observed.deinit();
            try std.testing.expect(observed.value.next_offset > offset);
            try std.testing.expect(observed.value.next_offset - offset <= transfer.max_chunk_bytes);
            offset = observed.value.next_offset;
            continue;
        }
        var chunk = try Call.run(transfer.ReadResponse, &donor, .{ .read = .{ .descriptor = descriptor, .offset = offset } });
        defer chunk.deinit();
        var request: transfer.Request = .{ .write = .{ .descriptor = descriptor, .offset = offset, .data_base64 = chunk.value.data_base64, .digest = chunk.value.digest } };
        if (offset == 0) {
            request.write.digest[0] ^= 1;
            try std.testing.expectError(error.SourceSnapshotCorrupt, Call.run(transfer.Status, &target, request));
            request.write.digest = chunk.value.digest;
            const body = try std.json.Stringify.valueAlloc(alloc, request, .{});
            defer alloc.free(body);
            var canceled = std.atomic.Value(bool).init(true);
            const Cancel = struct {
                fn check(ptr: ?*anyopaque) callconv(.c) u8 {
                    const flag: *std.atomic.Value(bool) = @ptrCast(@alignCast(ptr.?));
                    return @intFromBool(flag.load(.acquire));
                }
            };
            try std.testing.expectError(error.Canceled, target.sourceArtifactJson(.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice(body), .cancellation_ctx = &canceled, .cancellation_fn = Cancel.check }));
        }
        var accepted = try Call.run(transfer.Status, &target, request);
        defer accepted.deinit();
        try std.testing.expect(!accepted.value.complete);
        if (offset == 0) {
            target.deinit();
            // Power loss can leave file bytes durable before the matching
            // offset receipt. Preserve that exact disk state without adding
            // a production failpoint; the next accepted chunk must replace
            // the unacknowledged tail rather than treating it as progress.
            const spool_path = try std.fmt.allocPrint(alloc, "{s}/source.receiving", .{target_pin});
            defer alloc.free(spool_path);
            {
                const spool = try std.Io.Dir.cwd().openFile(std.testing.io, spool_path, .{ .mode = .read_write });
                defer spool.close(std.testing.io);
                try spool.writePositionalAll(std.testing.io, "unacknowledged physical tail", accepted.value.next_offset);
                try spool.sync(std.testing.io);
            }
            target = try client.Owner.open(target_options);
            var restarted = try Call.run(transfer.Status, &target, .{ .status = descriptor });
            defer restarted.deinit();
            try std.testing.expectEqual(accepted.value.next_offset, restarted.value.next_offset);
            var duplicate = try Call.run(transfer.Status, &target, request);
            defer duplicate.deinit();
            try std.testing.expectEqualDeep(accepted.value, duplicate.value);
            // Even a self-consistent new transport checksum cannot change an
            // already acknowledged chunk at the same immutable source offset.
            const replacement = try alloc.alloc(u8, transfer.max_chunk_bytes);
            defer alloc.free(replacement);
            @memset(replacement, 'q');
            const replacement64 = try alloc.alloc(u8, std.base64.standard.Encoder.calcSize(replacement.len));
            defer alloc.free(replacement64);
            const changed_chunk: transfer.Request = .{ .write = .{ .descriptor = descriptor, .offset = 0, .data_base64 = std.base64.standard.Encoder.encode(replacement64, replacement), .digest = transfer.checksum(replacement) } };
            try std.testing.expectError(error.SourceSnapshotCorrupt, Call.run(transfer.Status, &target, changed_chunk));
            try std.testing.expectError(error.SourceSnapshotIncomplete, Call.run(transfer.Status, &target, .{ .finish = descriptor }));
        }
        offset = accepted.value.next_offset;
    }
    // Publication may crash after renaming verified bytes but before writing
    // its local receipt. An old chunk retry must not create a new empty spool
    // that hides the complete renamed artifact on recovery.
    target.deinit();
    const receiving_path = try std.fmt.allocPrint(alloc, "{s}/source.receiving", .{target_pin});
    defer alloc.free(receiving_path);
    const artifact_path = try std.fmt.allocPrint(alloc, "{s}/source.afb2", .{target_pin});
    defer alloc.free(artifact_path);
    try std.Io.Dir.rename(.cwd(), receiving_path, .cwd(), artifact_path, std.testing.io);
    target = try client.Owner.open(target_options);
    var first_retry = try Call.run(transfer.ReadResponse, &donor, .{ .read = .{ .descriptor = descriptor, .offset = 0 } });
    defer first_retry.deinit();
    var retried = try Call.run(transfer.Status, &target, .{ .write = .{ .descriptor = descriptor, .offset = 0, .data_base64 = first_retry.value.data_base64, .digest = first_retry.value.digest } });
    defer retried.deinit();
    try std.testing.expectEqual(descriptor.total_bytes, retried.value.next_offset);
    var verification_complete = false;
    for (0..1000) |_| {
        var finished = try Call.run(transfer.Status, &target, .{ .finish = descriptor });
        defer finished.deinit();
        if (finished.value.complete) {
            verification_complete = true;
            break;
        }
        // Every call reopens the owner: no verifier heap/hash/parser state
        // survives, and the artifact must not be recopied or rescanned.
        target.deinit();
        target = try client.Owner.open(target_options);
    }
    try std.testing.expect(verification_complete);
    target.deinit();
    target = try client.Owner.open(target_options);
    var recovered = try target.prepareSourcePinPublicationJson(.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice(pin_json) });
    defer recovered.deinit();
    try std.testing.expectEqualStrings(publication.bytes(), recovered.bytes());
    // The replacement is a donor too; re-export never requires old inode IDs.
    var exported = try Call.run(transfer.ReadResponse, &target, .{ .read = .{ .descriptor = descriptor, .offset = 0 } });
    defer exported.deinit();
    try std.testing.expect(exported.value.data_base64.len != 0);
    try Call.apply(&target, .{ .online_source = .{ .release = scope } }, 4);
    target.deinit();
    target = try client.Owner.open(target_options);
    // Durable cancellation/release wins over delayed transfer traffic, even
    // after owner restart. No stale sender may reopen or reset that scope.
    try std.testing.expectError(error.OnlineSourceScopeChanged, Call.run(transfer.Descriptor, &target, .{ .describe = scope }));
    try std.testing.expectError(error.OnlineSourceScopeChanged, Call.run(transfer.Status, &target, .{ .finish = descriptor }));
    try std.testing.expectError(error.OnlineSourceScopeChanged, Call.run(transfer.Status, &target, .{ .reset = descriptor }));
    try std.testing.expectError(error.OnlineSourceScopeChanged, Call.run(transfer.Status, &target, .{ .write = .{ .descriptor = descriptor, .offset = 0, .data_base64 = first_retry.value.data_base64, .digest = first_retry.value.digest } }));
}

test "opaque owner runtime source authority crosses compiled boundary and survives reopen" {
    const alloc = std.testing.allocator;
    const local = @import("antfly_local_sources");
    const authority = local.storage_source_authority;
    const namespace: local.storage_db_doc_identity.Namespace = .{ .table_id = 71, .shard_id = 7101, .range_id = 7101 };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    for ([_]authority.Kind{ .native, .raft }) |kind| {
        const path = try std.fmt.allocPrint(alloc, "{s}/status-{s}", .{ root, @tagName(kind) });
        defer alloc.free(path);
        for (0..2) |_| {
            var owner = try client.Owner.open(.{
                .path = .fromSlice(path),
                .table_name = .fromSlice("docs"),
                .group_id = 7101,
                .has_identity_namespace = 1,
                .identity_table_id = namespace.table_id,
                .identity_shard_id = namespace.shard_id,
                .identity_range_id = namespace.range_id,
                .online_source_authority = @backingInt(kind),
                .schema_json = .fromSlice("{}"),
            });
            defer owner.deinit();
            var response = try ownerStatusEventually(&owner, "docs");
            defer response.deinit();
            var parsed = try std.json.parseFromSlice(struct { metadata: struct { source_authority: ?authority.State = null } }, alloc, response.bytes(), .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            const state = parsed.value.metadata.source_authority orelse return error.MissingOwnerSourceAuthority;
            try std.testing.expectEqual(kind, state.kind);
            try std.testing.expectEqual(@as(u64, 0), state.sequence);
            try std.testing.expectEqualDeep(local.storage_db_online_source_contract.namespaceBytes(namespace), state.namespace);
        }
    }
}

test "opaque owner publication capture crosses compiled boundary and survives reopen" {
    const alloc = std.testing.allocator;
    const local = @import("antfly_local_sources");
    const capture = local.system_catalog_logical_replication_capture;
    const ns: local.storage_db_doc_identity.Namespace = .{ .table_id = 71, .shard_id = 7101, .range_id = 7102 };
    const schema_json = "{\"version\":1,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"n\":{\"type\":\"integer\"}},\"additionalProperties\":false}}}}";
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(path);
    const options: abi.OpenRequest = .{
        .path = .fromSlice(path),
        .table_name = .fromSlice("docs"),
        .group_id = ns.shard_id,
        .has_identity_namespace = 1,
        .identity_table_id = ns.table_id,
        .identity_shard_id = ns.shard_id,
        .identity_range_id = ns.range_id,
        .online_source_authority = @backingInt(local.storage_source_authority.Kind.native),
        .schema_json = .fromSlice(schema_json),
    };
    const request: capture.ObservationRequest = .{
        .scope = .{ .realm = .{ .group_id = 7, .incarnation = @splat('1'), .database_id = 1 }, .subject = .{ .publication = .{ .id = 8, .generation = 1 } }, .operation_id = @splat(2), .change_digest = @splat(3) },
        .namespace = ns,
        .physical_table_id = ns.table_id,
        .logical_relation_id = 100,
        .owner_group_id = ns.shard_id,
        .catalog_revision = 7,
        .schema_version = 1,
        .schema_digest = try @import("../metadata/restore_staging.zig").runtimeSchemaDigestForTable(alloc, schema_json),
        .previous = .{},
        .next = .{ .table = .{ .count = 1, .digest = @splat(4) } },
    };
    const call = struct {
        fn read(comptime T: type, a: std.mem.Allocator, owner: *client.Owner, input: local.storage_db_relational_transition_contract.Request) !std.json.Parsed(T) {
            const body = try std.json.Stringify.valueAlloc(a, input, .{});
            defer a.free(body);
            var output: abi.OwnedBytes = .{};
            defer abi.antfly_storage_owner_buffer_destroy(&output);
            try error_identity.statusToError(abi.antfly_storage_owner_relational_transition_read(owner.handle, &.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice(body) }, &output));
            return std.json.parseFromSlice(T, a, output.slice(), .{ .allocate = .alloc_always });
        }
    };
    const control = blk: {
        var owner = try client.Owner.open(options);
        defer owner.deinit();
        const observed = try call.read(capture.OwnerObservation, alloc, &owner, .{ .publication_capture_native_observe = request });
        defer observed.deinit();
        try observed.value.require(request);
        const control: capture.Control = .{ .binding = try observed.value.binding(), .action = .prepare };
        const body = try std.json.Stringify.valueAlloc(alloc, control, .{});
        defer alloc.free(body);
        var result = try owner.nativePublicationCaptureControl("docs", body, .{});
        defer result.deinit();
        const prepared = try std.json.parseFromSlice(capture.NativeOutcome, alloc, result.bytes(), .{});
        defer prepared.deinit();
        try std.testing.expect(!prepared.value.duplicate and !prepared.value.replication_pending);
        try prepared.value.receipt.?.require(control);
        break :blk control;
    };
    var reopened = try client.Owner.open(options);
    defer reopened.deinit();
    const retained = try call.read(?capture.Receipt, alloc, &reopened, .{ .publication_capture_control = control });
    defer retained.deinit();
    try retained.value.?.require(control);

    var activate = control;
    activate.action = .activate;
    const activation_body = try std.json.Stringify.valueAlloc(alloc, activate, .{});
    defer alloc.free(activation_body);
    var activation = try reopened.nativePublicationCaptureControl("docs", activation_body, .{});
    defer activation.deinit();
    const activated = try std.json.parseFromSlice(capture.NativeOutcome, alloc, activation.bytes(), .{});
    defer activated.deinit();
    try activated.value.receipt.?.require(activate);

    const capacity = local.system_catalog_logical_replication_capacity;
    const hashes = local.storage_db_logical_replication_request;
    const publisher = local.system_catalog_logical_replication_publisher;
    const intent: local.storage_db_types.TransactionIntentRequest = .{
        .external_decision_owner = .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(6), .admission_digest = @splat(7), .expires_at_unix_ns = 1000 },
        .writes = &.{.{ .key = "row", .value = "{\"n\":42}" }},
        .schema_version = 1,
    };
    const roster: publisher.PublishedRelation = .{
        .relation = .{ .logical_relation_id = request.logical_relation_id, .physical_table_id = ns.table_id, .database_id = 1, .namespace_id = 2, .relation_oid = 100, .namespace = "public", .name = "docs", .schema_version = 1, .schema_digest = request.schema_digest, .replica_identity = .full, .columns = &.{.{ .attnum = 1, .name = "n", .type_oid = 20 }} },
        .memberships = &.{.{ .publication = .{ .id = 8, .generation = 1, .digest = @splat(4) }, .parameters = .{} }},
    };
    const txn: [16]u8 = @splat(5);
    const digest = try hashes.digests(alloc, .{ .namespace = ns, .owner_group_id = ns.shard_id, .topology_epoch = 1, .transaction_id = txn, .member = 0 }, intent);
    const demand: capture.Demand = .{
        .owner = intent.external_decision_owner.?,
        .transaction_id = txn,
        .member = 0,
        .owner_group_id = ns.shard_id,
        .topology_epoch = 1,
        .roster = roster,
        .reference = .{ .realm = request.scope.realm, .guard_digest = try control.binding.digest(alloc), .roster_digest = try capture.canonicalDigest(alloc, "antfly/logical-capture-roster/v1\x00", roster), .pregrant_body_digest = digest.body, .request_digest = digest.request },
    };
    const size_request = try capacity.Request.init(alloc, demand, intent);
    defer alloc.free(size_request.frame);
    const result = try call.read(capacity.Observation, alloc, &reopened, .{ .publication_capture_capacity = size_request });
    defer result.deinit();
    try result.value.require(alloc, demand);
    try std.testing.expectEqualDeep(activated.value.receipt.?.position, result.value.position);
}

test "opaque owner online source controls and status survive compiled boundary restart" {
    const alloc = std.testing.allocator;
    const contract = @import("antfly_local_sources").api_local_query_contract;
    const batch = @import("antfly_local_sources").api_internal_batch;
    const source = @import("antfly_local_sources").storage_db_online_source_contract;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/online-source-controls", .{tmp.sub_path});
    defer alloc.free(path);
    const options: abi.OpenRequest = .{
        .path = .fromSlice(path),
        .table_name = .fromSlice("docs"),
        .group_id = 7101,
        .has_identity_namespace = 1,
        .identity_table_id = 71,
        .identity_shard_id = 7101,
        .identity_range_id = 7101,
        .schema_json = .fromSlice("{}"),
    };
    var owner = try client.Owner.open(options);
    defer owner.deinit();
    const identity_request = try contract.encodeStorageKernelLookupRequest(alloc, "", .{ .relational_topology_json = "{\"mode\":\"identity\"}" });
    defer alloc.free(identity_request);
    var identity_response = try owner.lookupJson("docs", identity_request);
    defer identity_response.deinit();
    var identity = try std.json.parseFromSlice(@import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Identity, alloc, identity_response.bytes(), .{});
    defer identity.deinit();
    const scope: source.Scope = .{
        .fence = .{ .admission_epoch = identity.value.next_epoch, .transition_id = 19, .attempt = 2, .owner_group_id = 7101, .peer_group_id = 7102, .role = .merge_source, .namespace = identity.value.namespace, .catalog_digest = identity.value.catalog_digest },
        .receiver_namespace = .{ .table_id = 71, .shard_id = 7102, .range_id = 7102 },
        .consumer_epoch = 1,
        .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
    };
    const admission = try batch.encodeBatchRequest(alloc, .{ .online_source = .{ .admit = .{ .scope = scope } } });
    defer alloc.free(admission);
    var admitted = try applyCommittedOwnerEntry(&owner, "docs", admission, 1, 1);
    admitted.deinit();
    // Admission retains changes without freezing normal document writes.
    var written = try applyCommittedOwnerEntry(&owner, "docs", "{\"writes\":{\"r\":{\"n\":1}},\"_timestamp_ns\":\"123\"}", 1, 2);
    written.deinit();
    const status_json = try std.json.Stringify.valueAlloc(alloc, .{ .mode = "online_source_status", .scope = scope }, .{});
    defer alloc.free(status_json);
    const status_request = try contract.encodeStorageKernelLookupRequest(alloc, "", .{ .relational_topology_json = status_json });
    defer alloc.free(status_request);
    const Read = struct {
        fn check(allocator: std.mem.Allocator, handle: *client.Owner, request: []const u8) !void {
            var response = try handle.lookupJson("docs", request);
            defer response.deinit();
            var progress = try std.json.parseFromSlice(struct { admitted_applied_index: u64, acknowledged: u64 }, allocator, response.bytes(), .{ .ignore_unknown_fields = true });
            defer progress.deinit();
            try std.testing.expectEqual(@as(u64, 1), progress.value.admitted_applied_index);
            try std.testing.expectEqual(@as(u64, 0), progress.value.acknowledged);
        }
    };
    try Read.check(alloc, &owner, status_request);
    const pin_json = try std.json.Stringify.valueAlloc(alloc, scope, .{});
    defer alloc.free(pin_json);
    var publication = try owner.prepareSourcePinPublicationJson(.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice(pin_json) });
    defer publication.deinit();
    var certificate = try std.json.parseFromSlice(@import("antfly_local_sources").storage_source_snapshot.Certificate, alloc, publication.bytes(), .{});
    defer certificate.deinit();
    try std.testing.expectEqual(@as(u64, 1), certificate.value.cut.applied_index);
    try std.testing.expect(certificate.value.cut.namespace.eql(scope.fence.namespace));
    owner.deinit();
    owner = try client.Owner.open(options);
    try Read.check(alloc, &owner, status_request);
    var repeated_publication = try owner.prepareSourcePinPublicationJson(.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice(pin_json) });
    defer repeated_publication.deinit();
    try std.testing.expectEqualStrings(publication.bytes(), repeated_publication.bytes());
    var retry = try applyCommittedOwnerEntry(&owner, "docs", admission, 1, 3);
    retry.deinit();
    try Read.check(alloc, &owner, status_request);
}

test "opaque owner relational handoff preserves binary proofs across the compiled boundary" {
    const alloc = std.testing.allocator;
    const topology = @import("antfly_local_sources").storage_db_relational_integrity_topology_contract;
    const handoff = @import("antfly_local_sources").storage_db_relational_integrity_handoff_contract;
    const contract = @import("antfly_local_sources").storage_db_relational_transition_contract;
    // A fixed /tmp literal collides with any other process (including a
    // concurrent test run) that opens the same path, surfacing spurious
    // GenerationTransitionActive failures. Use a per-run unique directory
    // like the rest of this file's tests.
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const path = try std.fmt.allocPrint(alloc, "{s}/relational-handoff", .{root});
    defer alloc.free(path);
    const schema_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"uq","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"string"}},"additionalProperties":false}}}}
    ;
    var owner = try client.Owner.open(.{
        .path = .fromSlice(path),
        .table_name = .fromSlice("docs"),
        .group_id = 7101,
        .has_identity_namespace = 1,
        .identity_table_id = 71,
        .identity_shard_id = 7101,
        .identity_range_id = 7101,
        .schema_json = .fromSlice(schema_json),
    });
    defer owner.deinit();
    const Read = struct {
        fn call(comptime T: type, allocator: std.mem.Allocator, handle: ?*anyopaque, command: contract.Request) !std.json.Parsed(T) {
            const body = try handoff.encode(allocator, command);
            defer allocator.free(body);
            var response: abi.OwnedBytes = .{};
            try error_identity.statusToError(abi.antfly_storage_owner_relational_transition_read(handle, &.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice(body) }, &response));
            defer abi.antfly_storage_owner_buffer_destroy(&response);
            return std.json.parseFromSlice(T, allocator, response.slice(), .{ .allocate = .alloc_always });
        }
    };
    var identity = try Read.call(topology.Identity, alloc, owner.handle, .identity);
    defer identity.deinit();
    var before = try Read.call(topology.Status, alloc, owner.handle, .status);
    defer before.deinit();
    try std.testing.expect(before.value.fence == null and before.value.drained);
    const source: topology.Fence = .{
        .admission_epoch = identity.value.next_epoch,
        .transition_id = 17,
        .attempt = 3,
        .peer_group_id = 7102,
        .owner_group_id = 7101,
        .role = .split_source,
        .namespace = identity.value.namespace,
        .catalog_digest = identity.value.catalog_digest,
    };
    var destination = source;
    destination.owner_group_id = 7102;
    destination.peer_group_id = 7101;
    destination.role = .split_destination;
    destination.namespace.shard_id = 7102;
    destination.namespace.range_id = 7102;
    const begin = try handoff.encode(alloc, .{ ._relational_topology = topology.Command{ .action = .begin, .fence = source } });
    defer alloc.free(begin);
    var applied = try applyCommittedOwnerEntry(&owner, "docs", begin, 1, 1);
    applied.deinit();
    var frozen = try Read.call(topology.Status, alloc, owner.handle, .status);
    defer frozen.deinit();
    try std.testing.expect(frozen.value.drained and frozen.value.fence.?.eql(source));
    var manifest = try Read.call(handoff.Manifest, alloc, owner.handle, .{ .manifest = .{
        .source = source,
        .destination = destination,
        .lower = "\x00\xff",
        .upper = "\x01\xff",
        .primary_sequence = 1,
    } });
    defer manifest.deinit();
    try std.testing.expectEqualStrings("\x00\xff", manifest.value.lower);
    try std.testing.expectEqualStrings("\x01\xff", manifest.value.upper);
    try std.testing.expect(manifest.value.catalog_bytes.len != 0);
    try std.testing.expect(manifest.value.activation_bytes.len != 0);
    const manifest_bytes = try handoff.encode(alloc, manifest.value);
    defer alloc.free(manifest_bytes);
    var page = try Read.call(handoff.Page, alloc, owner.handle, .{ .page = .{
        .manifest = manifest.value,
        .progress = .{ .manifest_digest = handoff.hash(manifest_bytes) },
    } });
    defer page.deinit();
    try std.testing.expect(page.value.exhausted);
    try std.testing.expectEqual(@as(usize, 0), page.value.records.len);
    const release = try handoff.encode(alloc, .{ ._relational_topology = topology.Command{ .action = .release, .fence = source } });
    defer alloc.free(release);
    try std.testing.expectError(error.IntegrityTopologyCutoverRequired, applyCommittedOwnerEntry(&owner, "docs", release, 1, 2));
    // This fixture only inspected the frozen source; it never published a
    // destination. Cancel that attempt rather than manufacturing cutover.
    const cancel = try handoff.encode(alloc, .{ ._relational_topology = topology.Command{ .action = .cancel, .fence = source } });
    defer alloc.free(cancel);
    var released = try applyCommittedOwnerEntry(&owner, "docs", cancel, 1, 3);
    released.deinit();
    var after = try Read.call(topology.Status, alloc, owner.handle, .status);
    defer after.deinit();
    try std.testing.expect(after.value.fence == null);
}

test "opaque owner exports exact backup seals and reclaims pins without opening the source" {
    const alloc = std.testing.allocator;
    const topology = @import("antfly_local_sources").storage_db_relational_integrity_topology_contract;
    const handoff = @import("antfly_local_sources").storage_db_relational_integrity_handoff_contract;
    const transition = @import("antfly_local_sources").storage_db_relational_transition_contract;
    const seal = @import("antfly_local_sources").storage_db_native_backup_seal_contract;
    const backup = @import("antfly_local_sources").api_backup_contract;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const path = try std.fmt.allocPrint(alloc, "{s}/group-7105/table-db", .{root});
    defer alloc.free(path);
    // The owner uses the caller allocator internally. ABI responses
    // must still be releasable through the C buffer destructor.
    const services = @import("kernel_runtime_services.zig");
    var allocator_bridge = services.memory.Allocator.fromStd(&alloc);
    var context = client.Context{};
    try context.ensureWithRuntime(.{ .allocator = &allocator_bridge });
    defer context.deinit();
    var owner = try client.Owner.open(.{
        .context = context.handle,
        .path = .fromSlice(path),
        .table_name = .fromSlice("docs"),
        .group_id = 7105,
        .has_identity_namespace = 1,
        .identity_table_id = 71,
        .identity_shard_id = 7105,
        .identity_range_id = 7105,
    });
    var owner_open = true;
    defer if (owner_open) owner.deinit();
    const identity_json = try handoff.encode(alloc, @as(transition.Request, .identity));
    defer alloc.free(identity_json);
    var identity_response: abi.OwnedBytes = .{};
    try error_identity.statusToError(abi.antfly_storage_owner_relational_transition_read(owner.handle, &.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice(identity_json) }, &identity_response));
    defer abi.antfly_storage_owner_buffer_destroy(&identity_response);
    var identity = try std.json.parseFromSlice(topology.Identity, alloc, identity_response.slice(), .{});
    defer identity.deinit();
    const fence: topology.Fence = .{
        .admission_epoch = identity.value.next_epoch,
        .transition_id = 19,
        .attempt = 1,
        .peer_group_id = 7105,
        .owner_group_id = 7105,
        .role = .backup_snapshot,
        .namespace = identity.value.namespace,
        .catalog_digest = identity.value.catalog_digest,
    };
    const begin = try handoff.encode(alloc, .{ ._relational_topology = topology.Command{ .action = .begin, .fence = fence } });
    defer alloc.free(begin);
    var applied = try applyCommittedOwnerEntry(&owner, "docs", begin, 1, 1);
    applied.deinit();
    const pin_json = try handoff.encode(alloc, seal.Request{ .seal = .{ .id = "cut", .fence = fence } });
    defer alloc.free(pin_json);
    var pin = try owner.backupPinControlJson(.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice(pin_json) });
    defer pin.deinit();
    var handle = try std.json.parseFromSlice(seal.Handle, alloc, pin.bytes(), .{});
    defer handle.deinit();
    inline for (.{ abi.BackupFormat.native, abi.BackupFormat.portable }) |format| {
        const destination = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ root, @tagName(format) });
        defer alloc.free(destination);
        var exported = try owner.backupWithControl(.{
            .format = @backingInt(format),
            .table_name = .fromSlice("docs"),
            .backup_root = .fromSlice(destination),
            .backup_id = .fromSlice("cut"),
            .sealed_handle_json = .fromSlice(pin.bytes()),
        });
        defer exported.deinit();
        var shards = try std.json.parseFromSlice([]backup.ShardSnapshot, alloc, exported.bytes(), .{});
        defer shards.deinit();
        try std.testing.expectEqual(@as(usize, 1), shards.value.len);
        try std.testing.expectEqual(@as(u64, 7105), shards.value[0].group_id);
        try std.testing.expect(shards.value[0].snapshot_path.len > 0);
    }
    var wrong_handle = handle.value;
    wrong_handle.digest[0] ^= 1;
    const wrong_json = try handoff.encode(alloc, wrong_handle);
    defer alloc.free(wrong_json);
    try std.testing.expectError(error.BackupSealMismatch, owner.backupWithControl(.{
        .table_name = .fromSlice("docs"),
        .backup_root = .fromSlice(root),
        .backup_id = .fromSlice("invalid-proof"),
        .sealed_handle_json = .fromSlice(wrong_json),
    }));
    owner.deinit();
    owner_open = false;
    // Reclamation is path-only and idempotent: no resident table/owner is
    // needed after a restore or table drop has retired the original source.
    const release_json = try handoff.encode(alloc, seal.Request{ .release = handle.value });
    defer alloc.free(release_json);
    for (0..2) |_| {
        var released = try context.reclaimBackupPinJson(.{
            .control = .{ .request_json = .fromSlice(release_json) },
            .replica_root = .fromSlice(root),
            .group_id = 7105,
        });
        released.deinit();
    }
}

test "opaque ordinary owner range initialization preserves durable authority and rejects unsafe reconciliation" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    var context = client.Context{};
    try context.ensure();
    defer context.deinit();
    const Driver = struct {
        fn put(owner: *client.Owner, key: []const u8) !void {
            const request = try std.fmt.allocPrint(std.testing.allocator, "{{\"inserts\":{{\"{s}\":{{\"value\":1}}}},\"sync_level\":\"write\"}}", .{key});
            defer std.testing.allocator.free(request);
            var response = try owner.batchJson("docs", request);
            response.deinit();
        }
    };
    inline for (.{ "fresh", "contained", "outside", "namespace", "deadline", "frozen" }) |scenario| {
        const path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ root, scenario });
        defer alloc.free(path);
        var options: abi.OpenRequest = .{
            .context = context.handle,
            .path = .fromSlice(path),
            .table_name = .fromSlice("docs"),
            .group_id = 7191,
            .has_identity_namespace = 1,
            .identity_table_id = 71,
            .identity_shard_id = 7191,
            .identity_range_id = 7191,
        };
        if (comptime !std.mem.eql(u8, scenario, "fresh") and !std.mem.eql(u8, scenario, "deadline")) {
            var unbounded = try client.Owner.open(options);
            defer unbounded.deinit();
            try Driver.put(&unbounded, if (std.mem.eql(u8, scenario, "outside")) "z" else "b");
            if (comptime std.mem.eql(u8, scenario, "frozen")) {
                const topology = @import("antfly_local_sources").storage_db_relational_integrity_topology_contract;
                const handoff = @import("antfly_local_sources").storage_db_relational_integrity_handoff_contract;
                const identity_request = try handoff.encode(alloc, @as(@import("antfly_local_sources").storage_db_relational_transition_contract.Request, .identity));
                defer alloc.free(identity_request);
                var identity_response: abi.OwnedBytes = .{};
                defer abi.antfly_storage_owner_buffer_destroy(&identity_response);
                try error_identity.statusToError(abi.antfly_storage_owner_relational_transition_read(unbounded.handle, &.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice(identity_request) }, &identity_response));
                var identity = try std.json.parseFromSlice(topology.Identity, alloc, identity_response.slice(), .{});
                defer identity.deinit();
                const fence: topology.Fence = .{
                    .role = .backup_snapshot,
                    .transition_id = 9191,
                    .attempt = 1,
                    .peer_group_id = 7191,
                    .owner_group_id = 7191,
                    .admission_epoch = identity.value.next_epoch,
                    .namespace = identity.value.namespace,
                    .catalog_digest = identity.value.catalog_digest,
                };
                const freeze = try handoff.encode(alloc, .{ ._relational_topology = topology.Command{ .action = .begin, .fence = fence } });
                defer alloc.free(freeze);
                var applied = try applyCommittedOwnerEntry(&unbounded, "docs", freeze, 1, 1);
                applied.deinit();
            }
        }
        options.has_initial_range = 1;
        options.initial_range_start = .fromSlice("a");
        options.initial_range_end = .fromSlice("m");
        if (comptime std.mem.eql(u8, scenario, "frozen")) {
            try std.testing.expectError(error.IntegrityTopologyBusy, client.Owner.open(options));
            options.has_initial_range = 0;
            options.initial_range_start = .{};
            options.initial_range_end = .{};
            var still_frozen = try client.Owner.open(options);
            defer still_frozen.deinit();
            try std.testing.expectError(error.IntegrityTopologyBusy, Driver.put(&still_frozen, "b"));
            continue;
        } else if (comptime std.mem.eql(u8, scenario, "outside")) {
            try std.testing.expectError(error.KeyOutOfRange, client.Owner.open(options));
            // A failed narrow reconciliation must not install its bounds.
            options.initial_range_start = .fromSlice("m");
            options.initial_range_end = .fromSlice("zz");
        } else if (comptime std.mem.eql(u8, scenario, "namespace")) {
            options.identity_table_id = 72;
            options.initial_range_start = .fromSlice("m");
            options.initial_range_end = .fromSlice("z");
            try std.testing.expectError(error.IdentityNamespaceMismatch, client.Owner.open(options));
            options.identity_table_id = 71;
            options.initial_range_start = .fromSlice("a");
            options.initial_range_end = .fromSlice("m");
        } else if (comptime std.mem.eql(u8, scenario, "deadline")) {
            options.initial_range_control.has_execution_deadline = 1;
            options.initial_range_control.execution_deadline_ns = 1;
            try std.testing.expectError(error.DeadlineExceeded, client.Owner.open(options));
            options.initial_range_control = .{};
        }
        {
            var bounded = try client.Owner.open(options);
            defer bounded.deinit();
            try Driver.put(&bounded, if (std.mem.eql(u8, scenario, "outside")) "z" else "b");
            try std.testing.expectError(error.KeyOutOfRange, Driver.put(&bounded, if (std.mem.eql(u8, scenario, "outside")) "b" else "z"));
        }
        // The creation hint is not transition authority. A stale descriptor
        // cannot change a range that was already committed by its owner.
        options.initial_range_start = .fromSlice("");
        options.initial_range_end = .fromSlice("");
        var reopened = try client.Owner.open(options);
        defer reopened.deinit();
        try std.testing.expectError(error.KeyOutOfRange, Driver.put(&reopened, if (std.mem.eql(u8, scenario, "outside")) "b" else "z"));
    }
}

test "opaque portable and native restore preserve bounded range through captured replicated pages" {
    const alloc = std.testing.allocator;
    const staging = @import("antfly_local_sources").storage_db_restore_staging_contract;
    const restore = @import("../api/restore_owner_contract.zig");
    const topology = @import("antfly_local_sources").storage_db_relational_integrity_topology_contract;
    const handoff = @import("antfly_local_sources").storage_db_relational_integrity_handoff_contract;
    const transition = @import("antfly_local_sources").storage_db_relational_transition_contract;
    const seal = @import("antfly_local_sources").storage_db_native_backup_seal_contract;
    const batch_wire = @import("antfly_local_sources").api_internal_batch;
    const Driver = struct {
        owner: *client.Owner,
        index: u64 = 0,

        fn call(self: *@This(), input: restore.Request) !restore.Response {
            const body = try handoff.encode(std.testing.allocator, input);
            defer std.testing.allocator.free(body);
            var captured = try self.owner.restoreControlJson(.{ .control = .{ .table_name = .fromSlice("docs"), .request_json = .fromSlice(body) } });
            defer captured.deinit();
            var prepared = try std.json.parseFromSlice(@import("../api/restore_owner.zig").Prepared, std.testing.allocator, captured.bytes(), .{ .allocate = .alloc_always });
            defer prepared.deinit();
            if (prepared.value.batch_json) |encoded| {
                var parsed = try batch_wire.parseInternalBatchRequest(std.testing.allocator, encoded);
                defer parsed.deinit(std.testing.allocator);
                try std.testing.expectEqual(input.scope.digest(), parsed.req.restore_staging_scope.?);
                const replay = try batch_wire.encodeBatchRequest(std.testing.allocator, parsed.req);
                defer std.testing.allocator.free(replay);
                self.index += 1;
                var applied = try applyCommittedOwnerEntry(self.owner, "docs", replay, 1, self.index);
                applied.deinit();
                return self.call(.{ .scope = input.scope, .action = .status });
            }
            return prepared.value.response;
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    var context = client.Context{};
    try context.ensure();
    defer context.deinit();
    const schema_bytes = try @import("antfly_local_sources").storage_schema.serializeSchema(scratch, .{});
    const source_namespace: @import("antfly_local_sources").storage_db_doc_identity.Namespace = .{ .table_id = 71, .shard_id = 7101, .range_id = 7101 };
    const source_path = try std.fmt.allocPrint(scratch, "{s}/source", .{root});
    var source = try client.Owner.open(.{
        .context = context.handle,
        .path = .fromSlice(source_path),
        .table_name = .fromSlice("docs"),
        .group_id = 7101,
        .has_identity_namespace = 1,
        .identity_table_id = 71,
        .identity_shard_id = 7101,
        .identity_range_id = 7101,
        .indexes_json = .fromSlice("{}"),
        .has_initial_range = 1,
        .initial_range_start = .fromSlice("a"),
        .initial_range_end = .fromSlice("m"),
    });
    defer source.deinit();
    var source_driver: Driver = .{ .owner = &source };
    var written = try source.batchJson("docs", "{\"inserts\":{\"b\":{\"value\":1},\"k\":{\"value\":2}},\"sync_level\":\"write\"}");
    written.deinit();
    var identity_response: abi.OwnedBytes = .{};
    defer abi.antfly_storage_owner_buffer_destroy(&identity_response);
    try error_identity.statusToError(abi.antfly_storage_owner_relational_transition_read(source.handle, &.{
        .table_name = .fromSlice("docs"),
        .request_json = .fromSlice(try handoff.encode(scratch, @as(transition.Request, .identity))),
    }, &identity_response));
    const identity = try std.json.parseFromSliceLeaky(topology.Identity, scratch, identity_response.slice(), .{});
    const fence: topology.Fence = .{
        .role = .backup_snapshot,
        .transition_id = 991,
        .attempt = 1,
        .peer_group_id = 7101,
        .owner_group_id = 7101,
        .admission_epoch = identity.next_epoch,
        .namespace = identity.namespace,
        .catalog_digest = identity.catalog_digest,
    };
    source_driver.index += 1;
    var frozen = try applyCommittedOwnerEntry(&source, "docs", try handoff.encode(scratch, .{ ._relational_topology = topology.Command{ .action = .begin, .fence = fence } }), 1, source_driver.index);
    frozen.deinit();
    var pin = try source.backupPinControlJson(.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice(try handoff.encode(scratch, seal.Request{ .seal = .{ .id = "bounded", .fence = fence } })) });
    defer pin.deinit();
    const pin_handle = try std.json.parseFromSliceLeaky(seal.Handle, scratch, pin.bytes(), .{});
    inline for (.{ abi.BackupFormat.portable, abi.BackupFormat.native }) |format| {
        const backup_id = "bounded-" ++ @tagName(format);
        var exported = try source.backupWithControl(.{
            .format = @backingInt(format),
            .table_name = .fromSlice("docs"),
            .backup_root = .fromSlice(root),
            .backup_id = .fromSlice(backup_id),
            .sealed_handle_json = .fromSlice(pin.bytes()),
        });
        defer exported.deinit();
        const shards = try std.json.parseFromSliceLeaky([]@import("antfly_local_sources").api_backup_contract.ShardSnapshot, scratch, exported.bytes(), .{});
        try std.testing.expectEqual(@as(usize, 1), shards.len);
        try std.testing.expectEqualStrings("a", shards[0].start_key);
        var digest: [32]u8 = undefined;
        _ = try std.fmt.hexToBytes(&digest, shards[0].artifact_sha256);
        const artifact: @import("../metadata/restore_staging.zig").SourceArtifact = .{
            .target_group_id = 7201,
            .source_namespace = source_namespace,
            .format = if (format == .portable) .portable else .native,
            .snapshot_path = shards[0].snapshot_path,
            .artifact_size_bytes = shards[0].artifact_size_bytes,
            .artifact_sha256 = digest,
            .native_manifest_size_bytes = shards[0].native_manifest_size_bytes,
            .native_manifest_sha256 = shards[0].native_manifest_sha256,
            .cohort_seal = pin_handle,
        };
        const target_scope: staging.Scope = .{
            .plan_id = @splat(4),
            .plan_digest = @splat(5),
            .source_artifact_digest = digest,
            .source_descriptor_digest = try artifact.digest(scratch),
            .source_namespace = source_namespace,
            .target_namespace = .{ .table_id = 72, .shard_id = 7201, .range_id = 7201 },
            .target_schema_digest = staging.digest(schema_bytes),
        };
        const target_bootstrap: staging.OwnerBootstrap = .{
            .scope = target_scope,
            .table_name = "docs",
            .schema_json = "",
            .indexes_json = "{}",
            .byte_range = .{ .start = "a", .end = "m" },
        };
        var target = try client.Owner.open(.{
            .context = context.handle,
            .path = .fromSlice(try std.fmt.allocPrint(scratch, "{s}/target-{s}", .{ root, @tagName(format) })),
            .table_name = .fromSlice("docs"),
            .group_id = 7201,
            .has_identity_namespace = 1,
            .identity_table_id = 72,
            .identity_shard_id = 7201,
            .identity_range_id = 7201,
            .indexes_json = .fromSlice("{}"),
            .restore_bootstrap_json = .fromSlice(try handoff.encode(scratch, target_bootstrap)),
        });
        defer target.deinit();
        var target_driver: Driver = .{ .owner = &target };
        _ = try target_driver.call(.{ .scope = target_scope, .action = .begin });
        const source_request: restore.Source = .{ .location = try std.fmt.allocPrint(scratch, "file://{s}", .{root}), .artifact = artifact };
        var final: restore.Response = undefined;
        for (0..256) |_| {
            final = try target_driver.call(.{ .scope = target_scope, .action = .import_page, .source = source_request, .max_rows = 1 });
            if (final.phase == .imported) break;
        }
        try std.testing.expectEqual(staging.Phase.imported, final.phase);
        try std.testing.expectEqual(@as(u64, 2), final.rows);
        _ = try target_driver.call(.{ .scope = target_scope, .action = .validate });
        _ = try target_driver.call(.{ .scope = target_scope, .action = .publish });
        var restored = try target.lookupJson("docs", "{\"key\":\"b\"}");
        defer restored.deinit();
        try std.testing.expect(std.mem.indexOf(u8, restored.bytes(), "1") != null);
    }
}

test "opaque hidden restore prepares without mutation and reopens exact canceled scope" {
    const alloc = std.testing.allocator;
    const staging = @import("antfly_local_sources").storage_db_restore_staging_contract;
    const restore = @import("../api/restore_owner_contract.zig");
    const Prepared = struct { response: restore.Response, batch_json: ?[]const u8 = null };
    // Restore also creates sibling source images, generation locks and
    // snapshots. Give the entire family of paths a per-test lifetime.
    // Hidden restore checks every path component without following links.
    // Use the physical directory even on systems where /tmp is a symlink.
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const path = try std.fs.path.join(alloc, &.{ root, "owner" });
    defer alloc.free(path);
    const snapshot_path = try std.fs.path.join(alloc, &.{ root, "seed" });
    defer alloc.free(snapshot_path);
    var storage_context = client.Context{};
    try storage_context.ensure();
    defer storage_context.deinit();
    const schema_bytes = try @import("antfly_local_sources").storage_schema.serializeSchema(alloc, .{});
    defer alloc.free(schema_bytes);
    const scope: staging.Scope = .{
        .plan_id = @splat(1),
        .plan_digest = @splat(2),
        .source_artifact_digest = @splat(3),
        .source_namespace = .{ .table_id = 70, .shard_id = 7001, .range_id = 7001 },
        .target_namespace = .{ .table_id = 71, .shard_id = 7102, .range_id = 7102 },
        .target_schema_digest = staging.digest(schema_bytes),
    };
    const bootstrap: staging.OwnerBootstrap = .{ .scope = scope, .table_name = "docs", .schema_json = "", .indexes_json = "{}", .byte_range = .{ .start = "", .end = "" } };
    const bootstrap_json = try std.json.Stringify.valueAlloc(alloc, bootstrap, .{});
    defer alloc.free(bootstrap_json);
    var options: abi.OpenRequest = .{
        .context = storage_context.handle,
        .path = .fromSlice(path),
        .table_name = .fromSlice("docs"),
        .group_id = 7102,
        .has_identity_namespace = 1,
        .identity_table_id = 71,
        .identity_shard_id = 7102,
        .identity_range_id = 7102,
        .indexes_json = .fromSlice("{}"),
        .restore_bootstrap_json = .fromSlice(bootstrap_json),
    };
    var owner = try client.Owner.open(options);
    var owner_open = true;
    defer if (owner_open) owner.deinit();
    const Control = struct {
        fn bootstrapAt(directory: []const u8, target: ?*client.Owner, context: *client.Context, table_id: u64) !std.json.Parsed(staging.OwnerBootstrap) {
            var bytes: abi.OwnedBytes = .{};
            try @import("kernel_error_identity").statusToError(abi.antfly_storage_owner_hidden_restore_json(if (target) |value| value.handle else null, &.{ .operation = .read_bootstrap, .context = context.handle, .path = .fromSlice(directory), .table_id = table_id }, &bytes));
            defer abi.antfly_storage_owner_buffer_destroy(&bytes);
            return std.json.parseFromSlice(staging.OwnerBootstrap, std.testing.allocator, bytes.slice(), .{ .allocate = .alloc_always });
        }
        fn call(allocator: std.mem.Allocator, target: *client.Owner, input: restore.Request) !std.json.Parsed(Prepared) {
            const body = try std.json.Stringify.valueAlloc(allocator, input, .{});
            defer allocator.free(body);
            var result = try target.restoreControlJson(.{ .control = .{ .table_name = .fromSlice("docs"), .request_json = .fromSlice(body) } });
            defer result.deinit();
            return std.json.parseFromSlice(Prepared, allocator, result.bytes(), .{ .allocate = .alloc_always });
        }
    };
    var begin = try Control.call(alloc, &owner, .{ .scope = scope, .action = .begin });
    defer begin.deinit();
    try std.testing.expectEqual(staging.Phase.reserved, begin.value.response.phase);
    try std.testing.expect(begin.value.batch_json != null);
    var before = try Control.call(alloc, &owner, .{ .scope = scope, .action = .status });
    defer before.deinit();
    try std.testing.expectEqual(staging.Phase.reserved, before.value.response.phase);
    {
        // Exercise the actual archive boundary, not just the HTTP adapter:
        // valid maximum-length JSON must reach the owner, while one byte over
        // the shared bound is a stable terminal request error. Whitespace
        // avoids building millions of test-only JSON nodes.
        const compact = try std.json.Stringify.valueAlloc(alloc, restore.Request{ .scope = scope, .action = .status }, .{});
        defer alloc.free(compact);
        const padded = try alloc.alloc(u8, restore.max_request_bytes + 1);
        defer alloc.free(padded);
        @memset(padded, ' ');
        @memcpy(padded[0..compact.len], compact);
        var result = try owner.restoreControlJson(.{ .control = .{ .table_name = .fromSlice("docs"), .request_json = .fromSlice(padded[0..restore.max_request_bytes]) } });
        defer result.deinit();
        var status = try std.json.parseFromSlice(Prepared, alloc, result.bytes(), .{});
        defer status.deinit();
        try std.testing.expectEqual(staging.Phase.reserved, status.value.response.phase);
        try std.testing.expect(status.value.batch_json == null);
        try std.testing.expectError(error.InvalidBackupRequest, owner.restoreControlJson(.{ .control = .{ .table_name = .fromSlice("docs"), .request_json = .fromSlice(padded) } }));
    }
    var applied = try applyCommittedOwnerEntry(&owner, "docs", begin.value.batch_json.?, 1, 1);
    applied.deinit();
    var cancel = try Control.call(alloc, &owner, .{ .scope = scope, .action = .cancel });
    defer cancel.deinit();
    try std.testing.expectEqual(staging.Phase.importing, cancel.value.response.phase);
    var canceled = try applyCommittedOwnerEntry(&owner, "docs", cancel.value.batch_json.?, 1, 2);
    canceled.deinit();
    var final = try Control.call(alloc, &owner, .{ .scope = scope, .action = .cancel });
    defer final.deinit();
    try std.testing.expectEqual(staging.Phase.canceled, final.value.response.phase);
    try std.testing.expect(final.value.batch_json == null);
    var warm_bootstrap = try Control.bootstrapAt(path, &owner, &storage_context, 71);
    defer warm_bootstrap.deinit();
    try std.testing.expectEqualDeep(scope, warm_bootstrap.value.scope);
    try std.testing.expectError(error.RestoreStagingScopeChanged, Control.bootstrapAt(path, &owner, &storage_context, 70));
    var snapshot_output: abi.OwnedBytes = .{};
    try @import("kernel_error_identity").statusToError(abi.antfly_storage_owner_hidden_restore_json(owner.handle, &.{ .operation = .capture_snapshot, .table_name = .fromSlice("docs"), .table_id = 71, .scope = scope.digest(), .snapshot_token = .fromSlice("canceled-owner"), .destination_root = .fromSlice(snapshot_path) }, &snapshot_output));
    abi.antfly_storage_owner_buffer_destroy(&snapshot_output);
    const captured = try tmp.dir.statFile(std.testing.io, "seed/store.bin", .{});
    try std.testing.expect(captured.kind == .file and captured.size != 0);
    owner.deinit();
    owner_open = false;
    var cold_bootstrap = try Control.bootstrapAt(path, null, &storage_context, 71);
    defer cold_bootstrap.deinit();
    try std.testing.expectEqualDeep(scope, cold_bootstrap.value.scope);
    try std.testing.expectError(error.RestoreStagingCanceled, client.Owner.open(options));
    options.restore_ha_replay = 1;
    owner = try client.Owner.open(options);
    owner.deinit();
    options.restore_ha_replay = 0;
    options.restore_cancel_recovery = 1;
    owner = try client.Owner.open(options);
    owner_open = true;
    var resumed = try Control.call(alloc, &owner, .{ .scope = scope, .action = .cancel });
    defer resumed.deinit();
    try std.testing.expectEqualDeep(final.value.response, resumed.value.response);
    var wrong_scope = scope;
    wrong_scope.plan_id[0] ^= 1;
    try std.testing.expectError(error.RestoreStagingScopeChanged, Control.call(alloc, &owner, .{ .scope = wrong_scope, .action = .status }));
    owner.deinit();
    owner_open = false;
    var changed_bootstrap = bootstrap;
    changed_bootstrap.indexes_json = "{} ";
    const changed_json = try std.json.Stringify.valueAlloc(alloc, changed_bootstrap, .{});
    defer alloc.free(changed_json);
    options.indexes_json = .fromSlice(changed_bootstrap.indexes_json);
    options.restore_bootstrap_json = .fromSlice(changed_json);
    try std.testing.expectError(error.RestoreStagingScopeChanged, client.Owner.open(options));
}

test "HA seed storage-owner boundary preserves exact operational errors" {
    try std.testing.expectError(
        error.InvalidArgument,
        client.hotStandbySeedActivate("{"),
    );
    try std.testing.expectError(
        error.InvalidStagingRoot,
        client.hotStandbySeedActivate(
            \\{"staging_root":"relative","target_root":"/valid","expected":{"generation":"gen","slot_name":"slot","identity":{"cluster_id":1,"timeline_id":1,"epoch":1}}}
        ),
    );
}

fn cleanup(path: []const u8) void {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
}

const TestWalOptions = struct {
    const Backend = enum { lsm, lsm_memory };
    const CommitBackend = enum { sync, worker_thread, async_io, adaptive };
    const Empty = struct {};

    backend: ?Backend = null,
    storage: ?*anyopaque = null,
    lsm_options: Empty = .{},
    clock: @import("antfly_local_sources").storage_sim_runtime.Clock = @import("antfly_local_sources").storage_sim_runtime.real_clock,
    commit_scheduler: @import("antfly_local_sources").storage_sim_runtime.CompletionScheduler = @import("antfly_local_sources").storage_sim_runtime.real_completion_scheduler,
    artificial_sync_delay_ns: u64 = 0,
    group_commit_window_ns: u64 = 0,
    group_commit_max_requests: usize = 64,
    commit_backend: CommitBackend = .adaptive,
    no_sync: bool = false,
    disable_compression: bool = false,
    read_only: bool = false,
    model_commit_backend_completions: bool = false,

    pub fn resolvedBackend(self: @This()) Backend {
        return self.backend orelse .lsm;
    }
};

test "opaque schema owner observation preserves native root scope without creating a job" {
    const alloc = std.testing.allocator;
    const job = @import("antfly_local_sources").storage_db_relational_nullability_job;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(path);
    var context: client.Context = .{};
    try context.ensure();
    defer context.deinit();
    var owner = try client.Owner.open(.{
        .context = context.handle,
        .path = .fromSlice(path),
        .table_name = .fromSlice("rows"),
        .group_id = 72,
        .has_identity_namespace = 1,
        .identity_table_id = 7,
        .identity_shard_id = 172,
        .identity_range_id = 272,
        .online_source_authority = 2,
    });
    defer owner.deinit();
    const binding: job.Binding = .{
        .id = @splat(1),
        .plan_digest = @splat(2),
        .owner = @splat(3),
        .fence = .{ .transition_id = 4, .attempt = 1, .admission_epoch = 1, .owner_group_id = 72, .peer_group_id = 72, .namespace = .{ .table_id = 7, .shard_id = 172, .range_id = 272 }, .catalog_digest = @splat(5), .role = .schema_validation },
        .authority = .native,
        .before_version = 1,
        .after_version = 2,
        .columns = 1,
        .before_schema = @splat(6),
        .after_schema = @splat(7),
        .before_public = @splat(8),
        .after_public = @splat(9),
        .after_catalog = @splat(10),
        .physical_catalog = @splat(11),
        .inputs = @splat(12),
        .projection_identity = @splat(13),
    };
    const first = try owner.nativeSchemaOwnerObservation("rows", binding, .{});
    try std.testing.expect(first.header == null and !first.replication_pending);
    try std.testing.expectEqual(@as(u64, 0), first.sequence);
    try std.testing.expect(first.physical_root_incarnation != 0);
    const second = try owner.nativeSchemaOwnerObservation("rows", binding, .{});
    try std.testing.expectEqualDeep(first, second);
    var foreign = binding;
    foreign.fence.namespace.range_id += 1;
    try std.testing.expectError(error.IdentityNamespaceMismatch, owner.nativeSchemaOwnerObservation("rows", foreign, .{}));
    try std.testing.expectError(error.DeadlineExceeded, owner.nativeSchemaOwnerObservation("rows", binding, .{ .execution_deadline_ns = 0 }));
    const json = try std.json.Stringify.valueAlloc(alloc, binding, .{});
    defer alloc.free(json);
    var output: abi.OwnedBytes = .{};
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_owner_native_schema_observation_json(owner.handle, &.{ .version = abi.abi_version - 1 }, &output));
    try std.testing.expect(output.ptr == null);
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_owner_native_schema_observation_json(owner.handle, &.{ .table_name = .{ .len = 4 }, .binding_json = .fromSlice(json) }, &output));
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_owner_native_schema_observation_json(owner.handle, &.{ .table_name = .fromSlice("rows"), .binding_json = .fromSlice(json), .control = .{ ._reserved0 = 1 } }, &output));
    const unknown = try std.fmt.allocPrint(alloc, "{{\"unexpected\":true,{s}", .{json[1..]});
    defer alloc.free(unknown);
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_owner_native_schema_observation_json(owner.handle, &.{ .table_name = .fromSlice("rows"), .binding_json = .fromSlice(unknown) }, &output));
    try std.testing.expect(output.ptr == null);
    try std.testing.expectEqualDeep(first, try owner.nativeSchemaOwnerObservation("rows", binding, .{}));
}

test "opaque schema owner acknowledgement owns bounded diagnostics without changing committed truth" {
    var result: client.Owner.NativeSchemaOwnerOutcome = .{ .header = null, .position = .{ .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 }, .sequence = 4 }, .duplicate = false, .replication_pending = true };
    var diagnostic: [600]u8 = @splat('x');
    result.copyDiagnostic(&diagnostic);
    @memset(&diagnostic, 'z');
    try std.testing.expect(result.replication_pending and result.failure_name_truncated);
    try std.testing.expectEqual(@as(usize, 256), result.errorName().?.len);
    try std.testing.expectEqual(@as(u8, 'x'), result.errorName().?[0]);
    var unicode: [603]u8 = undefined;
    for (0..201) |i| @memcpy(unicode[i * 3 ..][0..3], "\xe2\x82\xac");
    result.copyDiagnostic(&unicode);
    try std.testing.expect(result.failure_name_truncated);
    try std.testing.expectEqual(@as(usize, 255), result.errorName().?.len);
    try std.testing.expect(std.unicode.utf8ValidateSlice(result.errorName().?));
    result.copyDiagnostic("");
    try std.testing.expect(result.errorName() == null and !result.failure_name_truncated);
    try std.testing.expectEqual(@as(u64, 4), result.position.sequence);
}

test "compiled native primary preparation verifies its encrypted binding on reopen" {
    // Exercise the linked Raft apply path on a worker stack, as the data
    // runtime does. macOS gives the standalone test runner an 8 MiB main stack.
    const Worker = struct {
        fn run(result: *anyerror!void) void {
            result.* = exerciseNativePrimaryReopen();
        }
    };
    var result: anyerror!void = error.TestUnexpectedResult;
    const worker = try std.Thread.spawn(.{ .stack_size = 32 * 1024 * 1024 }, Worker.run, .{&result});
    worker.join();
    try result;
}

fn exerciseNativePrimaryReopen() !void {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const primary_path = try std.fs.path.join(a, &.{ root, "primary" });
    defer a.free(primary_path);
    try tmp.dir.writeFile(io, .{ .sub_path = "wrap.json", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, "wrap.json", a);
    defer a.free(key_path);

    var context: client.Context = .{};
    try context.ensure();
    defer context.deinit();
    var request: abi.NativePrimaryPrepareRequest = .{
        .create = 1,
        .context = context.handle,
        .metadata_incarnation = @splat('a'),
        .root_incarnation = @splat(1),
        .group_id = 19,
        .table_id = 3,
        .shard_id = 19,
        .range_id = 5,
        .policy_id = @splat(7),
        .path = .fromSlice(primary_path),
        .keyring_path = .fromSlice(key_path),
        .range_start = .fromSlice("a"),
        .range_end = .fromSlice("z"),
        .schema_json = .fromSlice("{}"),
    };
    var bad = request;
    bad.range_start = .{ .len = 1 };
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_native_primary_prepare(&bad));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "primary", .{}));

    try client.statusToError(abi.antfly_native_primary_prepare(&request));
    try std.testing.expectEqual(.file, (try tmp.dir.statFile(io, "primary/directory.key", .{})).kind);
    try std.testing.expectEqual(.file, (try tmp.dir.statFile(io, "primary/change_journal/directory.key", .{})).kind);
    try std.testing.expect(abi.antfly_native_primary_prepare(&request) != .ok);
    request.create = 0;
    try client.statusToError(abi.antfly_native_primary_prepare(&request));

    bad = request;
    bad.range_id += 1;
    try std.testing.expect(abi.antfly_native_primary_prepare(&bad) != .ok);
    bad = request;
    bad.range_end = .fromSlice("y");
    try std.testing.expect(abi.antfly_native_primary_prepare(&bad) != .ok);
    bad = request;
    bad.schema_json = .fromSlice("{ }");
    try std.testing.expect(abi.antfly_native_primary_prepare(&bad) != .ok);
    try client.statusToError(abi.antfly_native_primary_prepare(&request));

    const open: abi.NativePrimaryOpenRequest = .{
        .primary = request,
        .table_name = .fromSlice("encrypted-docs"),
        .lsm_root_generation = 1,
    };
    var wrong = open;
    wrong.primary.schema_json = .fromSlice("{ }");
    var missing_owner: ?*anyopaque = null;
    try std.testing.expect(abi.antfly_native_primary_open(&wrong, &missing_owner) != .ok);
    try std.testing.expect(missing_owner == null);
    const absent_path = try std.fs.path.join(a, &.{ root, "missing-native-primary" });
    defer a.free(absent_path);
    wrong = open;
    wrong.primary.path = .fromSlice(absent_path);
    try std.testing.expect(abi.antfly_native_primary_open(&wrong, &missing_owner) != .ok);
    try std.testing.expect(missing_owner == null);

    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "missing-native-primary", .{}));

    const batch_api = @import("antfly_local_sources").api_internal_batch;
    const doc_key = "b-sensitive-primary-key";
    const batch = try batch_api.encodeBatchRequest(a, .{ .writes = &.{.{ .key = doc_key, .value = "{\"v\":\"secret-ordered-primary-record\"}" }} });
    defer a.free(batch);
    {
        var writer = try client.Owner.openNativePrimary(open);
        defer writer.deinit();
        var inserted = try applyCommittedOwnerEntry(&writer, "encrypted-docs", batch, 3, 11);
        defer inserted.deinit();
        try writer.waitForSync("encrypted-docs", .write);
    }
    {
        var writer = try client.Owner.openNativePrimary(open);
        defer writer.deinit();
        var replay = try applyCommittedOwnerEntry(&writer, "encrypted-docs", batch, 3, 11);
        defer replay.deinit();
        var row = try writer.lookupJson("encrypted-docs", "{\"key\":\"b-sensitive-primary-key\"}");
        defer row.deinit();
        try std.testing.expect(std.mem.indexOf(u8, row.bytes(), "secret-ordered-primary-record") != null);
        const altered = try batch_api.encodeBatchRequest(a, .{ .writes = &.{.{ .key = doc_key, .value = "{\"v\":\"changed\"}" }} });
        defer a.free(altered);
        try std.testing.expectError(error.ConflictingOrderedApplyReceipt, applyCommittedOwnerEntry(&writer, "encrypted-docs", altered, 4, 11));
    }

    const restore_path = try std.fs.path.join(a, &.{ root, "restored-primary" });
    defer a.free(restore_path);
    var reopen: abi.NativePrimaryResumeRequest = .{ .writer = open, .restore_plan_digest = undefined };
    reopen.writer.primary.path = .fromSlice(restore_path);
    reopen.writer.primary.create = 1;
    try client.statusToError(abi.antfly_native_primary_prepare(&reopen.writer.primary));
    reopen.writer.primary.create = 0;

    const replay_api = @import("../api/native_restore_replay.zig");
    const birth = @import("../metadata/native_primary_birth.zig");
    const replay: replay_api.Request = .{
        .expected = .{
            .request = .{ .source = .{ .table_id = 27, .manifest_sha256 = @splat(0x15) }, .table_id = 3, .ordinal = 0 },
            .authority = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('a') },
            .reservation = @splat(0x31),
            .transition_generation = 0,
            .group_id = 19,
            .range_id = 5,
            .plan = @splat(0x28),
        },
        .rows = &.{},
        .archive = .{
            .source_group_id = 41,
            .source_range_id = 42,
            .ciphertext_sha256 = @splat(0x73),
            .row_count = 0,
            .version_floor = 1,
            .logical_digest = @import("../api/native_restore_transcript.zig").empty,
            .start = .{},
            .next = .{},
            .complete = true,
        },
    };
    try replay.validate();
    var schema = try @import("antfly_local_sources").api_local_tables.parseValidatedTableSchema(a, "{}");
    defer schema.deinit(a);
    const scope = replay.archive.?.scope(replay.expected, try birth.restoreSchemaDigest(a, schema));
    reopen.restore_plan_digest = scope.plan_digest;
    {
        var raw: ?*anyopaque = null;
        var rejected = reopen;
        rejected.writer.primary.version -= 1;
        rejected.restore_plan_digest = @splat(0);
        try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_native_primary_resume(&rejected, &raw));
        try std.testing.expect(raw == null);
        rejected.writer.primary.version = abi.abi_version;
        try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_native_primary_resume(&rejected, &raw));
        try std.testing.expect(raw == null);
        try client.statusToError(abi.antfly_native_primary_resume(&reopen, &raw));
        var writer: client.Owner = .{ .handle = raw orelse return error.TestUnexpectedResult };
        defer writer.deinit();
        const begin = try batch_api.encodeBatchRequest(a, .{ .restore_staging = .{ .begin = scope } });
        defer a.free(begin);
        var result = try applyCommittedOwnerEntry(&writer, "encrypted-docs", begin, 1, 1);
        defer result.deinit();
        try writer.waitForSync("encrypted-docs", .write);
    }
    {
        var raw: ?*anyopaque = null;
        try std.testing.expectEqual(abi.Status.restore_staging_scope_changed, abi.antfly_native_primary_open(&reopen.writer, &raw));
        try std.testing.expect(raw == null);
        var stale = reopen;
        stale.restore_plan_digest[0] ^= 1;
        try std.testing.expectEqual(abi.Status.restore_staging_scope_changed, abi.antfly_native_primary_resume(&stale, &raw));
        try std.testing.expect(raw == null);
        try client.statusToError(abi.antfly_native_primary_resume(&reopen, &raw));
        var writer: client.Owner = .{ .handle = raw orelse return error.TestUnexpectedResult };
        defer writer.deinit();
        var checkpoint: abi.OwnedBytes = .{};
        defer abi.antfly_storage_owner_buffer_destroy(&checkpoint);
        try client.statusToError(abi.antfly_storage_owner_hidden_restore_json(writer.handle, &.{
            .operation = .read_native_progress,
            .table_name = .fromSlice("encrypted-docs"),
            .table_id = 3,
            .scope = scope.digest(),
        }, &checkpoint));
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const completion = try replay.admitPage(arena.allocator(), checkpoint.slice(), scope, &.{}, .{ .term = 2, .index = 2 });
        try std.testing.expect(completion == .batch);
        const payload = try batch_api.encodeBatchRequest(arena.allocator(), completion.batch);
        var applied = try applyCommittedOwnerEntry(&writer, "encrypted-docs", payload, 2, 2);
        defer applied.deinit();
        // The private owner can apply normal Raft entries after import
        // completion. Public routing still requires metadata publication.
        var inserted = try applyCommittedOwnerEntry(&writer, "encrypted-docs", batch, 2, 3);
        defer inserted.deinit();
        try writer.waitForSync("encrypted-docs", .write);
    }
    {
        var raw: ?*anyopaque = null;
        try client.statusToError(abi.antfly_native_primary_resume(&reopen, &raw));
        var writer: client.Owner = .{ .handle = raw orelse return error.TestUnexpectedResult };
        defer writer.deinit();
        var row = try writer.lookupJson("encrypted-docs", "{\"key\":\"b-sensitive-primary-key\"}");
        defer row.deinit();
        try std.testing.expect(std.mem.indexOf(u8, row.bytes(), "secret-ordered-primary-record") != null);
    }

    const envelope = "primary/change_journal/directory.key";
    const moved_envelope = "primary/change_journal/directory.key.saved";
    try tmp.dir.rename(envelope, tmp.dir, moved_envelope, io);
    try std.testing.expectError(error.LsmDirectoryKeyMissing, client.Owner.openNativePrimary(open));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, envelope, .{}));
    try tmp.dir.rename(moved_envelope, tmp.dir, envelope, io);

    var tree = try tmp.dir.openDir(io, "primary", .{ .iterate = true });
    defer tree.close(io);
    var files = try tree.walk(a);
    defer files.deinit();
    while (try files.next(io)) |file| {
        if (file.kind != .file) continue;
        const bytes = try file.dir.readFileAlloc(io, file.basename, a, .limited(16 * 1024 * 1024));
        defer a.free(bytes);
        try std.testing.expect(std.mem.indexOf(u8, bytes, "b-sensitive-primary-key") == null);
        try std.testing.expect(std.mem.indexOf(u8, bytes, "secret-ordered-primary-record") == null);
    }
}

test "opaque WAL copies managed credentials and refuses plaintext fallback" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "wrap.json", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, "wrap.json", a);
    defer a.free(key_path);
    const path = try std.fmt.allocPrintSentinel(a, "{s}/wal", .{std.fs.path.dirname(key_path).?}, 0);
    defer a.free(path);
    var opts: wal_client.WalOptions = .{ .directory_keyring = .{ .owner = "consensus-197-3", .keyring_path = key_path } };
    const marker = "important-encrypted-consensus-payload";
    var original_id: [16]u8 = undefined;
    {
        const temporary_path = try a.dupe(u8, key_path);
        defer a.free(temporary_path);
        var temporary_owner = "consensus-197-3".*;
        var transient = opts;
        transient.directory_keyring = .{ .owner = &temporary_owner, .keyring_path = temporary_path };
        var wal = try wal_client.WAL.open(path.ptr, transient);
        defer wal.close();
        original_id = (try wal.directoryStoreId()).?;
        @memset(temporary_path, 'z');
        @memset(&temporary_owner, 'z');
        try std.testing.expectEqual(@as(u64, 1), try wal.append(marker));
        try wal.sync(true);
    }
    {
        opts.read_only = true;
        var wal = try wal_client.WAL.open(path.ptr, opts);
        defer wal.close();
        try std.testing.expectEqualDeep(original_id, (try wal.directoryStoreId()).?);
        const entry = (try wal.readAt(a, 1)).?;
        defer a.free(@constCast(entry.data));
        try std.testing.expectEqualStrings(marker, entry.data);
    }
    try std.testing.expectError(error.LsmDirectoryKeyRequired, wal_client.WAL.open(path.ptr, wal_client.WalOptions{ .read_only = true }));
    opts.directory_keyring.?.owner = "another-replica";
    try std.testing.expectError(error.CorruptInput, wal_client.WAL.open(path.ptr, opts));
    opts.directory_keyring = .{ .owner = "", .keyring_path = "" };
    try std.testing.expectError(error.InvalidArgument, wal_client.WAL.open(path.ptr, opts));
}

test "opaque WAL preserves durable operations and exact failure identity" {
    const root = "/tmp/antfly-storage-kernel-wal-owner";
    const path = root ++ "/wal";
    const bootstrap_path = root ++ "/bootstrap";
    const read_only_path = root ++ "/read-only";
    cleanup(root);
    defer cleanup(root);

    const path_z = try std.testing.allocator.dupeSentinel(u8, path, 0);
    defer std.testing.allocator.free(path_z);
    var rejected_open: abi.WalOpenResult = .{};
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_wal_open(&.{
        .path = .fromSlice(path),
        .disable_compression = 2,
    }, &rejected_open));
    try std.testing.expect(rejected_open.handle == null);
    var wal = try wal_client.WAL.open(path_z.ptr, TestWalOptions{ .disable_compression = true });
    defer wal.close();
    try std.testing.expect((try wal.directoryStoreId()) == null);
    var present: u8 = 1;
    var id: [16]u8 = @splat(9);
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_wal_directory_store_id(wal.handle, abi.abi_version - 1, &present, &id));
    try std.testing.expectEqual(@as(u8, 0), present);
    try std.testing.expectEqualDeep(@as([16]u8, @splat(0)), id);
    try wal.admitAppendBytes(5);
    try std.testing.expectError(error.WalRecordTooLarge, wal.admitAppendBytes(std.math.maxInt(usize)));
    try std.testing.expectEqual(@as(u64, 0), wal.lastLsn());
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_wal_admit_append_bytes(wal.handle, abi.abi_version - 1, 5));
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_wal_admit_append_bytes(null, abi.abi_version, 5));
    try std.testing.expectEqual(@as(u64, 1), try wal.append("alpha"));
    var rejected: abi.WalAppendResult = .{};
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_wal_append(wal.handle, &.{ .mode = @fromBackingInt(255) }, &rejected));
    try std.testing.expectEqual(@as(u64, 0), rejected.assigned_lsn);
    try std.testing.expectEqual(@as(u64, 2), try wal.appendSynced("beta"));
    try std.testing.expectEqual(@as(u64, 3), try wal.appendSyncedPair("payload", "vote"));
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_wal_append(wal.handle, &.{
        .mode = .synced_triple,
        .expected_next_lsn = 0,
        .data = .fromSlice("\xff\xff\xff\xff\xff\xff\xff\xff"),
    }, &rejected));
    try std.testing.expectEqual(@as(u64, 0), rejected.assigned_lsn);
    try std.testing.expectEqual(@as(u64, 5), try wal.appendSyncedTriple("decision", "next payload", "next vote"));
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_wal_append(wal.handle, &.{
        .mode = .synced_entries,
        .expected_next_lsn = 4,
        .data = .fromSlice("truncated"),
    }, &rejected));
    try std.testing.expectEqual(@as(u64, 0), rejected.assigned_lsn);
    try std.testing.expectEqual(@as(u64, 8), try wal.appendSyncedEntries(&.{ "p1", "d1", "p2", "d2" }));
    try std.testing.expectEqual(@as(u64, 11), wal.lastLsn());

    const entries = try wal.iterateFrom(std.testing.allocator, 1);
    defer {
        for (entries) |entry| std.testing.allocator.free(@constCast(entry.data));
        std.testing.allocator.free(entries);
    }
    try std.testing.expectEqual(@as(usize, 11), entries.len);
    try std.testing.expectEqualStrings("alpha", entries[0].data);
    try std.testing.expectEqualStrings("beta", entries[1].data);
    try std.testing.expectEqualStrings("payload", entries[2].data);
    try std.testing.expectEqualStrings("vote", entries[3].data);
    try std.testing.expectEqualStrings("decision", entries[4].data);
    try std.testing.expectEqualStrings("next payload", entries[5].data);
    try std.testing.expectEqualStrings("next vote", entries[6].data);
    for ([_][]const u8{ "p1", "d1", "p2", "d2" }, entries[7..]) |expected, entry|
        try std.testing.expectEqualStrings(expected, entry.data);

    const second = (try wal.readAt(std.testing.allocator, 2)).?;
    defer std.testing.allocator.free(@constCast(second.data));
    try std.testing.expectEqualStrings("beta", second.data);
    try wal.truncate(1);
    try std.testing.expect((try wal.readAt(std.testing.allocator, 1)) == null);

    try std.testing.expectError(error.WalLsnMismatch, wal.appendAt(9, "must-not-append"));
    try wal.truncateAfter(1);
    try std.testing.expectEqual(@as(u64, 2), try wal.append("gamma"));
    const stats = wal.statsSnapshot();
    try std.testing.expectEqual(@as(u64, 3), stats.append_calls);
    try std.testing.expectEqual(@as(u64, 3), stats.append_batch_calls);
    try std.testing.expectEqual(@as(u64, 12), stats.logical_entries);
    try std.testing.expectError(error.Overflow, wal.truncateAfter(std.math.maxInt(u64)));

    const bootstrap_z = try std.testing.allocator.dupeSentinel(u8, bootstrap_path, 0);
    defer std.testing.allocator.free(bootstrap_z);
    var bootstrap = try wal_client.WAL.open(bootstrap_z.ptr, TestWalOptions{});
    defer bootstrap.close();
    try std.testing.expectEqual(@as(u64, 7), try bootstrap.appendAt(7, "timeline"));

    const read_only_z = try std.testing.allocator.dupeSentinel(u8, read_only_path, 0);
    defer std.testing.allocator.free(read_only_z);
    {
        var writable = try wal_client.WAL.open(read_only_z.ptr, TestWalOptions{});
        defer writable.close();
        _ = try writable.append("durable");
    }
    var read_only = try wal_client.WAL.open(read_only_z.ptr, TestWalOptions{ .read_only = true });
    defer read_only.close();
    try std.testing.expectError(error.ReadOnly, read_only.admitAppendBytes(5));
    try std.testing.expectError(error.ReadOnly, read_only.append("rejected"));
    try std.testing.expectError(error.ReadOnly, read_only.appendSynced("rejected"));
    try std.testing.expectError(error.ReadOnly, read_only.appendSyncedPair("rejected", "vote"));
    try std.testing.expectError(error.ReadOnly, read_only.appendSyncedTriple("decision", "rejected", "vote"));

    try std.testing.expectError(
        error.UnsupportedKernelWalOptions,
        wal_client.WAL.open(path_z.ptr, TestWalOptions{ .backend = .lsm_memory }),
    );
}

test "opaque WAL idempotency survives truncation and reopen" {
    const path = "/tmp/antfly-storage-kernel-wal-idempotency";
    cleanup(path);
    defer cleanup(path);
    {
        var wal = try wal_client.WAL.open(path, wal_client.WalOptions{});
        defer wal.close();
        const first = try wal.appendIdempotent("receipt-1", "digest-a", "payload");
        try std.testing.expect(first.appended);
        try std.testing.expectEqual(@as(u64, 1), first.lsn);
        const retry = try wal.appendIdempotent("receipt-1", "digest-a", "payload");
        try std.testing.expect(!retry.appended);
        try std.testing.expectEqual(first.lsn, retry.lsn);
        try std.testing.expectError(error.IdempotencyConflict, wal.appendIdempotent("receipt-1", "digest-b", "changed"));
        try std.testing.expectError(error.InvalidIdempotencyKey, wal.appendIdempotent("", "digest", "payload"));
        _ = try wal.append("second");
        try wal.truncate(first.lsn);
        try std.testing.expect((try wal.readAt(std.testing.allocator, first.lsn)) == null);
    }
    var reopened = try wal_client.WAL.open(path, wal_client.WalOptions{});
    defer reopened.close();
    const retained = try reopened.appendIdempotent("receipt-1", "digest-a", "payload");
    try std.testing.expect(!retained.appended);
    try std.testing.expectEqual(@as(u64, 1), retained.lsn);
    try std.testing.expectEqual(@as(u64, 2), reopened.lastLsn());
    try std.testing.expectError(error.IdempotencyConflict, reopened.appendIdempotent("receipt-1", "digest-b", "changed"));
}

test "coarse aggregation ABI preserves results and semantic error identities" {
    const hit_bodies = [_][]const u8{
        "{\"category\":\"alpha\",\"price\":10}",
        "{\"category\":\"alpha\",\"price\":20}",
        "{\"category\":\"beta\",\"price\":30}",
    };
    var hits: [hit_bodies.len]client.AggregationHit = undefined;
    for (hit_bodies, 0..) |body, i| hits[i] = .{ .stored_data = .fromSlice(body) };

    const base = client.AggregationRequest{
        .total_hits = hit_bodies.len,
        .context_json = .fromSlice("{}"),
        .hits = &hits,
        .hit_count = hits.len,
    };
    var response = try client.aggregate(.{
        .total_hits = base.total_hits,
        .aggregations_json = .fromSlice("{\"by_category\":{\"type\":\"terms\",\"field\":\"category\",\"size\":10}}"),
        .context_json = base.context_json,
        .hits = base.hits,
        .hit_count = base.hit_count,
    });
    defer response.deinit();
    try std.testing.expect(std.mem.indexOf(u8, response.bytes(), "by_category") != null);
    try std.testing.expect(std.mem.indexOf(u8, response.bytes(), "alpha") != null);
    try std.testing.expect(std.mem.indexOf(u8, response.bytes(), "beta") != null);

    try std.testing.expectError(error.InvalidAggregation, client.aggregate(.{
        .total_hits = base.total_hits,
        .aggregations_json = .fromSlice("{\"bad\":{\"type\":\"histogram\",\"field\":\"price\",\"interval\":0}}"),
        .context_json = base.context_json,
        .hits = base.hits,
        .hit_count = base.hit_count,
    }));
    try std.testing.expectError(error.UnsupportedAggregation, client.aggregate(.{
        .total_hits = base.total_hits,
        .aggregations_json = .fromSlice("{\"unsupported_without_text_context\":{\"type\":\"significant_terms\",\"field\":\"category\",\"size\":10}}"),
        .context_json = base.context_json,
        .hits = base.hits,
        .hit_count = base.hit_count,
    }));
}

test "opaque storage context owns Lite system namespaces auth and table owners" {
    const root = "/tmp/antfly-storage-kernel-context-lite";
    const lite_path = root ++ "/standalone.aflite";
    const auth_path = root ++ "/auth";
    cleanup(root);
    defer cleanup(root);
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    try std.Io.Dir.cwd().createDirPath(io_impl.io(), root);

    var context = client.Context{};
    try context.ensureWith(.{
        .storage_kind = .lite,
        .storage_path = .fromSlice(lite_path),
        .auth_storage_path = .fromSlice(auth_path),
    });

    var catalog = try context.systemStore(std.testing.allocator, "system/metadata");
    var write = try catalog.beginWrite();
    try write.put("catalog", "{\"epoch\":2}");
    try write.commit();
    var read = try catalog.beginRead();
    try std.testing.expectEqualStrings("{\"epoch\":2}", try read.get("catalog"));
    read.abort();

    {
        const Store = @import("antfly_local_sources").storage_backend_erased.Store;
        const namespace = "system/api-transaction-sessions";
        var first = try context.systemStore(std.testing.allocator, namespace);
        defer first.deinit();
        var second = try context.systemStore(std.testing.allocator, namespace);
        defer second.deinit();

        try std.testing.expect(first.writeSerialization() == .intrinsic);
        try std.testing.expect(second.writeSerialization() == .intrinsic);
        var table = try context.systemStore(std.testing.allocator, "group-7002/table-db");
        defer table.deinit();
        try std.testing.expect(table.writeSerialization() == .unsupported);

        var seed = try first.beginWrite();
        try seed.put("counter", &.{0});
        try seed.commit();
        var discarded = try second.beginWrite();
        try discarded.put("counter", &.{100});
        discarded.abort();

        const Increment = struct {
            fn run(store: *Store) !void {
                for (0..8) |_| {
                    var txn = try store.beginWrite();
                    errdefer txn.abort();
                    const value = (try txn.get("counter"))[0];
                    try txn.put("counter", &.{value + 1});
                    try txn.commit();
                }
            }
        };
        var writer = try std.testing.io.concurrent(Increment.run, .{&first});
        defer _ = writer.cancel(std.testing.io) catch {};
        try Increment.run(&second);
        try writer.await(std.testing.io);
        var observed = try first.beginRead();
        defer observed.abort();
        try std.testing.expectEqualSlices(u8, &.{16}, try observed.get("counter"));
    }

    var auth_users = try context.systemStore(std.testing.allocator, "system/auth-users");
    var users = try client.singleNamespaceStore(
        std.testing.allocator,
        &auth_users,
        "usermgr_users",
    );
    var auth_write = try users.beginWrite();
    try auth_write.put(.{ .name = "usermgr_users" }, "userpass:admin", "hash");
    try auth_write.commit();
    {
        var check = try users.beginWrite();
        defer check.abort();
        try std.testing.expectError(error.InvalidArgument, check.openCursor(.{ .name = "usermgr_casbin" }));
        try std.testing.expectError(error.InvalidArgument, check.openCursor(.{ .name = null }));
        {
            var cursor = try check.openCursor(.{ .name = "usermgr_users" });
            defer cursor.close();
            const entry = (try cursor.seekAtOrAfter("userpass:")).?;
            try std.testing.expectEqualStrings("userpass:admin", entry.key);
            try std.testing.expectEqualStrings("hash", entry.value);
            try std.testing.expect((try cursor.next()) == null);
        }
        try check.delete(.{ .name = "usermgr_users" }, "userpass:admin");
    }
    var auth_read = try users.beginRead();
    var auth_cursor = try auth_read.openCursor(.{ .name = "usermgr_users" });
    const first = (try auth_cursor.first()).?;
    try std.testing.expectEqualStrings("userpass:admin", first.key);
    try std.testing.expectEqualStrings("hash", first.value);
    auth_cursor.close();
    auth_read.abort();

    var owner = try client.Owner.open(.{
        .context = context.handle,
        .path = .fromSlice("group-7001/table-db"),
        .table_name = .fromSlice("docs"),
        .group_id = 7001,
        .has_identity_namespace = 1,
        .identity_table_id = 7,
        .identity_shard_id = 7001,
        .identity_range_id = 7001,
    });
    var response = try owner.batchJson(
        "docs",
        "{\"inserts\":{\"doc:a\":{\"title\":\"alpha\"}},\"sync_level\":\"full_index\"}",
    );
    try std.testing.expect(std.mem.indexOf(u8, response.bytes(), "\"inserted\":1") != null);
    response.deinit();
    try std.testing.expectEqual(
        abi.Status.busy,
        abi.antfly_storage_context_destroy(context.handle),
    );

    const maintenance_status = context.maintenanceSource().status();
    try std.testing.expectEqualStrings("lite", maintenance_status.engine);
    try std.testing.expect(maintenance_status.maintenance.check);

    owner.deinit();
    users.deinit();
    auth_users.deinit();
    catalog.deinit();
    context.deinit();
}

test "opaque storage owner preserves source-vector policy and status across reopen" {
    const alloc = std.testing.allocator;
    var directory = try @import("antfly_local_sources").common_test_directory.TestDirectory.init("owner-source-vectors");
    defer directory.cleanup();
    const path = std.mem.span(directory.path().ptr);
    for ([_]abi.DenseEmbeddingStorage{ .vector_store, .persisted }, 0..) |policy, iteration| {
        var owner = try client.Owner.open(.{
            .path = .fromSlice(path),
            .table_name = .fromSlice("docs"),
            .group_id = 7001,
            .dense_embedding_storage = policy,
            .indexes_json = .fromSlice("{\"model\":{\"type\":\"embeddings\",\"external\":true,\"dimension\":3}}"),
        });
        defer owner.deinit();
        if (iteration == 0) {
            var response = try owner.batchJson("docs",
                \\{"inserts":{"a":{"_embeddings":{"model":[1,0,0]}}},"sync_level":"full_index"}
            );
            defer response.deinit();
        }
        // Observe immediately after reopen, before a query or write could
        // initialize a missing source store or repair its cached accounting.
        var response = try ownerStatusEventually(&owner, "docs");
        defer response.deinit();
        const Status = struct {
            source_vectors: ?struct { retained_payloads: u64 } = null,
        };
        var parsed = try std.json.parseFromSlice(Status, alloc, response.bytes(), .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        const source = parsed.value.source_vectors orelse return error.MissingSourceVectorStatus;
        try std.testing.expect(source.retained_payloads > 0);
    }
    var invalid_owner: ?*anyopaque = null;
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_owner_open(&.{
        .path = .fromSlice(path),
        .table_name = .fromSlice("docs"),
        .dense_embedding_storage = @fromBackingInt(999),
    }, &invalid_owner));
    try std.testing.expect(invalid_owner == null);
}

test "opaque storage owner fences exact source targets before acknowledging writes" {
    const Observer = struct {
        calls: std.atomic.Value(usize) = .init(0),
        status_changes: std.atomic.Value(usize) = .init(0),
        additive: std.atomic.Value(bool) = .init(false),
        reducing: std.atomic.Value(bool) = .init(false),
        invalid: std.atomic.Value(bool) = .init(false),
        fn statusChanged(ptr: ?*anyopaque, table: abi.BorrowedBytes) callconv(.c) void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            if (!std.mem.eql(u8, table.slice(), "docs")) self.invalid.store(true, .release);
            _ = self.status_changes.fetchAdd(1, .release);
        }
        fn notify(ptr: ?*anyopaque, table: abi.BorrowedBytes, group: u64, sequence: u64, has_sequence: u8, json: abi.BorrowedBytes) callconv(.c) void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            if (!std.mem.eql(u8, table.slice(), "docs") or group != 7001 or has_sequence == 0 or sequence == 0) self.invalid.store(true, .release);
            var targets = std.json.parseFromSlice([]@import("antfly_local_sources").storage_db_types.IndexTargetVisibility, std.heap.page_allocator, json.slice(), .{}) catch {
                self.invalid.store(true, .release);
                return;
            };
            defer targets.deinit();
            for (targets.value) |target| {
                if (!std.mem.eql(u8, target.index_name, "model")) continue;
                switch (target.serving_set_effect) {
                    .additive_only => self.additive.store(true, .release),
                    .may_reduce => self.reducing.store(true, .release),
                }
            }
            _ = self.calls.fetchAdd(1, .release);
        }
    };
    var observer = Observer{};
    var directory = try @import("antfly_local_sources").common_test_directory.TestDirectory.init("owner-target-observer");
    defer directory.cleanup();
    var owner = try client.Owner.open(.{
        .path = .fromSlice(std.mem.span(directory.path().ptr)),
        .table_name = .fromSlice("docs"),
        .group_id = 7001,
        .indexes_json = .fromSlice("{\"model\":{\"type\":\"embeddings\",\"external\":true,\"dimension\":3}}"),
        .target_observer = .{ .ctx = &observer, .notify = Observer.notify, .status_changed = Observer.statusChanged },
    });
    defer owner.deinit();
    var inserted = try owner.batchJson("docs", "{\"inserts\":{\"a\":{\"_embeddings\":{\"model\":[1,0,0]}}},\"sync_level\":\"full_index\"}");
    defer inserted.deinit();
    try std.testing.expect(observer.calls.load(.acquire) > 0);
    try std.testing.expect(observer.additive.load(.acquire));
    var deleted = try owner.batchJson("docs", "{\"deletes\":[\"a\"],\"sync_level\":\"full_index\"}");
    defer deleted.deinit();
    try std.testing.expect(observer.reducing.load(.acquire));
    for (0..500) |_| {
        if (observer.status_changes.load(.acquire) != 0) break;
        try std.testing.io.sleep(.fromMilliseconds(2), .awake);
    }
    try std.testing.expect(observer.status_changes.load(.acquire) > 0);
    try std.testing.expect(!observer.invalid.load(.acquire));
}

test "opaque storage owner schedules source verification after reopen without traffic" {
    const alloc = std.testing.allocator;
    const time = @import("antfly_platform").time;
    var directory = try @import("antfly_local_sources").common_test_directory.TestDirectory.init("owner-source-maintenance");
    defer directory.cleanup();
    const path = std.mem.span(directory.path().ptr);
    {
        var owner = try client.Owner.open(.{
            .path = .fromSlice(path),
            .table_name = .fromSlice("docs"),
            .group_id = 7001,
            .dense_embedding_storage = .vector_store,
            .indexes_json = .fromSlice("{\"model\":{\"type\":\"embeddings\",\"external\":true,\"dimension\":3}}"),
        });
        defer owner.deinit();
        var response = try owner.batchJson("docs",
            \\{"inserts":{"a":{"title":"retained","_embeddings":{"model":[1,0,0]}}},"sync_level":"full_index"}
        );
        defer response.deinit();
    }
    // Reopen with persisted policy and no requests that explicitly drain
    // maintenance. Status observation must not be required to perform GC.
    var owner = try client.Owner.open(.{
        .path = .fromSlice(path),
        .table_name = .fromSlice("docs"),
        .group_id = 7001,
    });
    defer owner.deinit();
    const deadline = time.monotonicNs() + 15 * std.time.ns_per_s;
    while (time.monotonicNs() < deadline) {
        var response = try ownerStatusEventually(&owner, "docs");
        defer response.deinit();
        const Status = struct {
            source_vectors: ?struct { collections: u64, retained_payloads: u64, live_payloads_at_collection: u64 } = null,
        };
        var parsed = try std.json.parseFromSlice(Status, alloc, response.bytes(), .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (parsed.value.source_vectors) |source| {
            if (source.collections > 0) {
                try std.testing.expectEqual(@as(u64, 1), source.retained_payloads);
                try std.testing.expectEqual(@as(u64, 1), source.live_payloads_at_collection);
                return;
            }
        }
        try std.testing.io.sleep(.fromMilliseconds(20), .awake);
    }
    return error.SourceVerificationDidNotRun;
}

fn applyRaftEntryEventually(owner: *client.Owner, table_name: []const u8, json: []const u8, term: u64, index: u64) !client.Response {
    return @import("committed_entry_fixture.zig").applyWithin(owner, table_name, json, term, index, 5 * std.time.ns_per_s);
}

/// Status is a nonblocking observation. Only wait for temporary apply-lock
/// contention, leaving every other failure and the deadline visible.
pub fn ownerStatusEventually(owner: *client.Owner, table: []const u8) !client.Response {
    const time = @import("antfly_platform").time;
    const deadline = time.monotonicNs() + 5 * std.time.ns_per_s;
    while (true) {
        return owner.runtimeStatusJson(table) catch |err| switch (err) {
            error.StorageBusy => {
                if (time.monotonicNs() >= deadline) return err;
                try std.testing.io.sleep(.fromMilliseconds(2), .awake);
                continue;
            },
            else => return err,
        };
    }
}

// textMemoryJson is, by design, an observational read that tries the owner's
// apply lock without waiting (storageOwnerTextMemoryJson ->
// trySnapshotTextMemoryAttributionStats): a concurrent background checkpoint
// or compaction worker from a preceding reconcile/full-index batch can hold
// that lock just long enough to surface a transient StorageBusy here, the
// same category of contention ownerStatusEventually already retries for
// runtimeStatusJson.
fn ownerTextMemoryEventually(owner: *client.Owner, table_name: []const u8) !client.Response {
    const time = @import("antfly_platform").time;
    const deadline = time.monotonicNs() + 5 * std.time.ns_per_s;
    while (true) {
        return owner.textMemoryJson(table_name) catch |err| switch (err) {
            error.StorageBusy => {
                if (time.monotonicNs() >= deadline) return err;
                try std.testing.io.sleep(.fromMilliseconds(2), .awake);
                continue;
            },
            else => return err,
        };
    }
}

test "selected owner readiness compiled internal LEANN query stays bounded across timeline activation and reopen" {
    const imports = @import("antfly_local_sources");
    const a = std.testing.allocator;
    var directory = try imports.common_test_directory.TestDirectory.init("owner-bounded-leann");
    defer directory.cleanup();
    const open: abi.OpenRequest = .{
        .path = .fromSlice(std.mem.span(directory.path().ptr)),
        .table_name = .fromSlice("docs"),
        .group_id = 7001,
        .lsm_root_generation = 1,
        .has_identity_namespace = 1,
        .identity_table_id = 7,
        .identity_shard_id = 7001,
        .identity_range_id = 7001,
        .has_initial_range = 1,
        .initial_range_start = .fromSlice("a"),
        .initial_range_end = .fromSlice("m"),
        .indexes_json = .fromSlice(
            \\{"profiles":{"type":"embeddings","external":true,"dimension":8,"algorithm":"leann","leann":{"max_degree":16}}}
        ),
    };
    const bounds = imports.storage_statement_read_fence.RankedRead.rangeDigest("a", "m");
    const instant = @FieldType(imports.storage_db_apply_receipts.visibility.Progress, "closed").tick(4);
    var entry: imports.storage_db_apply_receipts.visibility.Entry = undefined;
    for ([_]bool{ false, true }) |reopened| {
        var owner = try client.Owner.open(open);
        defer owner.deinit();
        const held = try owner.timelineOwner("docs", 7001);
        if (!reopened) {
            // The baseline adopts existing indexed rows. Once installed,
            // the old unpinned dense executor must never serve this query.
            var batch = try owner.batchJson("docs",
                \\{"inserts":{"b":{"body":"left","_embeddings":{"profiles":[1,0,0,0,0,0,0,0]}},"k":{"body":"right","_embeddings":{"profiles":[0.5,0.5,0,0,0,0,0,0]}}},"sync_level":"full_index"}
            );
            defer batch.deinit();
            entry = .{ .owner = .{ .lineage = @splat(1), .incarnation = held.binding.domain().? }, .term = 1, .index = 1, .predecessor = 0 };
            _ = try held.applyOrderedTimelineBaseline(entry, instant, bounds);
        } else {
            _ = try @import("committed_entry_fixture.zig").verifyTimelineBaseline(held, entry, instant, bounds);
        }
        // This is the bare internal group POST shape. Leave spare hit
        // capacity so a duplicate or a foreign posting cannot be hidden.
        var response = try owner.queryJson("docs",
            \\{"embeddings":{"profiles":[1,0,0,0,0,0,0,0]},"indexes":["profiles"],"limit":4}
        );
        defer response.deinit();
        try std.testing.expect(response.identityReadGeneration() != null);
        var parsed = try std.json.parseFromSlice(std.json.Value, a, response.bytes(), .{});
        defer parsed.deinit();
        const results = parsed.value.object.get("responses").?.array.items;
        try std.testing.expectEqual(1, results.len);
        const hits = results[0].object.get("hits").?.object.get("hits").?.array.items;
        try std.testing.expectEqual(2, hits.len);
        try std.testing.expectEqualStrings("b", hits[0].object.get("_id").?.string);
        try std.testing.expectEqualStrings("k", hits[1].object.get("_id").?.string);
    }
}

test "opaque storage owner preserves dense profiles and captured identity" {
    const alloc = std.testing.allocator;
    const path = "/tmp/antfly-owner-dense-profile";
    cleanup(path);
    defer cleanup(path);
    var owner = try client.Owner.open(.{
        .path = .fromSlice(path),
        .table_name = .fromSlice("docs"),
        .group_id = 7001,
        .has_identity_namespace = 1,
        .identity_table_id = 7,
        .identity_shard_id = 7001,
        .identity_range_id = 7001,
        .indexes_json = .fromSlice("{\"vec\":{\"type\":\"embeddings\",\"external\":true,\"dimension\":3}}"),
    });
    defer owner.deinit();
    // _embeddings-only writes are artifact patches and preserve an existing
    // source row; they do not create one. Seed source documents so presence
    // filtering can return the members whose profiling we are exercising.
    var batch = try owner.batchJson("docs",
        \\{"inserts":{"doc:a":{"title":"alpha","_embeddings":{"vec":[1,0,0]}},"doc:b":{"title":"beta","_embeddings":{"vec":[0,1,0]}}},"sync_level":"full_index"}
    );
    defer batch.deinit();
    var identity: ?u64 = null;
    for ([_]bool{ false, true }) |profile| {
        const request_json = try std.fmt.allocPrint(alloc, "{{\"embeddings\":{{\"vec\":[1,0,0]}},\"indexes\":[\"vec\"],\"limit\":2,\"fields\":[],\"profile\":{}}}", .{profile});
        defer alloc.free(request_json);
        var response = try owner.queryJson("docs", request_json);
        defer response.deinit();
        if (response.identityReadGeneration() == null) return error.MissingCapturedIdentity;
        if (identity) |expected| try std.testing.expectEqual(expected, response.identityReadGeneration().?);
        identity = response.identityReadGeneration();
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, response.bytes(), .{});
        defer parsed.deinit();
        const body = parsed.value.object.get("responses").?.array.items[0].object;
        const hits = body.get("hits").?.object.get("hits").?.array.items;
        try std.testing.expectEqual(@as(usize, 2), hits.len);
        try std.testing.expectEqualStrings("doc:a", hits[0].object.get("_id").?.string);
        try std.testing.expectEqualStrings("doc:b", hits[1].object.get("_id").?.string);
        for (hits) |hit| if (hit.object.get("_source")) |source|
            try std.testing.expect(source == .null);
        if (profile) {
            const profile_value = body.get("profile") orelse return error.MissingQueryProfile;
            const dense = (profile_value.object.get("dense_search") orelse return error.MissingDenseProfile).object;
            if (dense.get("search_route").?.string.len == 0) return error.MissingDenseRoute;
            try std.testing.expectEqual(@as(i64, 2), dense.get("returned_hit_count").?.integer);
            try std.testing.expectEqual(@as(i64, 0), dense.get("hbc_leaf_payload_stale").?.integer);
            if (!dense.contains("hbc_rerank_read_adaptive_inline_batches")) return error.MissingAdaptiveInlineCounter;
            if (!dense.contains("hbc_rerank_read_adaptive_wide_batches")) return error.MissingAdaptiveWideCounter;
            if (!dense.contains("hbc_rerank_read_adaptive_probe_ns")) return error.MissingAdaptiveProbeCounter;
        } else {
            if (body.get("profile")) |value| if (value != .null) return error.UnexpectedUnprofiledMetadata;
        }
    }
}

test "opaque storage owner rejects detached artifact jobs and replay observations" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    var owner = try client.Owner.open(.{
        .path = .fromSlice(path),
        .table_name = .fromSlice("docs"),
        .group_id = 7001,
        .has_identity_namespace = 1,
        .identity_table_id = 7,
        .identity_shard_id = 7001,
        .identity_range_id = 7001,
    });
    defer owner.deinit();
    const Case = struct {
        fn reject(handle: *client.Owner, operation: abi.ArtifactOperation, body: anytype, expected: anyerror) !void {
            const raw = try std.json.Stringify.valueAlloc(std.testing.allocator, body, .{});
            defer std.testing.allocator.free(raw);
            try std.testing.expectError(expected, handle.artifactOperationJson("docs", operation, raw, null, null, false));
        }
    };

    try Case.reject(&owner, .repair_issues, .{ .owner_table_id = 8 }, error.NotFound);
    // Only the original owner reaches exact-range input validation.
    try Case.reject(&owner, .reprocess_document_range, .{ .artifact_name = "units", .request = .{ .owner_table_id = 7, .exact = true } }, error.InvalidArgument);
    try Case.reject(&owner, .reprocess_document_range, .{ .artifact_name = "units", .request = .{ .owner_table_id = 8, .exact = true } }, error.NotFound);

    // After a scan lease is released, a replacement must reject deferred
    // work and observations for requests sent to the original writer.
    const digest: [32]u8 = @splat(1);
    try Case.reject(&owner, .reprocess_document, .{
        .owner_table_id = 8,
        .doc_key = "doc",
        .artifact_name = "units",
    }, error.DocIdentityNamespaceMismatch);
    try Case.reject(&owner, .reprocess_document, .{
        .owner_table_id = 8,
        .doc_key = "doc",
        .artifact_name = "units",
        .observe_extraction = digest,
    }, error.DocIdentityNamespaceMismatch);
    try Case.reject(&owner, .reprocess_document_range, .{
        .request = .{ .owner_table_id = 8 },
        .artifact_name = "units",
        .observe_invocation = .{ .digest = digest },
    }, error.DocIdentityNamespaceMismatch);
}

test "opaque storage owner performs coarse batch and query on one live DB" {
    // A fixed /tmp literal collides with any other process (including a
    // concurrent test run) that opens the same path, racing the storage
    // owner's process-wide generation/lease lifecycle and surfacing spurious
    // StorageBusy/LsmRootWriterAlreadyOpen failures. Use a per-run unique
    // directory like the rest of this file's tests.
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", std.testing.allocator);
    defer std.testing.allocator.free(root);
    const path = try std.fmt.allocPrint(std.testing.allocator, "{s}/batch-query", .{root});
    defer std.testing.allocator.free(path);
    const backup_root = try std.fmt.allocPrint(std.testing.allocator, "{s}/backups", .{root});
    defer std.testing.allocator.free(backup_root);

    var owner = try client.Owner.open(.{
        .path = .fromSlice(path),
        .table_name = .fromSlice("docs"),
        .group_id = 7001,
        .lsm_root_generation = 0,
        .has_identity_namespace = 1,
        .identity_table_id = 7,
        .identity_shard_id = 7001,
        .identity_range_id = 7001,
    });
    defer owner.deinit();

    var duplicate_owner: ?*anyopaque = null;
    try std.testing.expectEqual(abi.Status.lsm_root_writer_already_open, abi.antfly_storage_owner_open(&.{
        .path = .fromSlice(path),
        .table_name = .fromSlice("docs"),
        .has_identity_namespace = 1,
        .identity_table_id = 7,
        .identity_shard_id = 7001,
        .identity_range_id = 7001,
    }, &duplicate_owner));
    try std.testing.expect(duplicate_owner == null);

    const batch_json =
        \\{"inserts":{"doc:a":{"title":"alpha"},"doc:b":{"title":"beta"}},"sync_level":"full_index"}
    ;
    var batch_response = try owner.batchJson("docs", batch_json);
    defer batch_response.deinit();
    try std.testing.expect(std.mem.indexOf(u8, batch_response.bytes(), "\"inserted\":2") != null);

    // Streaming crosses the real provider archive, retains backpressure and
    // propagates caller-owned errors without passing Zig error-set ordinals.
    const ScanCapture = struct {
        starts: usize = 0,
        rows: usize = 0,
        stop_on_start: bool = false,
        stop_on_row: bool = false,
        fn start(ptr: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.starts += 1;
            if (self.stop_on_start) return error.ConsumerStoppedBeforeScan;
        }
        fn write(ptr: ?*anyopaque, bytes: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            try std.testing.expect(std.mem.endsWith(u8, bytes, "\n"));
            self.rows += 1;
            if (self.stop_on_row) return error.ConsumerStoppedAfterRow;
        }
        fn sink(self: *@This()) @import("antfly_local_sources").runtime_scan_sink.ScanStreamSink {
            return .{ .context = self, .start_fn = start, .write_fn = write };
        }
    };
    const scan_json = "{\"from_key\":\"\",\"to_key\":\"\",\"include_documents\":true}";
    var capture: ScanCapture = .{};
    try owner.scanStream("docs", scan_json, capture.sink());
    try std.testing.expectEqual(@as(usize, 1), capture.starts);
    try std.testing.expectEqual(@as(usize, 2), capture.rows);
    capture = .{ .stop_on_start = true };
    try std.testing.expectError(error.ConsumerStoppedBeforeScan, owner.scanStream("docs", scan_json, capture.sink()));
    try std.testing.expectEqual(@as(usize, 0), capture.rows);
    capture = .{ .stop_on_row = true };
    try std.testing.expectError(error.ConsumerStoppedAfterRow, owner.scanStream("docs", scan_json, capture.sink()));
    try std.testing.expectEqual(@as(usize, 1), capture.rows);
    const CancelScan = struct {
        fn always(_: ?*anyopaque) callconv(.c) u8 {
            return 1;
        }
        fn afterRow(ptr: ?*anyopaque) callconv(.c) u8 {
            const target: *ScanCapture = @ptrCast(@alignCast(ptr.?));
            return @intFromBool(target.rows != 0);
        }
    };
    capture = .{};
    try std.testing.expectError(error.Canceled, owner.scanStreamWithOptions("docs", scan_json, capture.sink(), .{ .cancellation_fn = CancelScan.always }));
    try std.testing.expectEqual(@as(usize, 0), capture.starts);
    try std.testing.expectError(error.DeadlineExceeded, owner.scanStreamWithOptions("docs", scan_json, capture.sink(), .{ .execution_deadline_ns = 0 }));
    try std.testing.expectEqual(@as(usize, 0), capture.starts);
    try std.testing.expectError(error.Canceled, owner.scanNdjsonWithOptions("docs", scan_json, .{ .cancellation_fn = CancelScan.always }));
    try std.testing.expectError(error.DeadlineExceeded, owner.scanNdjsonWithOptions("docs", scan_json, .{ .execution_deadline_ns = 0 }));
    try std.testing.expectError(error.Canceled, owner.scanStreamWithOptions("docs", scan_json, capture.sink(), .{ .cancellation_ctx = &capture, .cancellation_fn = CancelScan.afterRow }));
    try std.testing.expectEqual(@as(usize, 1), capture.rows);
    capture = .{};
    try std.testing.expectError(error.RelationalTableRequired, owner.scanStream("docs",
        \\{"from_key":"","to_key":"","include_documents":true,"relational_query_json":"{\"fields\":[]}"}
    , capture.sink()));
    // Failed typed preparation must never become a successful empty HTTP stream.
    try std.testing.expectEqual(@as(usize, 0), capture.starts);
    try std.testing.expectError(error.InvalidGraphMetricAction, owner.graphMetricMaintenanceJson("docs", "{\"operation\":\"metric_action_v1\"}"));

    var status_response = try ownerStatusEventually(&owner, "docs");
    defer status_response.deinit();
    try std.testing.expect(std.mem.indexOf(u8, status_response.bytes(), "\"source_doc_count\":2") != null);

    var observed_response = try owner.observedDynamicFieldCapabilitySetsJson(
        "docs",
        "{\"fields\":[],\"coverage_read_mode\":\"cached_only\"}",
        null,
        null,
        null,
    );
    defer observed_response.deinit();
    try std.testing.expectEqualStrings("[]", observed_response.bytes());

    const maintenance = try owner.maintenance("docs", .inspect);
    try std.testing.expectEqual(abi.abi_version, maintenance.version);
    try std.testing.expectEqual(@as(u8, 0), maintenance.progressed);
    try std.testing.expectError(error.InvalidArgument, owner.maintenance("articles", .inspect));
    const invalid_maintenance = abi.MaintenanceRequest{
        .action = std.math.maxInt(u32),
        .table_name = .fromSlice("docs"),
    };
    var invalid_maintenance_result: abi.MaintenanceResult = .{};
    try std.testing.expectEqual(
        abi.Status.invalid_argument,
        abi.antfly_storage_owner_maintenance(owner.handle, &invalid_maintenance, &invalid_maintenance_result),
    );

    var replicated_response = try owner.replicatedBatchJson(
        "docs",
        "{\"inserts\":{\"doc:c\":{\"title\":\"gamma\"}},\"sync_level\":\"full_index\"}",
    );
    defer replicated_response.deinit();
    try std.testing.expect(std.mem.indexOf(u8, replicated_response.bytes(), "\"inserted\":1") != null);

    // Exact Raft-entry apply must preserve the physical idempotence fence
    // across the opaque storage-owner ABI. In particular, replaying a
    // non-idempotent transform at the same term/index must be a no-op.
    var raft_insert_response = try applyCommittedOwnerEntry(
        &owner,
        "docs",
        "{\"inserts\":{\"doc:raft-counter\":{\"count\":0}},\"sync_level\":\"write\"}",
        3,
        40,
    );
    defer raft_insert_response.deinit();
    var raft_increment_response = try applyCommittedOwnerEntry(
        &owner,
        "docs",
        "{\"transforms\":[{\"key\":\"doc:raft-counter\",\"operations\":[{\"op\":\"$inc\",\"path\":\"count\",\"value\":1}]}],\"sync_level\":\"write\"}",
        3,
        41,
    );
    defer raft_increment_response.deinit();
    var raft_replay_response = try applyCommittedOwnerEntry(
        &owner,
        "docs",
        "{\"transforms\":[{\"key\":\"doc:raft-counter\",\"operations\":[{\"op\":\"$inc\",\"path\":\"count\",\"value\":1}]}],\"sync_level\":\"write\"}",
        3,
        41,
    );
    defer raft_replay_response.deinit();
    var raft_counter = try owner.lookupJson(
        "docs",
        "{\"key\":\"doc:raft-counter\",\"include_all_fields\":true}",
    );
    defer raft_counter.deinit();
    try std.testing.expect(std.mem.indexOf(u8, raft_counter.bytes(), "\"count\":1") != null);
    try std.testing.expectError(
        error.InvalidArgument,
        applyRaftEntryEventually(&owner, "docs", "{}", 0, 42),
    );
    try std.testing.expectError(error.InvalidBatchRequest, owner.batchJson("docs", "{"));
    try std.testing.expectError(error.InvalidBatchRequest, owner.replicatedBatchJson("docs", "{"));
    try owner.waitForSync("docs", .full_index);
    try owner.applyHotStandbyReplicationRecord("docs", .{
        .record_kind = 0x0012,
        .payload_codec = 0,
        .cluster_id = 1,
        .shard_id = 7001,
        .table_id = 7,
        .timeline_id = 1,
        .epoch = 1,
        .lsn = 1,
        .previous_lsn = 0,
    });

    const txn_id: [16]u8 = .{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15 };
    var txn_begin = try owner.replicatedBatchJson(
        "docs",
        "{\"_transaction\":{\"phase\":\"begin\",\"txn_id\":\"000102030405060708090a0b0c0d0e0f\",\"begin_timestamp\":\"42\",\"created_at_ns\":\"43\",\"topology_epoch\":\"7\",\"participants\":[\"table2:00000004:docs:7001\"]},\"sync_level\":\"write\"}",
    );
    defer txn_begin.deinit();
    try std.testing.expectEqual(abi.TxnStatus.pending, try owner.transactionStatus("docs", txn_id));
    var txn_prepare = try owner.replicatedBatchJson(
        "docs",
        "{\"inserts\":{\"doc:txn\":{\"title\":\"transactional\"}},\"_transaction\":{\"phase\":\"prepare\",\"txn_id\":\"000102030405060708090a0b0c0d0e0f\",\"topology_epoch\":\"7\"},\"sync_level\":\"write\"}",
    );
    defer txn_prepare.deinit();
    var txn_resolve = try owner.replicatedBatchJson(
        "docs",
        "{\"_transaction\":{\"phase\":\"resolve\",\"txn_id\":\"000102030405060708090a0b0c0d0e0f\",\"status\":\"committed\",\"commit_version\":\"44\"},\"sync_level\":\"full_index\"}",
    );
    defer txn_resolve.deinit();
    try std.testing.expectEqual(abi.TxnStatus.committed, try owner.transactionStatus("docs", txn_id));

    const query_json =
        \\{"query":{"match_all":{}},"limit":10}
    ;
    // A catalog label crosses both compiled archives without changing the
    // physical owner target. Serialization finishes before its borrowed storage
    // can be released; the response owns its public name.
    var labeled = label_scope: {
        const label = try std.testing.allocator.dupe(u8, "tenant.public.events");
        defer std.testing.allocator.free(label);
        const response = try owner.queryJsonWithOptions("docs", query_json, .{
            .execution = @import("antfly_local_sources").storage_local_query_controls.executionOptions(.{ .response_table_name = label }),
        });
        @memset(label, 0xaa);
        break :label_scope response;
    };
    defer labeled.deinit();
    try std.testing.expect(std.mem.indexOf(u8, labeled.bytes(), "\"table\":\"tenant.public.events\"") != null);
    try std.testing.expectError(error.Timeout, owner.queryJsonWithOptions("docs", query_json, .{
        .execution_deadline_ns = 1,
    }));
    const MidQueryCancellation = struct {
        checks: usize = 0,
        fn requested(ctx: ?*anyopaque) callconv(.c) u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.checks += 1;
            // First admission succeeds; cancellation changes as the request
            // crosses from the owner into the physical query provider.
            return @intFromBool(self.checks >= 2);
        }
    };
    var cancellation: MidQueryCancellation = .{};
    try std.testing.expectError(error.Cancelled, owner.queryJsonWithOptions("docs", query_json, .{
        .cancellation_ctx = &cancellation,
        .cancellation_fn = MidQueryCancellation.requested,
    }));
    try std.testing.expect(cancellation.checks >= 2);
    // A canceled operation must release all borrowed controls and read state.
    var after_cancel = try owner.queryJson("docs", query_json);
    after_cancel.deinit();

    try std.testing.expectError(error.InvalidArgument, owner.queryJson("articles", query_json));
    for ([_][]const u8{ "{", "{\"query_json\":\"{\"}" }) |invalid_json| {
        try std.testing.expectError(error.InvalidQueryRequest, owner.queryJson("docs", invalid_json));
    }
    // Kernel operations relay query-provider errors under the query version,
    // while failures originating in the outer owner retain its own version.
    try std.testing.expectError(error.InvalidQueryRequest, owner.preflightJson("docs", "{"));
    try std.testing.expectError(error.InvalidQueryRequest, owner.textStatsJson("docs", "{"));
    try std.testing.expectError(error.InvalidQueryRequest, owner.algebraicPartialsJson("docs", "{"));
    try std.testing.expectError(error.InvalidQueryRequest, owner.graphExpandJson("docs", "{", null, null, null));
    try std.testing.expectError(error.InvalidArgument, owner.preflightJson("other", "{}"));

    // The nested distributed -> storage-owner -> local-query path must retain
    // both the semantic status and its originating stage, not merely rethrow a
    // broad failure after the inner provider unwinds.
    var invalid_query_response: abi.QueryOwnedResponse = .{};
    var invalid_query_failure: abi.FailureIdentity = .{};
    const invalid_query_status = abi.antfly_storage_owner_query_json(
        owner.handle,
        &.{ .control = .{
            .version = abi.query_request_version,
            .table_name = .fromSlice("docs"),
            .request_json = .fromSlice("{"),
        } },
        &invalid_query_response,
        &invalid_query_failure,
    );
    try std.testing.expectEqual(abi.Status.invalid_query, invalid_query_status);
    try std.testing.expectEqual(invalid_query_status, invalid_query_failure.status);
    try std.testing.expectEqual(abi.FailureBoundary.local_query, invalid_query_failure.boundary);
    try std.testing.expectEqual(abi.query_abi_version, invalid_query_failure.boundary_version);
    try std.testing.expectEqual(
        @backingInt(abi.LocalQueryOperation.parse_internal_request),
        invalid_query_failure.operation,
    );
    try std.testing.expectEqualStrings("InvalidQueryRequest", invalid_query_failure.errorName());
    try std.testing.expect(invalid_query_failure.error_name_hash != 0);
    try std.testing.expectEqual(@as(u64, 0), invalid_query_response.buffer.len);

    var invalid_abi_response: abi.QueryOwnedResponse = .{};
    var invalid_abi_failure: abi.FailureIdentity = .{};
    var invalid_abi_request = abi.LocalQueryRequest{};
    invalid_abi_request.version = abi.query_abi_version - 1;
    const invalid_abi_status = abi.antfly_local_query_execute(
        &invalid_abi_request,
        &invalid_abi_response,
        &invalid_abi_failure,
    );
    try std.testing.expectEqual(abi.Status.invalid_abi, invalid_abi_status);
    try std.testing.expectEqual(invalid_abi_status, invalid_abi_failure.status);
    try std.testing.expectEqual(abi.FailureBoundary.local_query, invalid_abi_failure.boundary);
    try std.testing.expectEqual(
        @backingInt(abi.LocalQueryOperation.validate_request),
        invalid_abi_failure.operation,
    );
    try std.testing.expectEqualStrings("InvalidAbiVersion", invalid_abi_failure.errorName());

    // Reject an incompatible owner-issued capability before invoking it.
    // A poisoned context must never reach an owner callback.
    invalid_abi_request = .{ .execution = .{ .version = 0, .context = @ptrFromInt(1) }, .table_name = .fromSlice("docs"), .request_json = .fromSlice("{}") };
    const incompatible_db_status = abi.antfly_local_query_execute(&invalid_abi_request, &invalid_abi_response, &invalid_abi_failure);
    try std.testing.expectEqual(abi.Status.invalid_abi, incompatible_db_status);
    try std.testing.expectEqualStrings("InvalidAbiVersion", invalid_abi_failure.errorName());
    try std.testing.expectEqual(@as(u64, 0), invalid_abi_response.buffer.len);

    // Every operation family crossing the storage-owner boundary carries the
    // same complete envelope even when it remains in the storage unit.
    var operation_response: abi.OwnedBytes = .{};
    defer abi.antfly_storage_owner_buffer_destroy(&operation_response);
    var operation_failure: abi.FailureIdentity = .{};
    const invalid_algebraic_status = abi.antfly_storage_owner_algebraic_partials_json(
        owner.handle,
        &.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice("{") },
        &operation_response,
        &operation_failure,
    );
    try std.testing.expect(invalid_algebraic_status != .ok);
    try std.testing.expectEqual(invalid_algebraic_status, operation_failure.status);
    try std.testing.expectEqual(abi.FailureBoundary.local_query, operation_failure.boundary);
    try std.testing.expectEqual(abi.query_abi_version, operation_failure.boundary_version);
    try std.testing.expectEqual(
        @backingInt(abi.LocalQueryOperation.algebraic_partials),
        operation_failure.operation,
    );
    try std.testing.expect(operation_failure.error_name_hash != 0);

    const invalid_text_stats_status = abi.antfly_storage_owner_text_stats_json(
        owner.handle,
        &.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice("{") },
        &operation_response,
        &operation_failure,
    );
    try std.testing.expect(invalid_text_stats_status != .ok);
    try std.testing.expectEqual(invalid_text_stats_status, operation_failure.status);
    try std.testing.expectEqual(abi.FailureBoundary.local_query, operation_failure.boundary);
    try std.testing.expectEqual(abi.query_abi_version, operation_failure.boundary_version);
    try std.testing.expectEqual(
        @backingInt(abi.LocalQueryOperation.text_stats),
        operation_failure.operation,
    );
    try std.testing.expect(operation_failure.error_name_hash != 0);

    const invalid_preflight_status = abi.antfly_storage_owner_preflight_json(
        owner.handle,
        &.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice("{") },
        &operation_response,
        &operation_failure,
    );
    try std.testing.expect(invalid_preflight_status != .ok);
    try std.testing.expectEqual(invalid_preflight_status, operation_failure.status);
    try std.testing.expectEqual(abi.FailureBoundary.local_query, operation_failure.boundary);
    try std.testing.expectEqual(abi.query_abi_version, operation_failure.boundary_version);
    try std.testing.expectEqual(
        @backingInt(abi.LocalQueryOperation.preflight),
        operation_failure.operation,
    );
    try std.testing.expect(operation_failure.error_name_hash != 0);

    const invalid_graph_status = abi.antfly_storage_owner_graph_expand_json(
        owner.handle,
        &.{ .table_name = .fromSlice("docs"), .request_json = .fromSlice("{") },
        &operation_response,
        &operation_failure,
    );
    try std.testing.expect(invalid_graph_status != .ok);
    try std.testing.expectEqual(invalid_graph_status, operation_failure.status);
    try std.testing.expectEqual(abi.FailureBoundary.local_query, operation_failure.boundary);
    try std.testing.expectEqual(abi.query_abi_version, operation_failure.boundary_version);
    try std.testing.expectEqual(
        @backingInt(abi.LocalQueryOperation.parse_graph_expand),
        operation_failure.operation,
    );
    try std.testing.expect(operation_failure.error_name_hash != 0);

    const invalid_aggregation_status = abi.antfly_storage_aggregate_json(
        &.{ .context_json = .fromSlice("{"), .aggregations_json = .fromSlice("[]") },
        &operation_response,
        &operation_failure,
    );
    try std.testing.expect(invalid_aggregation_status != .ok);
    try std.testing.expectEqual(abi.FailureBoundary.storage_owner, operation_failure.boundary);
    try std.testing.expectEqual(
        @backingInt(abi.LocalQueryOperation.parse_aggregation),
        operation_failure.operation,
    );

    var query_response = try owner.queryJson("docs", query_json);
    defer query_response.deinit();
    try std.testing.expect(query_response.identityReadGeneration() != null);
    try std.testing.expect(std.mem.indexOf(u8, query_response.bytes(), "docs") != null);
    try std.testing.expect(std.mem.indexOf(u8, query_response.bytes(), "doc:a") != null);
    try std.testing.expect(std.mem.indexOf(u8, query_response.bytes(), "doc:b") != null);
    try std.testing.expect(std.mem.indexOf(u8, query_response.bytes(), "doc:txn") != null);

    var reconciled = false;
    for (0..64) |_| {
        const result = try owner.reconcile(
            "docs",
            "",
            "{\"full_text_index_v1\":{\"type\":\"full_text\"}}",
            "full_text_index_v1",
            true,
        );
        try std.testing.expect(result.state != .degraded);
        if (result.state == .complete) {
            reconciled = true;
            break;
        }
    }
    try std.testing.expect(reconciled);
    var text_response = try owner.queryJson(
        "docs",
        "{\"full_text_search\":{\"match\":\"alpha\",\"field\":\"title\"},\"indexes\":[\"full_text_index_v1\"],\"limit\":10}",
    );
    defer text_response.deinit();
    try std.testing.expect(std.mem.indexOf(u8, text_response.bytes(), "doc:a") != null);
    try std.testing.expect(std.mem.indexOf(u8, text_response.bytes(), "doc:b") == null);

    try std.testing.expectError(
        error.InvalidArgument,
        owner.configure("articles", "", "{}"),
    );
    const replacement_indexes_json =
        \\{"dense_idx":{"type":"embeddings","external":true,"dimension":3},
        \\ "full_text_index_v0":{"type":"full_text","enrichments":[{"name":"document_units_v1","kind":"asset","field":"url","content_type":"application/json","producer_json":"{\"type\":\"document_extraction\",\"config\":{}}"}]}}
    ;
    try owner.configure("docs", "", replacement_indexes_json);
    var dense_reconciled = false;
    for (0..64) |_| {
        const result = try owner.reconcile(
            "docs",
            "",
            replacement_indexes_json,
            "dense_idx",
            true,
        );
        try std.testing.expect(result.state != .degraded);
        if (result.state == .complete) {
            dense_reconciled = true;
            break;
        }
    }
    try std.testing.expect(dense_reconciled);
    // A target reconcile cannot replace its sibling dense index, even when
    // the desired catalog carries a newer sibling definition.
    const sibling_changed = try std.mem.replaceOwned(u8, std.testing.allocator, replacement_indexes_json, "\"dimension\":3", "\"dimension\":4");
    defer std.testing.allocator.free(sibling_changed);
    _ = try owner.reconcile("docs", "", sibling_changed, "full_text_index_v0", false);
    // Installing a replacement index does not backfill it. Complete the
    // targeted repair before checking query visibility later in this test.
    var replacement_text_reconciled = false;
    for (0..64) |_| {
        const result = try owner.reconcile("docs", "", sibling_changed, "full_text_index_v0", true);
        try std.testing.expect(result.state != .degraded);
        if (result.state == .complete) {
            try std.testing.expectEqual(@as(u32, 0), result.repair_remaining);
            replacement_text_reconciled = true;
            break;
        }
    }
    try std.testing.expect(replacement_text_reconciled);
    var replacement_text_query = try owner.queryJson(
        "docs",
        "{\"full_text_search\":{\"match\":\"alpha\",\"field\":\"title\"},\"indexes\":[\"full_text_index_v0\"],\"limit\":10}",
    );
    defer replacement_text_query.deinit();
    try std.testing.expect(std.mem.indexOf(u8, replacement_text_query.bytes(), "doc:a") != null);

    var indexed_batch = try owner.batchJson(
        "docs",
        "{\"inserts\":{\"doc:artifact\":{\"title\":\"artifact\",\"url\":\"data:text/plain;base64,YWxwaGEgYmV0YQ==\"},\"doc:c\":{\"title\":\"gamma\",\"_embeddings\":{\"dense_idx\":[1,0,0]}},\"doc:d\":{\"title\":\"delta\",\"_embeddings\":{\"dense_idx\":[0,1,0]}}},\"sync_level\":\"full_index\"}",
    );
    defer indexed_batch.deinit();
    var text_memory = try ownerTextMemoryEventually(&owner, "docs");
    defer text_memory.deinit();
    try std.testing.expect(std.mem.indexOf(u8, text_memory.bytes(), "\"text_indexes\":1") != null);
    var dense_response = try owner.queryJson(
        "docs",
        "{\"embeddings\":{\"dense_idx\":[1,0,0]},\"indexes\":[\"dense_idx\"],\"limit\":2}",
    );
    defer dense_response.deinit();
    const doc_c = std.mem.indexOf(u8, dense_response.bytes(), "doc:c") orelse return error.MissingDenseHit;
    const doc_d = std.mem.indexOf(u8, dense_response.bytes(), "doc:d") orelse return error.MissingDenseHit;
    try std.testing.expect(doc_c < doc_d);

    // The Raft owner has no dispatcher in this fixture. Extraction replay
    // must request admission again instead of publishing a local mutation.
    var reprocessed = try owner.artifactOperationJson(
        "docs",
        .reprocess_document,
        "{\"doc_key\":\"doc:artifact\",\"artifact_name\":\"document_units_v1\"}",
        null,
        null,
        false,
    );
    defer reprocessed.deinit();
    try std.testing.expect(std.mem.indexOf(u8, reprocessed.bytes(), "\"retry_admission\":true") != null);

    var corrupted = try owner.artifactOperationJson(
        "docs",
        .corrupt_embedding,
        "{\"doc_key\":\"doc:c\",\"index_name\":\"dense_idx\"}",
        null,
        null,
        false,
    );
    defer corrupted.deinit();
    var repair_issues = try owner.artifactOperationJson(
        "docs",
        .list_repair_issues,
        "{\"artifact_kind\":\"embedding\",\"limit\":10}",
        null,
        null,
        false,
    );
    defer repair_issues.deinit();
    try std.testing.expect(std.mem.indexOf(u8, repair_issues.bytes(), "\"issues\"") != null);

    const Cancel = struct {
        fn requested(_: ?*anyopaque) callconv(.c) u8 {
            return 1;
        }
    };
    try std.testing.expectError(error.Canceled, owner.artifactOperationJson(
        "docs",
        .repair_issues,
        "{\"artifact_kind\":\"embedding\",\"limit\":10}",
        null,
        Cancel.requested,
        false,
    ));
    var repaired = try owner.artifactOperationJson(
        "docs",
        .repair_issues,
        "{\"artifact_kind\":\"embedding\",\"limit\":10}",
        null,
        null,
        false,
    );
    defer repaired.deinit();
    try std.testing.expect(std.mem.indexOf(u8, repaired.bytes(), "\"scanned\":0") != null);

    try std.testing.expectError(error.InvalidArgument, owner.beginBulkIngest("articles"));
    var before_bulk_query = try owner.queryJson("docs", query_json);
    defer before_bulk_query.deinit();
    try std.testing.expect(std.mem.indexOf(u8, before_bulk_query.bytes(), "doc:a") != null);
    try owner.beginBulkIngest("docs");
    var bulk_batch = try owner.batchJson(
        "docs",
        "{\"inserts\":{\"doc:bulk\":{\"title\":\"bulk\"}},\"sync_level\":\"write\"}",
    );
    defer bulk_batch.deinit();
    try owner.finishBulkIngest(&.{
        .compact = 0,
        .table_name = .fromSlice("docs"),
    });
    var bulk_query = try owner.queryJson(
        "docs",
        "{\"query\":{\"match_all\":{}},\"limit\":10}",
    );
    defer bulk_query.deinit();
    var bulk_lookup = try owner.lookupJson("docs", "{\"key\":\"doc:bulk\",\"include_all_fields\":true}");
    defer bulk_lookup.deinit();
    try std.testing.expectEqualStrings("{\"title\":\"bulk\"}", bulk_lookup.bytes());
    try std.testing.expect(std.mem.indexOf(u8, bulk_query.bytes(), "doc:bulk") != null);

    try owner.beginBulkIngest("docs");
    try owner.abortBulkIngest("docs");
    var post_abort_batch = try owner.batchJson(
        "docs",
        "{\"inserts\":{\"doc:after-abort\":{\"title\":\"ordinary\"}},\"sync_level\":\"full_index\"}",
    );
    defer post_abort_batch.deinit();

    var portable_backup = try owner.backupJson(
        "docs",
        backup_root,
        "portable-owner",
        .portable,
    );
    defer portable_backup.deinit();
    try std.testing.expect(std.mem.indexOf(u8, portable_backup.bytes(), "\"group_id\":7001") != null);
    try std.testing.expect(std.mem.indexOf(u8, portable_backup.bytes(), "portable-owner/groups/7001.afb") != null);
    try std.testing.expect(std.mem.indexOf(u8, portable_backup.bytes(), "\"artifact_sha256\"") != null);

    var native_backup = try owner.backupJson(
        "docs",
        backup_root,
        "native-owner",
        .native,
    );
    defer native_backup.deinit();
    try std.testing.expect(std.mem.indexOf(u8, native_backup.bytes(), "\"group_id\":7001") != null);
    try std.testing.expect(std.mem.indexOf(u8, native_backup.bytes(), "native-owner") != null);
    try std.testing.expectError(
        error.InvalidArgument,
        owner.backupJson("articles", backup_root, "wrong-table", .native),
    );
}

test "opaque storage owner performs local extraction replay and child range routing" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", std.testing.allocator);
    defer std.testing.allocator.free(root);
    const path = try std.fmt.allocPrint(std.testing.allocator, "{s}/extraction", .{root});
    defer std.testing.allocator.free(path);
    var owner = try client.Owner.open(.{
        .path = .fromSlice(path),
        .table_name = .fromSlice("docs"),
        .group_id = 7001,
        .has_identity_namespace = 1,
        .identity_table_id = 7,
        .identity_shard_id = 7001,
        .identity_range_id = 7001,
        .online_source_authority = 2,
    });
    defer owner.deinit();
    try owner.configure("docs", "",
        \\{"full_text_index_v0":{"type":"full_text","enrichments":[{"name":"document_units_v1","kind":"asset","field":"url","content_type":"application/json","producer_json":"{\"type\":\"document_extraction\",\"config\":{}}"}]}}
    );
    var batch = try owner.batchJson("docs",
        \\{"inserts":{"doc:artifact":{"title":"artifact","url":"data:text/plain;base64,YWxwaGEgYmV0YQ=="}},"sync_level":"full_index"}
    );
    defer batch.deinit();

    var reprocessed = try owner.artifactOperationJson(
        "docs",
        .reprocess_document,
        "{\"doc_key\":\"doc:artifact\",\"artifact_name\":\"document_units_v1\"}",
        null,
        null,
        false,
    );
    defer reprocessed.deinit();
    try std.testing.expect(std.mem.indexOf(u8, reprocessed.bytes(), "\"handled\":true") != null);

    var reprocessed_range = try owner.artifactOperationJson(
        "docs",
        .reprocess_document_range,
        "{\"artifact_name\":\"document_units_v1\",\"request\":{\"from_key\":\"doc:a\",\"to_key\":\"doc:b\",\"limit\":1}}",
        null,
        null,
        false,
    );
    defer reprocessed_range.deinit();
    try std.testing.expect(std.mem.indexOf(u8, reprocessed_range.bytes(), "\"reprocessed\":1") != null);

    var placement = try owner.artifactOperationJson(
        "docs",
        .update_child_range_placement,
        "{\"doc_key\":\"doc:artifact\",\"artifact_name\":\"document_units_v1\",\"update\":{\"range_id\":\"range:000000\",\"placement\":\"remote\",\"owner_group_id\":7002,\"placement_generation\":3,\"route_status\":\"remote_committed\",\"split_eligible\":true}}",
        null,
        null,
        false,
    );
    defer placement.deinit();
    try std.testing.expect(std.mem.indexOf(u8, placement.bytes(), "\"handled\":true") != null);

    const ChildRangeCapture = struct {
        calls: usize = 0,
        owner_group_id: u64 = 0,
        saw_document: bool = false,
        saw_artifact: bool = false,

        fn dispatch(
            ptr: ?*anyopaque,
            owner_group_id: u64,
            request_json: abi.BorrowedBytes,
        ) callconv(.c) abi.Status {
            const self: *@This() = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
            self.calls += 1;
            self.owner_group_id = owner_group_id;
            self.saw_document = std.mem.indexOf(u8, request_json.slice(), "\"doc_key\":\"doc:artifact\"") != null;
            self.saw_artifact = std.mem.indexOf(u8, request_json.slice(), "\"artifact_name\":\"document_units_v1\"") != null;
            return .ok;
        }
    };
    var child_range_capture = ChildRangeCapture{};
    var routed_batch = try owner.batchJsonWithDocumentChildRangeDispatcher(
        "docs",
        "{\"inserts\":{\"doc:artifact\":{\"title\":\"artifact updated\",\"url\":\"data:text/plain;base64,YmV0YQ==\"}},\"sync_level\":\"full_index\"}",
        &child_range_capture,
        ChildRangeCapture.dispatch,
    );
    defer routed_batch.deinit();
    try std.testing.expectEqual(@as(usize, 1), child_range_capture.calls);
    try std.testing.expectEqual(@as(u64, 7002), child_range_capture.owner_group_id);
    try std.testing.expect(child_range_capture.saw_document);
    try std.testing.expect(child_range_capture.saw_artifact);

    var empty_child_batch = try owner.artifactOperationJson(
        "docs",
        .apply_child_range_batch,
        "{\"doc_key\":\"doc:artifact\",\"artifact_name\":\"document_units_v1\",\"batch\":{}}",
        null,
        null,
        false,
    );
    defer empty_child_batch.deinit();
    try std.testing.expect(std.mem.indexOf(u8, empty_child_batch.bytes(), "\"sequence\":0") != null);
}

test "linked storage checkpoint relay pins context until fenced detach" {
    const Sink = struct {
        fn wake(_: *anyopaque) callconv(.c) void {}
    };
    var context: client.Context = .{};
    try context.ensure();
    defer context.deinit();
    var target: u8 = 0;
    try context.attachCheckpointRelay(&target, Sink.wake);
    defer context.detachCheckpointRelay(&target);
    try std.testing.expectEqual(abi.Status.busy, abi.antfly_storage_context_destroy(context.handle));
    try std.testing.expectEqual(abi.Status.busy, abi.antfly_storage_context_checkpoint_relay(context.handle, &target, Sink.wake));
}

test "linked storage context stops optional maintenance for its own live owners" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const other_path = try std.fs.path.join(alloc, &.{ root, "other" });
    defer alloc.free(other_path);
    const path = try std.fs.path.join(alloc, &.{ root, "stopping" });
    defer alloc.free(path);

    var stopping: client.Context = .{};
    try stopping.ensure();
    defer stopping.deinit();
    var other: client.Context = .{};
    try other.ensure();
    defer other.deinit();
    var first = try client.Owner.open(.{ .context = stopping.handle, .path = .fromSlice(path), .table_name = .fromSlice("docs"), .group_id = 1 });
    defer first.deinit();
    var second = try client.Owner.open(.{ .context = other.handle, .path = .fromSlice(other_path), .table_name = .fromSlice("docs"), .group_id = 2 });
    defer second.deinit();

    _ = try first.maintenance("docs", .lsm_step_best_effort);
    stopping.stopPhysicalMaintenance();
    stopping.stopPhysicalMaintenance();
    try std.testing.expectError(error.Canceled, first.maintenance("docs", .lsm_step_best_effort));
    try std.testing.expectError(error.Canceled, first.maintenance("docs", .lsm_step));
    _ = try second.maintenance("docs", .lsm_step);
    _ = try second.maintenance("docs", .lsm_step_best_effort);

    var acknowledged = try first.batchJson("docs",
        \\{"inserts":{"a":{"value":"committed"}},"sync_level":"write"}
    );
    defer acknowledged.deinit();
    var result = try first.lookupJson("docs",
        \\{"key":"a"}
    );
    defer result.deinit();
    try std.testing.expect(std.mem.indexOf(u8, result.bytes(), "committed") != null);
}

test "opaque storage owner validates ABI and destruction is idempotent" {
    var invalid_context: ?*anyopaque = undefined;
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_context_create(&.{ .version = abi.abi_version + 1 }, &invalid_context),
    );
    try std.testing.expect(invalid_context == null);
    try std.testing.expectEqual(abi.Status.ok, abi.antfly_storage_context_destroy(null));

    var owner: ?*anyopaque = undefined;
    var invalid: abi.OpenRequest = .{};
    invalid.version = abi.abi_version + 1;
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_owner_open(&invalid, &owner));
    try std.testing.expect(owner == null);

    var invalid_configure: abi.ConfigureRequest = .{};
    invalid_configure.version = abi.abi_version + 1;
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_owner_configure(null, &invalid_configure),
    );

    var invalid_reconcile: abi.ReconcileRequest = .{};
    invalid_reconcile.version = abi.abi_version + 1;
    var reconcile_result: abi.ReconcileResult = .{};
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_owner_reconcile(null, &invalid_reconcile, &reconcile_result),
    );
    try std.testing.expectEqual(abi.abi_version, reconcile_result.version);

    var invalid_table: abi.TableRequest = .{};
    invalid_table.version = abi.abi_version + 1;
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_owner_bulk_begin(null, &invalid_table),
    );
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_owner_bulk_abort(null, &invalid_table),
    );
    var invalid_txn_status: abi.TransactionStatusRequest = .{};
    invalid_txn_status.version = abi.abi_version + 1;
    var txn_status_result: abi.TransactionStatusResult = .{};
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_owner_transaction_status(null, &invalid_txn_status, &txn_status_result),
    );
    try std.testing.expectEqual(abi.abi_version, txn_status_result.version);
    var invalid_bulk_finish: abi.BulkFinishRequest = .{};
    invalid_bulk_finish.version = abi.abi_version + 1;
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_owner_bulk_finish(null, &invalid_bulk_finish),
    );
    var invalid_maintenance: abi.MaintenanceRequest = .{};
    invalid_maintenance.version = abi.abi_version + 1;
    var maintenance_result: abi.MaintenanceResult = .{};
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_owner_maintenance(null, &invalid_maintenance, &maintenance_result),
    );
    try std.testing.expectEqual(abi.abi_version, maintenance_result.version);
    try std.testing.expectEqual(
        abi.Status.invalid_argument,
        abi.antfly_storage_owner_maintenance(null, &.{}, &maintenance_result),
    );

    var response: abi.OwnedBytes = .{};
    var invalid_batch_operation: abi.BatchJsonOperationRequest = .{
        .table_name = .fromSlice("docs"),
        .request_json = .fromSlice("{}"),
    };
    invalid_batch_operation.version = abi.abi_version + 1;
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_owner_batch_json(null, &invalid_batch_operation, &response),
    );
    try std.testing.expectEqual(@as(u64, 0), response.len);
    var invalid_operation: abi.JsonOperationRequest = .{
        .table_name = .fromSlice("docs"),
        .request_json = .fromSlice("{}"),
    };
    invalid_operation.version = abi.abi_version + 1;
    var invalid_sync: abi.SyncRequest = .{};
    invalid_sync.version = abi.abi_version + 1;
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_owner_wait_for_sync(null, &invalid_sync),
    );
    var invalid_hot_standby: abi.HAReplicationRecordRequest = .{};
    invalid_hot_standby.version = abi.abi_version + 1;
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_owner_apply_hot_standby_replication_record(null, &invalid_hot_standby),
    );
    var invalid_backup: abi.BackupRequest = .{};
    invalid_backup.version = abi.abi_version + 1;
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_owner_backup_json(null, &invalid_backup, &response),
    );
    try std.testing.expectEqual(@as(u64, 0), response.len);
    const invalid_backup_format = abi.BackupRequest{ .format = std.math.maxInt(u32) };
    try std.testing.expectEqual(
        abi.Status.invalid_argument,
        abi.antfly_storage_owner_backup_json(null, &invalid_backup_format, &response),
    );
    try std.testing.expectEqual(@as(u64, 0), response.len);
    var snapshot: ?*anyopaque = undefined;
    var invalid_snapshot: abi.SnapshotPrepareRequest = .{};
    invalid_snapshot.version = abi.abi_version + 1;
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_snapshot_prepare(&invalid_snapshot, &snapshot),
    );
    try std.testing.expect(snapshot == null);
    var invalid_restore: abi.RestorePrepareRequest = .{};
    invalid_restore.version = abi.abi_version + 1;
    var restore_result: abi.RestorePrepareResult = .{ .snapshot = @ptrFromInt(1) };
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_restore_prepare(&invalid_restore, &restore_result),
    );
    try std.testing.expectEqual(abi.abi_version, restore_result.version);
    try std.testing.expect(restore_result.snapshot == null);
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_restore_reconcile(&invalid_restore),
    );
    var invalid_restore_bootstrap: abi.RestoreBootstrapRequest = .{};
    invalid_restore_bootstrap.version = abi.abi_version + 1;
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_restore_apply_bootstrap(&invalid_restore_bootstrap),
    );
    invalid_restore_bootstrap = .{
        .replica_root_dir = .fromSlice("."),
        .group_id = 7,
        .destination_table_name = .{ .len = 1 },
    };
    try std.testing.expectEqual(
        abi.Status.invalid_argument,
        abi.antfly_storage_restore_apply_bootstrap(&invalid_restore_bootstrap),
    );
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_owner_restore_repair(null, &invalid_restore),
    );
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_snapshot_promote(null));
    var snapshot_publish_result: abi.SnapshotPublishResult = .{ .durability_uncertain = 1 };
    try std.testing.expectEqual(
        abi.Status.invalid_argument,
        abi.antfly_storage_snapshot_publish_prepared(null, &snapshot_publish_result),
    );
    try std.testing.expectEqual(@as(u8, 0), snapshot_publish_result.durability_uncertain);
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_snapshot_commit(null));
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_snapshot_rollback(null));
    abi.antfly_storage_snapshot_destroy(null);
    abi.antfly_storage_snapshot_destroy(null);
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_owner_replicated_batch_json(null, &invalid_operation, &response),
    );
    try std.testing.expectEqual(@as(u64, 0), response.len);
    var query_failure: abi.FailureIdentity = .{};
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_owner_preflight_json(null, &invalid_operation, &response, &query_failure),
    );
    try std.testing.expectEqual(abi.FailureBoundary.storage_owner, query_failure.boundary);
    try std.testing.expectEqual(@as(u64, 0), response.len);
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_owner_text_stats_json(null, &invalid_operation, &response, &query_failure),
    );
    try std.testing.expectEqual(abi.FailureBoundary.storage_owner, query_failure.boundary);
    try std.testing.expectEqual(@as(u64, 0), response.len);
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_owner_algebraic_partials_json(null, &invalid_operation, &response, &query_failure),
    );
    try std.testing.expectEqual(@as(u64, 0), response.len);
    const invalid_controlled = abi.ControlledJsonOperationRequest{ .version = abi.query_abi_version + 1 };
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_owner_graph_expand_json(null, &invalid_controlled, &response, &query_failure));
    try std.testing.expectEqual(@as(u64, 0), response.len);
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_owner_graph_hydrate_json(null, &invalid_controlled, &response, &query_failure));
    try std.testing.expectEqual(@as(u64, 0), response.len);
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_owner_graph_edges_json(null, &invalid_controlled, &response, &query_failure));
    try std.testing.expectEqual(@as(u64, 0), response.len);
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_owner_document_artifact_manifest_json(null, &invalid_operation, &response));
    try std.testing.expectEqual(@as(u64, 0), response.len);
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_owner_document_artifact_manifests_json(null, &invalid_operation, &response));
    try std.testing.expectEqual(@as(u64, 0), response.len);
    const invalid_artifact_operation = abi.ArtifactOperationRequest{ .version = abi.abi_version + 1 };
    try std.testing.expectEqual(
        abi.Status.invalid_abi,
        abi.antfly_storage_owner_artifact_operation_json(null, &invalid_artifact_operation, &response),
    );
    try std.testing.expectEqual(@as(u64, 0), response.len);
    const invalid_artifact_tag = abi.ArtifactOperationRequest{ .operation = std.math.maxInt(u32) };
    try std.testing.expectEqual(
        abi.Status.invalid_argument,
        abi.antfly_storage_owner_artifact_operation_json(null, &invalid_artifact_tag, &response),
    );
    try std.testing.expectEqual(@as(u64, 0), response.len);
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_owner_runtime_status_json(null, &invalid_operation, &response));
    try std.testing.expectEqual(@as(u64, 0), response.len);
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_owner_restore_state_json(null, &invalid_operation, &response));
    try std.testing.expectEqual(@as(u64, 0), response.len);

    try std.testing.expectError(error.InvalidQueryRequest, client.statusToError(.invalid_query));
    try std.testing.expectError(error.UnsupportedQueryRequest, client.statusToError(.unsupported_query));
    try std.testing.expectError(error.IndexNotFound, client.statusToError(.index_not_found));
    try std.testing.expectError(error.IdentityReadGenerationChanged, client.statusToError(.identity_read_generation_changed));
    try std.testing.expectError(error.Timeout, client.statusToError(.timeout));
    try std.testing.expectError(error.Cancelled, client.statusToError(.cancelled));
    try std.testing.expectError(
        error.DenseRepairBackpressure,
        client.statusToError(.dense_repair_backpressure),
    );

    var empty: abi.OwnedBytes = .{};
    abi.antfly_storage_owner_buffer_destroy(&empty);
    abi.antfly_storage_owner_buffer_destroy(&empty);
}

test "opaque storage owner transaction recovery crosses callback ABI" {
    const path = "/tmp/antfly-storage-kernel-owner-transaction-recovery";
    cleanup(path);
    defer cleanup(path);

    const Capture = struct {
        calls: std.atomic.Value(u32) = .init(0),

        fn resolve(
            ptr: ?*anyopaque,
            txn_id: *const abi.TxnId,
            participant: abi.BorrowedBytes,
            status: abi.TxnStatus,
            commit_version: u64,
        ) callconv(.c) abi.Status {
            const self: *@This() = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
            const expected_txn_id: [16]u8 = @splat(0x2a);
            if (!std.mem.eql(u8, &txn_id.bytes, &expected_txn_id) or
                !std.mem.eql(u8, participant.slice(), "table2:00000006:remote:9002") or
                status != .committed or commit_version != 102)
                return .invalid_argument;
            _ = self.calls.fetchAdd(1, .release);
            return .ok;
        }
    };
    var capture = Capture{};
    var owner = try client.Owner.open(.{
        .path = .fromSlice(path),
        .table_name = .fromSlice("docs"),
        .group_id = 9001,
        .transaction_recovery = .{
            .enabled = 1,
            .lease_owned = 1,
            .interval_ms = 10,
            .cutoff_ns = 1,
            .callback_ctx = &capture,
            .owner_id = .fromSlice("owner-test"),
            .resolve_participant_fn = Capture.resolve,
        },
    });
    defer owner.deinit();

    const txn_id: [16]u8 = @splat(0x2a);
    var begin = try owner.replicatedBatchJson(
        "docs",
        "{\"_transaction\":{\"phase\":\"begin\",\"txn_id\":\"2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a\",\"begin_timestamp\":\"100\",\"created_at_ns\":\"1\",\"topology_epoch\":\"0\",\"participants\":[\"table2:00000004:docs:9001\",\"table2:00000006:remote:9002\"]},\"sync_level\":\"write\"}",
    );
    begin.deinit();
    var resolve = try owner.replicatedBatchJson(
        "docs",
        "{\"_transaction\":{\"phase\":\"resolve\",\"txn_id\":\"2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a\",\"status\":\"committed\",\"commit_version\":\"102\"},\"sync_level\":\"write\"}",
    );
    resolve.deinit();

    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    for (0..500) |_| {
        if (capture.calls.load(.acquire) > 0) break;
        try io_impl.io().sleep(.fromMilliseconds(2), .awake);
    }
    try std.testing.expectEqual(@as(u32, 1), capture.calls.load(.acquire));

    var cleaned = false;
    for (0..500) |_| {
        _ = owner.transactionStatus("docs", txn_id) catch |err| {
            if (err == error.TxnNotFound) {
                cleaned = true;
                break;
            }
            return err;
        };
        try io_impl.io().sleep(.fromMilliseconds(2), .awake);
    }
    try std.testing.expect(cleaned);
}

test "opaque storage context reports the configured process budget" {
    const services = @import("kernel_runtime_services.zig");
    // Borrowed I/O makes budget resolution deterministic instead of clamping
    // the explicit limit to whichever host/container runs this regression.
    var executor = services.executor.Borrow.init(&std.testing.io);
    var small = client.Context{};
    try small.ensureWithRuntime(.{ .memory_limit_bytes = 64 * 1024 * 1024, .io = &executor });
    defer small.deinit();
    var large = client.Context{};
    try large.ensureWithRuntime(.{ .memory_limit_bytes = 128 * 1024 * 1024, .io = &executor });
    defer large.deinit();
    const small_metrics = try small.metrics();
    const large_metrics = try large.metrics();
    try std.testing.expect(small_metrics.resource_memory.hard_limit_bytes > 0);
    try std.testing.expect(large_metrics.resource_memory.hard_limit_bytes > small_metrics.resource_memory.hard_limit_bytes);
    const env = @import("antfly_platform").env;
    for ([_]*const abi.ContextMetricsResult{ &small_metrics, &large_metrics }) |metrics| {
        const limit: u64 = if (env.getenvU64("ANTFLY_DENSE_ORDINAL_MAP_MIB")) |mib|
            @as(u64, @min(mib, 4096)) << 20
        else
            @min(metrics.resource_memory.hard_limit_bytes / 32, 128 << 20);
        try std.testing.expectEqual(limit, metrics.ordinal_limit);
        try std.testing.expectEqual(0, metrics.ordinal_forward);
        try std.testing.expectEqual(0, metrics.ordinal_reverse);
        try std.testing.expectEqual(0, metrics.ordinal_bypasses);
        const enabled = @import("builtin").os.tag == .linux and env.getenvBool("ANTFLY_BENCH_OWNER_ALLOCATIONS");
        try std.testing.expectEqual(@as(u64, @intFromBool(enabled)), metrics.probe_enabled);
        try std.testing.expect(metrics.probe_idle_resident <= metrics.probe_sampled);
        if (!enabled) try std.testing.expectEqual(0, metrics.probe_live);
    }
    try std.testing.expect(small_metrics.resource_slice_count > 0);
    try std.testing.expect(small_metrics.resource_slice_count <= small_metrics.resource_slices.len);
}

test "opaque storage context enforces owner lifetime and shares process storage state" {
    const first_path = "/tmp/antfly-storage-kernel-context-first";
    const second_path = "/tmp/antfly-storage-kernel-context-second";
    cleanup(first_path);
    cleanup(second_path);
    defer cleanup(first_path);
    defer cleanup(second_path);

    var context: ?*anyopaque = null;
    try std.testing.expectEqual(abi.Status.ok, abi.antfly_storage_context_create(&.{}, &context));
    try std.testing.expect(context != null);
    var metrics: abi.ContextMetricsResult = .{};
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_context_metrics(null, &metrics));
    try std.testing.expectEqual(abi.Status.ok, abi.antfly_storage_context_metrics(context, &metrics));
    try std.testing.expectEqual(abi.abi_version, metrics.version);
    try std.testing.expectEqual(@as(u64, 0), metrics.lsm_cache_entry_count);
    const storage_context: client.Context = .{ .handle = context };
    try std.testing.expectEqual(0, metrics.read_trim_bytes);
    try std.testing.expectEqual(0, storage_context.trimDuringQueries());
    try std.testing.expectEqual(0, abi.antfly_storage_context_trim_during_queries(null));
    try std.testing.expectEqual(0, metrics.lsm_cache_data_block_used_bytes);
    try std.testing.expectEqual(0, metrics.lsm_cache_data_block_peak_used_bytes);
    try std.testing.expectEqual(0, metrics.lsm_cache_peak_used_bytes);
    // Exercise older layouts and the other branch's version namespace
    // without iterating through the 2^31 gap between the branches.
    const branch_bit: u32 = 0x8000_0000;
    for (71..(abi.abi_version & ~branch_bit) + 2) |version| {
        for ([_]u32{ 0, branch_bit }) |prefix| {
            const old_version = prefix | @as(u32, @intCast(version));
            if (old_version == abi.abi_version) continue;
            var old_caller: [@sizeOf(abi.ContextMetricsResult)]u8 align(@alignOf(abi.ContextMetricsResult)) = @splat(0xaa);
            std.mem.writeInt(u32, old_caller[0..4], old_version, .native);
            const as_result: *abi.ContextMetricsResult = @ptrCast(&old_caller);
            try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_context_metrics(context, as_result));
            try std.testing.expectEqual(old_version, std.mem.readInt(u32, old_caller[0..4], .native));
            for (old_caller[4..]) |byte| try std.testing.expectEqual(@as(u8, 0xaa), byte);
        }
    }
    try std.testing.expectEqual(
        abi.Status.invalid_argument,
        abi.antfly_storage_context_attach_inference_provider(context, null),
    );
    const fake_inference_handle: *anyopaque = @ptrFromInt(@alignOf(usize));
    try std.testing.expectEqual(
        abi.Status.ok,
        abi.antfly_storage_context_attach_inference_provider(context, fake_inference_handle),
    );

    var first = try client.Owner.open(.{
        .context = context,
        .path = .fromSlice(first_path),
        .table_name = .fromSlice("first"),
    });
    var second = try client.Owner.open(.{
        .context = context,
        .path = .fromSlice(second_path),
        .table_name = .fromSlice("second"),
    });
    try std.testing.expectEqual(
        abi.Status.busy,
        abi.antfly_storage_context_attach_inference_provider(context, fake_inference_handle),
    );
    try std.testing.expectEqual(abi.Status.busy, abi.antfly_storage_context_destroy(context));

    first.deinit();
    try std.testing.expectEqual(abi.Status.busy, abi.antfly_storage_context_destroy(context));
    second.deinit();
    try std.testing.expectEqual(abi.Status.ok, abi.antfly_storage_context_destroy(context));
}

test "opaque rejected Raft entry advances through empty batch without effects across reopen" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const path = try std.fmt.allocPrint(alloc, "{s}/rejected-entry", .{root});
    defer alloc.free(path);
    var context = client.Context{};
    try context.ensure();
    defer context.deinit();
    const options: abi.OpenRequest = .{ .context = context.handle, .path = .fromSlice(path), .table_name = .fromSlice("rows"), .group_id = 9191, .has_identity_namespace = 1, .identity_table_id = 91, .identity_shard_id = 9191, .identity_range_id = 9191, .schema_json = .fromSlice("{}") };
    {
        var owner = try client.Owner.open(options);
        defer owner.deinit();
        var initial = try applyCommittedOwnerEntry(&owner, "rows", "{\"inserts\":{\"a\":{\"n\":1}},\"sync_level\":\"write\"}", 3, 1);
        initial.deinit();
        // The raw authority has rejected entry two; only its exact native
        // applied marker advances. The rejected command is never forwarded.
        var rejected = try applyCommittedOwnerEntry(&owner, "rows", "{}", 3, 2);
        rejected.deinit();
    }
    {
        var owner = try client.Owner.open(options);
        defer owner.deinit();
        // A synthetic nonempty replay proves that the empty command persisted
        // its marker, not merely returned success without a durable effect.
        var replay = try applyCommittedOwnerEntry(&owner, "rows", "{\"inserts\":{\"a\":{\"n\":999}},\"sync_level\":\"write\"}", 3, 2);
        replay.deinit();
        var row = try owner.lookupJson("rows", "{\"key\":\"a\"}");
        defer row.deinit();
        try std.testing.expect(std.mem.indexOf(u8, row.bytes(), "\"n\":1") != null);
        try std.testing.expect(std.mem.indexOf(u8, row.bytes(), "999") == null);
        var next = try applyCommittedOwnerEntry(&owner, "rows", "{\"inserts\":{\"a\":{\"n\":2}},\"sync_level\":\"write\"}", 3, 3);
        next.deinit();
        var changed = try owner.lookupJson("rows", "{\"key\":\"a\"}");
        defer changed.deinit();
        try std.testing.expect(std.mem.indexOf(u8, changed.bytes(), "\"n\":2") != null);
    }
}

test "opaque native Raft snapshot captures once and stages native plus logical projection" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const source_path = try std.fmt.allocPrint(alloc, "{s}/native-source", .{root});
    defer alloc.free(source_path);
    const target_path = try std.fmt.allocPrint(alloc, "{s}/native-target", .{root});
    defer alloc.free(target_path);
    const raw_source_path = try std.fmt.allocPrint(alloc, "{s}/raw-source", .{root});
    defer alloc.free(raw_source_path);
    const raw_target_path = try std.fmt.allocPrint(alloc, "{s}/raw-target", .{root});
    defer alloc.free(raw_target_path);
    var context = client.Context{};
    try context.ensure();
    defer context.deinit();
    const schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"n":{"type":"integer"},"body":{"type":"string"}},"additionalProperties":false}}}}
    ;
    const options: abi.OpenRequest = .{ .context = context.handle, .path = .fromSlice(source_path), .table_name = .fromSlice("rows"), .group_id = 8181, .has_identity_namespace = 1, .identity_table_id = 81, .identity_shard_id = 8181, .identity_range_id = 8181, .schema_json = .fromSlice(schema), .indexes_json = .fromSlice("{\"full_text_index_v0\":{\"type\":\"full_text\"}}") };
    var owner = try client.Owner.open(options);
    defer owner.deinit();
    var response = try applyCommittedOwnerEntry(&owner, "rows", "{\"inserts\":{\"a\":{\"n\":9007199254740993,\"body\":\"aardvark\"}},\"_timestamp_ns\":\"1234\",\"sync_level\":\"write\"}", 2, 5);
    response.deinit();
    var source = try data_apply_client.RaftApplyStore.init(alloc, .{ .root_dir = raw_source_path, .context = context.handle });
    defer source.deinit();
    const protocol = @import("../common/data_raft_protocol.zig");
    const snapshot_protocol = if (protocol.batch_protocol_version >= protocol.native_snapshot_origin_protocol_version) protocol.native_snapshot_origin_protocol_version else protocol.batch_native_snapshot_protocol_version;
    const barrier = std.fmt.comptimePrint("{{\"table\":\"rows\",\"protocol_barrier\":{d},\"batch\":null}}", .{snapshot_protocol});
    var log: [25 + barrier.len]u8 = undefined;
    std.mem.writeInt(u32, log[0..4], 1, .little);
    std.mem.writeInt(u64, log[4..12], 2, .little);
    std.mem.writeInt(u64, log[12..20], 7, .little);
    log[20] = 0;
    std.mem.writeInt(u32, log[21..25], barrier.len, .little);
    @memcpy(log[25..], barrier);
    try source.applyBatch(8181, 7, &log);
    var prepared = (try source.prepareSnapshot(8181, 7)) orelse return error.TestExpectedEqual;
    defer prepared.deinit();
    try std.testing.expect(prepared.requiresNative());
    var capture = try owner.captureNativeRaftSnapshot(8181, 7);
    defer capture.deinit();
    var released: bool = false;
    const Release = struct {
        fn call(raw: ?*anyopaque) callconv(.c) void {
            const flag: *bool = @ptrCast(@alignCast(raw.?));
            flag.* = true;
        }
    };
    try capture.bindLease(&released, Release.call);
    try prepared.attachNative(capture.handle.?);
    capture.handle = null;
    try std.testing.expect(!released);
    var later = try applyCommittedOwnerEntry(&owner, "rows", "{\"inserts\":{\"later\":{\"n\":2}},\"_timestamp_ns\":\"1235\",\"sync_level\":\"write\"}", 2, 8);
    later.deinit();
    var artifact = try prepared.materializeFile(alloc);
    defer artifact.deinit(alloc);
    // Current cohorts still emit legacy native streams, never silently mint
    // a provenance receipt merely because this binary has its decoder.
    if (snapshot_protocol < protocol.native_snapshot_origin_protocol_version)
        try std.testing.expectEqual(@as(usize, 0), artifact.application_manifest.len);
    const bytes = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, artifact.path, alloc, .limited(artifact.size + 1));
    defer alloc.free(bytes);
    var target = try data_apply_client.RaftApplyStore.init(alloc, .{ .root_dir = raw_target_path, .context = context.handle });
    defer target.deinit();
    var target_options = options;
    target_options.path = .fromSlice(target_path);
    {
        var previous = try client.Owner.open(target_options);
        defer previous.deinit();
        var old_row = try applyCommittedOwnerEntry(&previous, "rows", "{\"inserts\":{\"old\":{\"n\":5,\"body\":\"previous\"}},\"_timestamp_ns\":\"1200\",\"sync_level\":\"write\"}", 1, 5);
        old_row.deinit();
    }
    var request: abi.SnapshotPrepareRequest = .{ .path = .fromSlice(target_path), .table_name = .fromSlice("rows"), .group_id = 8181, .identity_table_id = 81, .identity_shard_id = 8181, .identity_range_id = 8181, .schema_json = .fromSlice(schema), .encoded_snapshot = .fromSlice(bytes), .projection_store = target.handle, .expected_applied_index = 6 };
    var invalid: ?*anyopaque = null;
    try std.testing.expect(abi.antfly_storage_snapshot_prepare(&request, &invalid) != .ok);
    try std.testing.expect(invalid == null);
    request.expected_applied_index = 7;
    request.identity_shard_id = 8182;
    try std.testing.expect(abi.antfly_storage_snapshot_prepare(&request, &invalid) != .ok);
    try std.testing.expect(invalid == null);
    try std.testing.expect(try target.latestBatch(8181) == null);
    request.identity_shard_id = 8181;
    request.lsm_root_generation = 2;
    // Simulate losing native publication after raw projection preparation.
    // Retrying the same Raft snapshot must install the same cut, not recapture
    // the donor (whose live primary already advanced to index eight).
    var interrupted = try client.Snapshot.prepare(request);
    interrupted.deinit();
    try std.testing.expectEqual(@as(u64, 7), (try target.latestBatch(8181)).?.commit_index);
    // Crash with the incoming Raft snapshot durable but native publication
    // incomplete. Reopen through the real shared runtime recovery queue,
    // whose normal state-machine wrapper must install before marking applied.
    const raft_engine = @import("raft_engine");
    const replica_storage = @import("../raft/storage/mod.zig");
    const state_machine = @import("../raft/state_machine/mod.zig");
    var layout = try replica_storage.ReplicaPathLayout.initForReplica(alloc, root, 8181, 1);
    defer layout.deinit(alloc);
    {
        var persisted = try replica_storage.PersistentReplicaState.init(alloc, layout);
        defer persisted.deinit();
        try persisted.groupStorage().persistReady(8181, .{
            .hard_state = .{ .current_term = 1, .voted_for = 1, .commit_index = 5 },
            .snapshot = .{ .metadata = .{ .index = 5, .term = 1, .conf_state = .{ .voters = @constCast(&[_]u64{1}) } }, .data = @constCast("previous completed root") },
        });
        try persisted.setAppliedIndex(5);
        try persisted.groupStorage().persistReady(8181, .{
            .hard_state = .{ .current_term = 2, .voted_for = 1, .commit_index = 7 },
            .snapshot = .{ .metadata = .{ .index = 7, .term = 2, .conf_state = .{ .voters = @constCast(&[_]u64{1}) } }, .data = @constCast(bytes) },
        });
        try std.testing.expectEqual(@as(u64, 7), persisted.appliedIndex());
        try std.testing.expectEqual(@as(u64, 5), persisted.completedAppliedIndex());
    }
    var recovered = try replica_storage.PersistentReplicaState.init(alloc, layout);
    defer recovered.deinit();
    const Recovery = struct {
        request: abi.SnapshotPrepareRequest,
        options: abi.OpenRequest,
        state: *replica_storage.PersistentReplicaState,
        blocked: bool = true,
        installs: usize = 0,
        batches: usize = 0,
        verified: bool = false,

        fn build(_: *anyopaque, _: std.mem.Allocator, _: u64) ![]u8 {
            return error.UnexpectedSnapshotBuild;
        }
        fn batch(ptr: *anyopaque, value: state_machine.ApplyBatch) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const entries = try state_machine.decodeCommittedEntries(std.testing.allocator, value.entries_bytes);
            defer std.testing.allocator.free(entries);
            var reopened = try client.Owner.open(self.options);
            defer reopened.deinit();
            for (entries) |entry| {
                var result = try applyRaftEntryEventually(&reopened, "rows", entry.data, entry.term, entry.index);
                result.deinit();
            }
            self.batches += 1;
        }
        fn install(ptr: *anyopaque, _: std.mem.Allocator, group: u64, index: u64, encoded: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.blocked) return error.RaftApplyWriterUnavailable;
            try std.testing.expectEqual(@as(u64, 8181), group);
            try std.testing.expectEqual(@as(u64, 7), index);
            var exact = self.request;
            exact.encoded_snapshot = .fromSlice(encoded);
            var staged = try client.Snapshot.prepare(exact);
            defer staged.deinit();
            try staged.promote();
            _ = try staged.publishPrepared();
            try staged.commit();
            self.installs += 1;
        }
        fn verify(ptr: *anyopaque, _: u64, snapshot: ?raft_engine.core.types.Snapshot, entries: []const raft_engine.core.Entry, _: []const raft_engine.core.ReadState) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (snapshot == null and entries.len == 0) return;
            var reopened = try client.Owner.open(self.options);
            defer reopened.deinit();
            var row_at_cut = try reopened.lookupJson("rows", "{\"key\":\"a\"}");
            defer row_at_cut.deinit();
            try std.testing.expectError(error.NotFound, reopened.lookupJson("rows", "{\"key\":\"old\"}"));
            if (self.batches == 0) {
                try std.testing.expectError(error.NotFound, reopened.lookupJson("rows", "{\"key\":\"later\"}"));
            } else {
                var later_row = try reopened.lookupJson("rows", "{\"key\":\"later\"}");
                later_row.deinit();
            }
            self.verified = true;
        }
        fn complete(ptr: *anyopaque, _: u64, index: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expect(self.verified);
            try self.state.setAppliedIndex(index);
        }
    };
    var published_options = target_options;
    published_options.lsm_root_generation = 2;
    var recovery = Recovery{ .request = request, .options = published_options, .state = &recovered };
    var apply = state_machine.DataStateMachine{
        .alloc = alloc,
        .snapshot_builder = .{ .ptr = &recovery, .vtable = &.{ .build_snapshot = Recovery.build, .install_snapshot = Recovery.install, .apply_batch = Recovery.batch } },
        .delegate = .{ .ptr = &recovery, .vtable = &.{ .apply_ready = Recovery.verify } },
        .applied_sink = .{ .ptr = &recovery, .vtable = &.{ .set_applied_index = Recovery.complete } },
    };
    var runtime = raft_engine.runtime.MultiRaft.init(alloc, .{}, .{ .state_machine = apply.stateMachine(), .group_storage = recovered.groupStorage() });
    defer runtime.deinit();
    var reads = @import("../raft/read_gate.zig").AppliedReadTracker.init(alloc, 999);
    defer reads.deinit();
    var read_buffer: [96]u8 = undefined;
    const read = try reads.register(8181, &read_buffer);
    reads.observeReadStates(8181, &.{.{ .index = 7, .request_ctx = @constCast(read.request_ctx) }});
    _ = try runtime.ensureReplica(.{
        .group = .{ .group_id = 8181, .local_node_id = 1, .raft_config = .{ .id = 1, .group_id = 8181, .peers = &.{1}, .election_tick = 5, .heartbeat_tick = 1, .applied = recovered.completedAppliedIndex() }, .storage = recovered.storage() },
        .recover_persisted_snapshot = true,
    });
    _ = try runtime.processReady(8181);
    try reads.noteApplied(8181, recovered.completedAppliedIndex());
    try std.testing.expect(!reads.takeCompleted(read.token));
    try std.testing.expectEqual(@as(usize, 0), recovery.installs);
    {
        var previous = try client.Owner.open(target_options);
        defer previous.deinit();
        var old_row = try previous.lookupJson("rows", "{\"key\":\"old\"}");
        old_row.deinit();
        try std.testing.expectError(error.NotFound, previous.lookupJson("rows", "{\"key\":\"a\"}"));
    }
    recovery.blocked = false;
    for (0..8) |_| {
        _ = try runtime.processReady(8181);
        if (recovered.completedAppliedIndex() == 7) break;
    } else return error.SnapshotRecoveryDidNotComplete;
    try std.testing.expectEqual(@as(usize, 1), recovery.installs);
    {
        const local = @import("antfly_local_sources");
        const snapshots = @import("../raft/storage/native_snapshot.zig");
        const source_root = try local.storage_db_root_identity.load(alloc, std.testing.io, source_path);
        const destination_root = try local.storage_db_root_identity.load(alloc, std.testing.io, target_path);
        const ns = local.storage_db_online_source_contract.namespaceBytes(.{ .table_id = 81, .shard_id = 8181, .range_id = 8181 });
        const installed = try snapshots.loadInstalledOrigin(alloc, std.testing.io, target_path, 8181, ns, destination_root.incarnation);
        if (protocol.nativeSnapshotOriginEnabled(snapshot_protocol)) {
            const value = installed orelse return error.TestUnexpectedResult;
            try std.testing.expectEqual(source_root.incarnation, value.source.physical_root_incarnation);
            try std.testing.expectEqual(destination_root.incarnation, value.destination_root_incarnation);
            try std.testing.expectEqual(@as(u64, 5), value.source.applied.?.index);
            try std.testing.expectEqual(@as(u64, 7), value.through_index);
        } else try std.testing.expect(installed == null);
        try std.testing.expect(source_root.incarnation != destination_root.incarnation);
    }
    try reads.noteApplied(8181, recovered.completedAppliedIndex());
    try std.testing.expect(reads.takeCompleted(read.token));
    target_options = published_options;
    {
        var restored = try client.Owner.open(target_options);
        defer restored.deinit();
        var row = try restored.lookupJson("rows", "{\"key\":\"a\"}");
        defer row.deinit();
        try std.testing.expect(std.mem.indexOf(u8, row.bytes(), "9007199254740993") != null);
        try std.testing.expectError(error.NotFound, restored.lookupJson("rows", "{\"key\":\"old\"}"));
        var search = try restored.queryJson("rows", "{\"full_text_search\":{\"match\":\"aardvark\",\"field\":\"body\"},\"indexes\":[\"full_text_index_v0\"],\"limit\":10}");
        defer search.deinit();
        try std.testing.expect(std.mem.indexOf(u8, search.bytes(), "aardvark") != null);
    }
    var range = try target.currentRange(alloc, 8181);
    defer range.deinit(alloc);
    var page = try target.groupStatePageInRange(alloc, 8181, .{ .start = range.start, .end = range.end }, null, 10, 1024 * 1024);
    defer page.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), page.entries.len);
    try std.testing.expectEqualStrings("a", page.entries[0].key);
    try std.testing.expect(std.mem.indexOf(u8, page.entries[0].value, "9007199254740993") != null);
    try std.testing.expectEqual(@as(u64, 7), (try target.latestBatch(8181)).?.commit_index);

    // Legacy (or batched-watermark) recovery can find native data ahead of
    // its completed cursor. Reinstalling the retained snapshot must replay
    // the durable suffix before satisfying an already-observed current read.
    const suffix = "{\"inserts\":{\"later\":{\"n\":2}},\"_timestamp_ns\":\"1235\",\"sync_level\":\"write\"}";
    {
        var ahead = try client.Owner.open(target_options);
        defer ahead.deinit();
        var result = try applyCommittedOwnerEntry(&ahead, "rows", suffix, 2, 8);
        result.deinit();
    }
    const legacy_root = try std.fmt.allocPrint(alloc, "{s}/legacy-provider", .{root});
    defer alloc.free(legacy_root);
    var legacy_layout = try replica_storage.ReplicaPathLayout.initForReplica(alloc, legacy_root, 8181, 1);
    defer legacy_layout.deinit(alloc);
    {
        var persisted = try replica_storage.PersistentReplicaState.init(alloc, legacy_layout);
        defer persisted.deinit();
        try persisted.groupStorage().persistReady(8181, .{
            .hard_state = .{ .current_term = 2, .voted_for = 1, .commit_index = 8 },
            .snapshot = .{ .metadata = .{ .index = 7, .term = 2, .conf_state = .{ .voters = @constCast(&[_]u64{1}) } }, .data = @constCast(bytes) },
            .entries = &.{.{ .term = 2, .index = 8, .data = @constCast(suffix) }},
        });
        try std.testing.expectEqual(@as(u64, 0), persisted.completedAppliedIndex());
    }
    var legacy = try replica_storage.PersistentReplicaState.init(alloc, legacy_layout);
    defer legacy.deinit();
    var legacy_request = request;
    legacy_request.lsm_root_generation = 3;
    var legacy_options = target_options;
    legacy_options.lsm_root_generation = 3;
    var legacy_recovery = Recovery{ .request = legacy_request, .options = legacy_options, .state = &legacy };
    var legacy_apply = state_machine.DataStateMachine{
        .alloc = alloc,
        .snapshot_builder = .{ .ptr = &legacy_recovery, .vtable = &.{ .build_snapshot = Recovery.build, .install_snapshot = Recovery.install, .apply_batch = Recovery.batch } },
        .delegate = .{ .ptr = &legacy_recovery, .vtable = &.{ .apply_ready = Recovery.verify } },
        .applied_sink = .{ .ptr = &legacy_recovery, .vtable = &.{ .set_applied_index = Recovery.complete } },
    };
    var legacy_runtime = raft_engine.runtime.MultiRaft.init(alloc, .{}, .{ .state_machine = legacy_apply.stateMachine(), .group_storage = legacy.groupStorage() });
    defer legacy_runtime.deinit();
    const latest_read = try reads.register(8181, &read_buffer);
    reads.observeReadStates(8181, &.{.{ .index = 8, .request_ctx = @constCast(latest_read.request_ctx) }});
    _ = try legacy_runtime.ensureReplica(.{
        .group = .{ .group_id = 8181, .local_node_id = 1, .raft_config = .{ .id = 1, .group_id = 8181, .peers = &.{1}, .election_tick = 5, .heartbeat_tick = 1, .applied = legacy.completedAppliedIndex() }, .storage = legacy.storage() },
        .recover_persisted_snapshot = true,
    });
    _ = try legacy_runtime.processReady(8181);
    try std.testing.expectEqual(@as(u64, 0), legacy.completedAppliedIndex());
    try std.testing.expect(!reads.takeCompleted(latest_read.token));
    legacy_recovery.blocked = false;
    for (0..8) |_| {
        _ = try legacy_runtime.processReady(8181);
        try reads.noteApplied(8181, legacy.completedAppliedIndex());
        if (legacy.completedAppliedIndex() == 8) break;
        try std.testing.expect(!reads.takeCompleted(latest_read.token));
    } else return error.LegacySnapshotRecoveryDidNotComplete;
    try std.testing.expectEqual(@as(usize, 1), legacy_recovery.installs);
    try std.testing.expectEqual(@as(usize, 1), legacy_recovery.batches);
    try std.testing.expect(reads.takeCompleted(latest_read.token));
}

test "opaque data raft committed entry point reads retain exact term bytes and bounds" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    const payload = "retained\x00\xffentry";
    {
        var seed = try data_apply_client.RaftApplyStore.init(a, .{ .root_dir = path });
        defer seed.deinit();
        const entries = try @import("../raft/state_machine/mod.zig").encodeCommittedEntries(a, &.{
            .{ .term = 3, .index = 8, .entry_type = .normal, .data = @constCast(payload) },
            .{ .term = 4, .index = 9, .entry_type = .normal, .data = @constCast("") },
            .{ .term = 4, .index = 10, .entry_type = .conf_change, .data = @constCast("member") },
        });
        defer a.free(entries);
        try seed.applyBatch(81, 10, entries);
    }
    var store = try data_apply_client.RaftApplyStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    const before = (try store.latestBatch(81)).?;
    var entry = try store.committedNormalEntry(81, 3, 8, payload.len);
    defer entry.deinit();
    try std.testing.expectEqualSlices(u8, payload, entry.bytes());
    var empty = try store.committedNormalEntry(81, 4, 9, 1);
    defer empty.deinit();
    try std.testing.expectEqual(@as(usize, 0), empty.bytes().len);
    try std.testing.expectError(error.ConflictingDataApplyBatch, store.committedNormalEntry(81, 4, 8, payload.len));
    try std.testing.expectError(error.ConflictingDataApplyBatch, store.committedNormalEntry(81, 4, 10, 1024));
    try std.testing.expectError(error.NotFound, store.committedNormalEntry(81, 4, 11, 1024));
    try std.testing.expectError(error.NotFound, store.committedNormalEntry(82, 3, 8, 1024));
    try std.testing.expectError(error.InvalidDataApplyBatch, store.committedNormalEntry(81, 3, 8, payload.len - 1));
    try std.testing.expectError(error.InvalidDataApplyBatch, store.committedNormalEntry(81, 3, 8, 0));
    try std.testing.expectError(error.InvalidDataApplyBatch, store.committedNormalEntry(81, 0, 8, 1024));
    try std.testing.expectError(error.InvalidDataApplyBatch, store.committedNormalEntry(81, 3, 0, 1024));
    var response: abi.OwnedBytes = .{};
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_data_apply_store_projection(store.handle, &.{ .version = abi.abi_version - 1, .kind = .committed_normal_entry }, &response));
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_data_apply_store_projection(store.handle, &.{ .kind = .committed_normal_entry, .group_id = 81, .after_sequence = 8, .through_sequence = 3, .max_bytes = 1024, .max_entries = 1 }, &response));
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_data_apply_store_projection(store.handle, &.{ .kind = .committed_normal_entry, .group_id = 81, .after_sequence = 8, .through_sequence = 3, .max_bytes = 1024, .expected = .{ .last_entry_index = 8 } }, &response));
    try std.testing.expect(response.ptr == null and response.len == 0);

    // A prepared pin and unrelated checkpoint modes cannot authorize cleanup.
    const builder = store.snapshotBuilderWithHistory(.prune);
    const pin = (try builder.prepareSnapshot(81, 10)).?;
    pin.cancel();
    pin.deinit();
    try store.snapshotBuilderWithHistory(.retain).snapshotCompacted(81, 10, 10);
    try store.snapshotBuilderWithHistory(.quepaxa).snapshotCompacted(81, 10, 10);
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_data_apply_store_projection(store.handle, &.{ .version = abi.abi_version - 1, .kind = .compact_snapshot_history, .group_id = 81, .after_sequence = 8, .through_sequence = 10 }, &response));
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_data_apply_store_projection(store.handle, &.{ .kind = .compact_snapshot_history, .group_id = 81, .after_sequence = 10, .through_sequence = 8 }, &response));
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_data_apply_store_projection(store.handle, &.{ .kind = .compact_snapshot_history, .group_id = 81, .after_sequence = 8, .through_sequence = 10, .max_entries = 1 }, &response));
    try std.testing.expect(response.ptr == null and response.len == 0);
    var retained = try store.committedNormalEntry(81, 3, 8, payload.len);
    defer retained.deinit();
    try std.testing.expectEqualSlices(u8, payload, retained.bytes());

    try builder.snapshotCompacted(81, 8, 10);
    try std.testing.expectError(error.NotFound, store.committedNormalEntry(81, 3, 8, payload.len));
    var suffix = try store.committedNormalEntry(81, 4, 9, 1);
    defer suffix.deinit();
    try std.testing.expectEqual(0, suffix.bytes().len);
    try std.testing.expectEqual(before, (try store.latestBatch(81)).?);
}

const retained_fixture = @import("retained_grant_fixture.zig");
const ReaderMode = retained_fixture.Mode;

// Exercise the same archive-backed reader and RPC lifetime authority on
// both sides of a same-backend replacement. The generation pointer is
// borrowed from the donor and must never be inspected after owner close.
const RetainedDonorReads = struct {
    const initial_pins = 4; // active, revoked, disconnected and expiring
    const t = std.testing;
    const local = @import("antfly_local_sources");
    const native = @import("relational_read_provider.zig");
    const authority = @import("retained_read_registry.zig");
    const lifecycle = local.storage_db_generation_lifecycle;
    const protection = @import("replica_protection.zig");
    const envelope = local.common_directory_key;
    const StoreIds = struct { primary: [16]u8, journal: [16]u8 };
    const DonorCut = struct {
        root: []const u8,
        path: []const u8,
        keyring: []const u8,
        ids: StoreIds,
    };
    const Recipient = struct {
        backend: protection.Backend,
        root: []const u8,
        path: []const u8,
        keyring: []const u8,
        key_id: []const u8,
        table: abi.OpenRequest,
        body: []const u8,
    };

    fn controlScope(mode: ReaderMode) authority.Scope {
        // A separate principal whose grant remains unchanged.
        return .{ .principal = @splat(1), .authorization_revision = 1, .table_id = 81, .group_id = 8181, .topology_revision = 3, .schema_version = @intFromBool(mode == .relational) };
    }

    const Cursor = struct {
        view: native.View = undefined,
        token: authority.Token = undefined,
        binding: authority.Scope = undefined,
        mode: ReaderMode = undefined,
        expires_ns: u64 = 100,
        cancelled: std.atomic.Value(bool) = .init(false),

        fn open(self: *Cursor, registry: *authority.Registry, provider: native.Provider, connection: u128, mode: ReaderMode, scope: authority.Scope) !void {
            self.mode = mode;
            self.binding = scope;
            self.view = try provider.open(t.allocator, "docs", "", "", .{
                .relational_query = .{ .fields = if (mode == .relational) &.{"body"} else &.{"_id"}, .schema_version = scope.schema_version },
                .sql_document_preimage = mode == .document,
                .cancellation = .fromAtomic(&self.cancelled),
                .limit = 1,
            });
            errdefer self.view.deinit();
            self.token = try registry.insert(scope, connection, 1, self.expires_ns, .{ .ptr = self, .kind = .cursor, .close = close, .cancellation = &self.cancelled });
        }

        fn close(raw: *anyopaque) void {
            const self: *Cursor = @ptrCast(@alignCast(raw));
            self.view.deinit();
        }

        fn expectBody(self: *Cursor, registry: *authority.Registry, body: []const u8) !void {
            var borrow = try registry.borrow(self.token, self.binding, .cursor, 2);
            defer borrow.deinit();
            var page = try self.view.next(t.allocator, 1);
            defer page.deinit();
            try borrow.validate(3);
            try self.checkBody(&page, body);
        }

        fn checkBody(self: *const Cursor, page: *const native.View.Page, body: []const u8) !void {
            try t.expectEqual(1, page.rows.len);
            try t.expectEqualStrings("a", page.rows[0].id);
            if (self.mode == .relational) {
                try t.expect(page.rows[0].typed_cells != null);
                try t.expectEqualStrings(body, (try page.rows[0].cell("body")).value.string);
            } else {
                const doc = page.rows[0].document orelse return error.TestExpectedDocument;
                try t.expectEqualStrings(body, doc.object.get("body").?.string);
            }
        }
    };

    // Keep a fifth reader in flight across both failed attempts and the
    // successful retry. The four original readers still exercise delivery,
    // revocation, disconnect and expiry independently after publication.
    const InterruptedRead = struct {
        const Interruption = @import("quepaxa_enrollment_fixture.zig").Interruption;
        reads: *RetainedDonorReads,
        path: []const u8,
        grant: retained_fixture.Grant = undefined,
        cursor: Cursor = .{},
        pending: authority.Registry.Borrow = undefined,
        page: native.View.Page = undefined,
        saw_short_read: bool = false,

        fn open(self: *InterruptedRead, mode: ReaderMode) !void {
            const scope = controlScope(mode);
            try self.grant.init(scope.table_id, scope.group_id, scope.topology_revision, scope.schema_version);
            errdefer self.grant.deinit();
            const registry = &self.reads.registry;
            try self.cursor.open(registry, self.reads.provider, 5, mode, self.grant.admitted);
            errdefer registry.close(self.cursor.token, self.cursor.binding) catch unreachable;
            self.pending = try registry.borrow(self.cursor.token, self.grant.admitted, .cursor, 2);
            errdefer self.pending.deinit();
            self.page = try self.cursor.view.next(t.allocator, 1);
            errdefer self.page.deinit();
            try self.cursor.checkBody(&self.page, "original-voter-view");
            try self.pending.validate(2);
            try self.reads.expectHeld(self.path, initial_pins + 1);
        }

        fn deinit(self: *InterruptedRead) void {
            self.page.deinit();
            self.pending.deinit();
            self.reads.registry.close(self.cursor.token, self.cursor.binding) catch unreachable;
            self.grant.deinit();
        }

        fn observe(raw: *anyopaque, stage: Interruption.Stage) !void {
            const self: *InterruptedRead = @ptrCast(@alignCast(raw));
            try self.reads.expectHeld(self.path, initial_pins + 1);
            switch (stage) {
                .short_read => {
                    try self.pending.validate(2);
                    self.saw_short_read = true;
                },
                .abandoned_prepare => {
                    // Only the projection is installed. Withhold the page
                    // before the learner can retry promotion of the primary.
                    try t.expect(self.saw_short_read);
                    try self.grant.revokePending(&self.reads.registry, self.cursor.token, &self.pending);
                    try self.expectWithheld();
                },
            }
        }

        fn expectWithheld(self: *InterruptedRead) !void {
            try t.expect(self.cursor.cancelled.load(.acquire));
            try t.expectError(error.RetainedReadExpired, self.pending.validate(3));
            const request: native.View.RequestContext = .{ .cancellation = .fromAtomic(&self.cursor.cancelled) };
            try t.expectError(error.Canceled, self.cursor.view.nextControlled(t.allocator, 1, &request));
            try self.reads.expectHeld(self.path, initial_pins + 1);
        }
    };

    provider: native.Provider,
    store_id: [16]u8,
    registry: authority.Registry,
    grant: retained_fixture.Grant = undefined,
    active: Cursor = .{},
    revoked: Cursor = .{},
    disconnected: Cursor = .{},
    expiring: Cursor = .{ .expires_ns = retained_fixture.expires_ns },

    fn open(self: *RetainedDonorReads, donor: *client.Owner, mode: ReaderMode) !void {
        var write = try applyCommittedOwnerEntry(donor, "docs", "{\"inserts\":{\"a\":{\"body\":\"original-voter-view\"}},\"_timestamp_ns\":\"1233\",\"sync_level\":\"write\"}", 2, 4);
        write.deinit();
        const provider = try native.acquire(donor.handle);
        const initial = (try provider.readStats()) orelse return error.TestExpectedProtectedGeneration;
        try t.expectEqual(0, initial.retained_snapshots);
        self.* = .{ .provider = provider, .store_id = initial.store_id, .registry = try authority.Registry.init(t.allocator, t.io, 17, initial_pins + 1, 3, 100) };
        errdefer self.registry.deinit();
        const scope = controlScope(mode);
        try self.grant.init(scope.table_id, scope.group_id, scope.topology_revision, scope.schema_version);
        errdefer self.grant.deinit();
        try self.active.open(&self.registry, provider, 1, mode, scope);
        try self.revoked.open(&self.registry, provider, 2, mode, self.grant.admitted);
        try self.disconnected.open(&self.registry, provider, 3, mode, scope);
        try self.expiring.open(&self.registry, provider, 4, mode, scope);
        try self.expectSnapshots(initial_pins);
    }

    fn expectSnapshots(self: *RetainedDonorReads, count: usize) !void {
        const stats = (try self.provider.readStats()) orelse return error.TestExpectedProtectedGeneration;
        try t.expectEqual(self.store_id, stats.store_id);
        try t.expectEqual(count, stats.retained_snapshots);
    }

    fn deinit(self: *RetainedDonorReads) void {
        self.registry.deinit();
        self.grant.deinit();
    }

    fn expectHeld(self: *RetainedDonorReads, path: []const u8, count: usize) !void {
        try self.expectSnapshots(count);
        try t.expectError(error.GenerationTransitionActive, lifecycle.beginProcessExclusiveWithIo(path, t.io));
    }

    fn readStoreId(path: []const u8, name: []const u8, managed: envelope.Managed, key_id: []const u8, other_keyring: ?[]const u8) ![16]u8 {
        const file = try std.fs.path.join(t.allocator, &.{ path, name });
        defer t.allocator.free(file);
        const encoded = try std.Io.Dir.cwd().readFileAlloc(t.io, file, t.allocator, .limited(envelope.max_envelope_bytes));
        defer t.allocator.free(encoded);
        var dependency: @FieldType(envelope.Inventory, "dependency") = undefined;
        var material = try envelope.unlock(managed, encoded, &dependency);
        defer material.deinit();
        try t.expectEqualStrings(key_id, dependency.key_id);
        if (other_keyring) |other| {
            // Keep the exact owner and ciphertext, changing only the provider.
            var ring = local.common_secret_keyring.Keyring{ .alloc = t.allocator, .io = t.io, .path = other };
            var denied = managed;
            denied.provider = ring.provider();
            try t.expectError(error.Unavailable, envelope.open(t.allocator, denied, encoded));
        }
        return material.store_id;
    }

    fn inspect(backend: protection.Backend, root: []const u8, path: []const u8, keyring: []const u8, key_id: []const u8, other_keyring: ?[]const u8) !StoreIds {
        const identity = try local.storage_db_root_identity.load(t.allocator, t.io, root);
        var owner: [80]u8 = undefined;
        const mount = try local.common_directory_key_mount.Mount.init(t.allocator, .{
            .owner = try backend.tableRoot(&owner, identity.incarnation),
            .keyring_path = keyring,
            .index_format = local.common_directory_key.IndexFormat.current,
        });
        defer mount.deinit();
        var options: struct {
            primary_backend: struct { lsm: struct { directory_key: ?envelope.Managed = null } = .{} } = .{},
            frozen_directory_key: ?envelope.Managed = null,
            change_journal_directory_key: ?envelope.Managed = null,
        } = .{};
        var scope: protection.TableScope = undefined;
        try scope.bind(backend, mount, 8181, false, &options);
        const primary = try readStoreId(path, "directory.key", options.primary_backend.lsm.directory_key.?, key_id, other_keyring);
        const journal = try readStoreId(path, "change_journal/directory.key", options.change_journal_directory_key.?, key_id, other_keyring);
        try t.expect(!std.mem.eql(u8, &primary, &journal));
        return .{ .primary = primary, .journal = journal };
    }

    fn drain(self: *RetainedDonorReads, backend: protection.Backend, root: []const u8, path: []const u8, retained_key: []const u8, replacement: StoreIds) !DonorCut {
        // A rewrap preserves the underlying generation. This enrollment must
        // instead publish independent primary and journal stores.
        const original = try inspect(backend, root, path, retained_key, "donor", null);
        try t.expectEqual(self.store_id, original.primary);
        for ([_][16]u8{ original.primary, original.journal }) |id| {
            try t.expect(!std.mem.eql(u8, &id, &replacement.primary));
            try t.expect(!std.mem.eql(u8, &id, &replacement.journal));
        }

        const scope = self.active.binding;
        var expired = try retained_fixture.expireCursor(&self.registry, self.expiring.token, scope, self.expiring.view);
        defer expired.deinit();
        try self.expectHeld(path, initial_pins);
        {
            // Revocation between materialization and delivery must fence
            // this page even before the outstanding borrow is released.
            var pending = try self.registry.borrow(self.revoked.token, self.grant.admitted, .cursor, 2);
            defer pending.deinit();
            var page = try self.revoked.view.next(t.allocator, 1);
            defer page.deinit();
            try t.expectEqual(1, page.rows.len);
            try self.grant.revokePending(&self.registry, self.revoked.token, &pending);
            try t.expect(self.revoked.cancelled.load(.acquire));
            try self.expectHeld(path, initial_pins);
        }
        {
            var running = try self.registry.borrow(self.disconnected.token, scope, .cursor, 2);
            defer running.deinit();
            self.registry.disconnectScoped(scope, 3);
            try t.expectError(error.Canceled, self.disconnected.view.next(t.allocator, 1));
            try t.expectError(error.RetainedReadExpired, running.validate(3));
            try self.expectHeld(path, 3);
        }
        try self.active.expectBody(&self.registry, "original-voter-view");
        try self.expectHeld(path, 2);
        try self.registry.close(self.active.token, scope);
        try self.registry.close(self.active.token, scope);
        // The swept cursor is now the sole reader on the donor generation.
        try self.expectHeld(path, 1);
        expired.deinit();
        try t.expectError(error.RetainedReadNotFound, self.registry.borrow(self.expiring.token, scope, .cursor, retained_fixture.expires_ns));
        try self.expectSnapshots(0);
        return .{ .root = root, .path = path, .keyring = retained_key, .ids = original };
    }

    fn reclaim(donor: DonorCut, recipient: Recipient, published: StoreIds) !void {
        const root = donor.root;
        const path = donor.path;
        {
            var exclusive = try lifecycle.beginProcessExclusiveWithIo(path, t.io);
            defer exclusive.deinit();
            try exclusive.validate(path);
            // Even with zero readers and both owners stopped, the old
            // primary and journal still require their original wrapping key.
            try t.expectEqualDeep(donor.ids, try inspect(recipient.backend, root, path, donor.keyring, "donor", recipient.keyring));
            try t.expectEqualDeep(published, try inspect(recipient.backend, recipient.root, recipient.path, recipient.keyring, recipient.key_id, donor.keyring));
            try std.Io.Dir.cwd().deleteTree(t.io, path);
        }
        // The disposable donor also owns the projection and retained
        // transfer workspaces. Remove those before dropping its test key.
        try std.Io.Dir.cwd().deleteTree(t.io, root);
        try t.expectError(error.FileNotFound, std.Io.Dir.cwd().access(t.io, root, .{}));
    }

    fn observePublished(self: *RetainedDonorReads, source_path: []const u8, recipient: Recipient, mode: ReaderMode) !StoreIds {
        try self.expectHeld(source_path, initial_pins);
        const ids = try verifyReplacement(recipient, self.active.token, mode);
        try self.expectHeld(source_path, initial_pins);
        return ids;
    }

    fn verifyReplacement(recipient: Recipient, old: ?authority.Token, mode: ReaderMode) !StoreIds {
        // Inspect before open: a missing journal must not be recreated by
        // the fresh owner and then counted as a successful installation.
        const ids = try inspect(recipient.backend, recipient.root, recipient.path, recipient.keyring, recipient.key_id, null);
        var context: client.Context = .{};
        try context.ensure();
        defer context.deinit();
        switch (recipient.backend) {
            .raft => try client.Context.configureRaftTableDirectoryKeys(context.handle, recipient.root, recipient.keyring),
            .quepaxa => try client.Context.configureTableDirectoryKeys(context.handle, recipient.root, recipient.keyring),
        }
        var request = recipient.table;
        request.context = context.handle;
        request.path = .fromSlice(recipient.path);
        request.replicated_leann = @intFromBool(recipient.backend == .quepaxa);
        var owner = try client.Owner.open(request);
        defer owner.deinit();
        var found = try owner.lookupJson("docs", "{\"key\":\"a\"}");
        defer found.deinit();
        try t.expect(std.mem.indexOf(u8, found.bytes(), recipient.body) != null);
        const provider = try native.acquire(owner.handle);
        const generation = (try provider.readStats()) orelse return error.TestExpectedProtectedGeneration;
        try t.expectEqual(ids.primary, generation.store_id);
        try t.expectEqual(0, generation.retained_snapshots);
        const scope = controlScope(mode);
        var cursor: Cursor = .{};
        var registry = try authority.Registry.init(t.allocator, t.io, 18, 1, 1, 100);
        defer registry.deinit();
        try cursor.open(&registry, provider, 1, mode, scope);
        try t.expectEqual(1, (try provider.readStats()).?.retained_snapshots);
        if (old) |token| {
            try t.expectEqual(token.slot, cursor.token.slot);
            try t.expectEqual(token.sequence, cursor.token.sequence);
            try t.expectError(error.RetainedReadNotFound, registry.borrow(token, scope, .cursor, 2));
        }
        try cursor.expectBody(&registry, recipient.body);
        try registry.close(cursor.token, scope);
        try t.expectEqual(0, (try provider.readStats()).?.retained_snapshots);
        return ids;
    }
};

test "opaque protected Raft snapshot authenticates the cut and rekeys the cold recipient" {
    try checkRaftEnrollment(.document);
    try checkRaftEnrollment(.relational);
}

fn checkRaftEnrollment(mode: ReaderMode) !void {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    try tmp.dir.createDirPath(io, "donor/group-8181");
    try tmp.dir.createDirPath(io, "recipient/group-8181");
    const source_root = try tmp.dir.realPathFileAlloc(io, "donor", scratch);
    const destination = try tmp.dir.realPathFileAlloc(io, "recipient", scratch);
    const source_path = try std.fs.path.join(scratch, &.{ source_root, "group-8181", "table-db" });
    const target_path = try std.fs.path.join(scratch, &.{ destination, "group-8181", "table-db" });
    try tmp.dir.writeFile(io, .{ .sub_path = "wire.json", .data =
        \\{"active":"wire","keys":[{"id":"wire","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "donor.json", .data =
        \\{"active":"donor","keys":[{"id":"donor","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "recipient.json", .data =
        \\{"active":"recipient","keys":[{"id":"recipient","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
    });
    const transfer: @import("antfly_local_sources").common_config.primary_key_policy.SnapshotKeyring = .{ .scope = @splat(23), .keyring_path = try tmp.dir.realPathFileAlloc(io, "wire.json", scratch) };
    const donor_key = try tmp.dir.realPathFileAlloc(io, "donor.json", scratch);
    const recipient_key = try tmp.dir.realPathFileAlloc(io, "recipient.json", scratch);
    const table: abi.OpenRequest = .{
        .table_name = .fromSlice("docs"),
        .group_id = 8181,
        .has_identity_namespace = 1,
        .identity_table_id = 81,
        .identity_shard_id = 8181,
        .identity_range_id = 8181,
        .schema_json = if (mode == .relational) .fromSlice(mode.schema()) else .{},
    };
    const marker = "protected-raft-snapshot-row";
    const wire = @import("../replication/return_image.zig").Transfer;
    var released = false;
    var donor_context: client.Context = .{};
    try donor_context.ensure();
    defer donor_context.deinit();
    try client.Context.configureRaftTableDirectoryKeys(donor_context.handle, source_root, donor_key);
    var options = table;
    options.context = donor_context.handle;
    options.path = .fromSlice(source_path);
    var donor = try client.Owner.open(options);
    var donor_open = true;
    defer if (donor_open) donor.deinit();
    var reads: RetainedDonorReads = undefined;
    try reads.open(&donor, mode);
    defer reads.deinit();
    const bytes = cut: {
        var write = try applyCommittedOwnerEntry(&donor, "docs", "{\"inserts\":{\"a\":{\"body\":\"" ++ marker ++ "\"}},\"_timestamp_ns\":\"1234\",\"sync_level\":\"write\"}", 2, 5);
        write.deinit();
        var source = try data_apply_client.RaftApplyStore.initNodeWithSnapshot(a, .{ .root_dir = source_root, .context = donor_context.handle }, donor_key, transfer);
        defer source.deinit();
        const protocol = @import("../common/data_raft_protocol.zig");
        const barrier = try @import("../data/raft_batch.zig").encodeProtocolBarrier(a, "docs", protocol.raft_portable_native_snapshot_protocol_version);
        defer a.free(barrier);
        const log = try @import("../replication/application.zig").encodeCommittedEntries(a, &.{.{ .term = 2, .index = 7, .entry_type = .normal, .data = barrier }});
        defer a.free(log);
        try source.applyBatch(8181, 7, log);
        var pinned = (try source.prepareSnapshot(8181, 7)) orelse return error.TestExpectedEqual;
        defer pinned.deinit();
        try std.testing.expect(pinned.requiresNative());
        var capture = try donor.captureNativeRaftSnapshot(8181, 7);
        defer capture.deinit();
        const Release = struct {
            fn call(raw: ?*anyopaque) callconv(.c) void {
                const flag: *bool = @ptrCast(@alignCast(raw.?));
                flag.* = true;
            }
        };
        try capture.bindLease(&released, Release.call);
        try pinned.attachNative(capture.handle.?);
        capture.handle = null;
        try std.testing.expect(!released);
        var artifact = try pinned.materializeFile(a);
        defer artifact.deinit(a);
        const frame = try a.alloc(u8, try wire.size(artifact.size, artifact.application_manifest.len));
        errdefer a.free(frame);
        const body = try wire.payload(frame, artifact.application_manifest.len);
        const file = try std.Io.Dir.cwd().openFile(io, artifact.path, .{});
        defer file.close(io);
        try std.testing.expectEqual(body.len, try file.readPositionalAll(io, body, 0));
        try wire.finish(frame, artifact.application_manifest);
        break :cut frame;
    };
    defer a.free(bytes);
    const image = try wire.decode(bytes);
    try std.testing.expect(released);
    try std.testing.expect(std.mem.indexOf(u8, bytes, marker) == null);
    // Keep a recovery copy for the old generation, but make the
    // original provider unavailable throughout verification and install.
    try std.Io.Dir.rename(tmp.dir, "donor.json", tmp.dir, "retained-donor.json", io);
    try reads.expectHeld(source_path, RetainedDonorReads.initial_pins);

    {
        var target_context: client.Context = .{};
        try target_context.ensure();
        defer target_context.deinit();
        try client.Context.configureRaftTableDirectoryKeys(target_context.handle, destination, recipient_key);
        var target = try data_apply_client.RaftApplyStore.initNodeWithSnapshot(a, .{ .root_dir = destination, .context = target_context.handle, .native_source_delegate = true }, recipient_key, transfer);
        defer target.deinit();
        // The pre-publication application gate has the independent Raft
        // term. The install below consumes the same immutable pair again.
        var input = std.Io.Reader.fixed(image.bytes);
        try std.testing.expectError(error.InvalidSnapshot, target.verifyDirectoryCheckpoint(8181, 7, 1, image.len(), image.manifest, &input));
        input = .fixed(image.bytes);
        try target.verifyDirectoryCheckpoint(8181, 7, 2, image.len(), image.manifest, &input);
        try std.testing.expectEqual(0, input.bufferedLen());
        var request: abi.SnapshotPrepareRequest = .{
            .path = .fromSlice(target_path),
            .table_name = table.table_name,
            .group_id = table.group_id,
            .identity_table_id = table.identity_table_id,
            .identity_shard_id = table.identity_shard_id,
            .identity_range_id = table.identity_range_id,
            .schema_json = table.schema_json,
            .encoded_snapshot = .fromSlice(bytes),
            .projection_store = target.handle,
            .expected_applied_index = 7,
            .raft_context = target_context.handle,
            .range_start = .{},
            .range_end = .fromSlice("stale-bound"),
        };
        var rejected: ?*anyopaque = null;
        try std.testing.expect(abi.antfly_storage_snapshot_prepare(&request, &rejected) != .ok);
        try std.testing.expect(rejected == null);
        try std.testing.expect((try target.latestBatch(8181)) == null);
        request.range_end = .{};
        request.replicated_leann = 1;
        try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_snapshot_prepare(&request, &rejected));
        try std.testing.expect(rejected == null);
        try std.testing.expect((try target.latestBatch(8181)) == null);
        request.replicated_leann = 0;
        request.encoded_snapshot = .fromSlice(image.bytes);
        try std.testing.expectEqual(abi.Status.invalid_snapshot, abi.antfly_storage_snapshot_prepare(&request, &rejected));
        try std.testing.expect(rejected == null);
        request.encoded_snapshot = .fromSlice(bytes);
        const payload_start = bytes.len - image.bytes.len;
        bytes[payload_start - 1] ^= 1;
        input = .fixed(image.bytes);
        try std.testing.expectError(error.CorruptInput, target.verifyDirectoryCheckpoint(8181, 7, 2, image.len(), image.manifest, &input));
        try std.testing.expect(abi.antfly_storage_snapshot_prepare(&request, &rejected) != .ok);
        try std.testing.expect(rejected == null);
        try std.testing.expect((try target.latestBatch(8181)) == null);
        bytes[payload_start - 1] ^= 1;
        const body_offset = payload_start + image.bytes.len / 2;
        bytes[body_offset] ^= 1;
        try std.testing.expectEqual(abi.Status.invalid_encrypted_backup, abi.antfly_storage_snapshot_prepare(&request, &rejected));
        try std.testing.expect(rejected == null);
        try std.testing.expect((try target.latestBatch(8181)) == null);
        try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, target_path, .{}));
        bytes[body_offset] ^= 1;
        {
            var abandoned = try client.Snapshot.prepare(request);
            defer abandoned.deinit();
        }
        // A verified prepare has sealed its projection. Its primary remains
        // private until promotion, so re-preparing the same cut must work.
        try std.testing.expectEqual(@as(u64, 7), (try target.latestBatch(8181)).?.commit_index);
        try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, target_path, .{}));
        try reads.expectHeld(source_path, RetainedDonorReads.initial_pins);
        var snapshot = try client.Snapshot.prepare(request);
        defer snapshot.deinit();
        try snapshot.promote();
        try std.testing.expect(!(try snapshot.publishPrepared()));
        try snapshot.commit();
        try std.testing.expectEqual(@as(u64, 7), (try target.latestBatch(8181)).?.commit_index);
    }

    try tmp.dir.deleteFile(io, "wire.json");
    try tmp.dir.access(io, "recipient/group-8181/table-directory-key.enrolled", .{});
    const recipient: RetainedDonorReads.Recipient = .{
        .backend = .raft,
        .root = destination,
        .path = target_path,
        .keyring = recipient_key,
        .key_id = "recipient",
        .table = table,
        .body = marker,
    };
    const published = try reads.observePublished(source_path, recipient, mode);
    const retained = try reads.drain(.raft, source_root, source_path, try tmp.dir.realPathFileAlloc(io, "retained-donor.json", scratch), published);
    donor.deinit();
    donor_open = false;
    try RetainedDonorReads.reclaim(retained, recipient, published);
    try tmp.dir.deleteFile(io, "retained-donor.json");

    const cold = try RetainedDonorReads.verifyReplacement(recipient, reads.active.token, mode);
    try std.testing.expectEqualDeep(published, cold);
}

test "opaque protected QuePaxa enrollment verifies the cut and publishes independent directory keys" {
    try checkQuePaxaEnrollment(false, .document);
}

test "opaque protected QuePaxa encrypted readers survive interrupted learner enrollment" {
    try checkQuePaxaEnrollment(true, .document);
    try checkQuePaxaEnrollment(true, .relational);
}

fn checkQuePaxaEnrollment(encrypted: bool, mode: ReaderMode) !void {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const root = try tmp.dir.realPathFileAlloc(io, ".", scratch);
    const source_root = try std.fs.path.join(scratch, &.{ root, "source" });
    const source_path = if (encrypted) try std.fs.path.join(scratch, &.{ source_root, "group-8181", "table-db" }) else source_root;
    const source_projection = if (encrypted) source_root else try std.fs.path.join(scratch, &.{ root, "source-projection" });
    const destination = try std.fs.path.join(scratch, &.{ root, "destination" });
    const target_path = try std.fs.path.join(scratch, &.{ destination, "group-8181", "table-db" });
    try tmp.dir.createDirPath(io, "destination/group-8181");
    try tmp.dir.writeFile(io, .{ .sub_path = "wire.json", .data =
        \\{"active":"wire","keys":[{"id":"wire","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "disk.json", .data =
        \\{"active":"disk","keys":[{"id":"disk","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    const transfer: @import("antfly_local_sources").common_config.primary_key_policy.SnapshotKeyring = .{ .scope = @splat(19), .keyring_path = try tmp.dir.realPathFileAlloc(io, "wire.json", scratch) };
    const disk_keyring = try tmp.dir.realPathFileAlloc(io, "disk.json", scratch);

    var donor_context: client.Context = .{};
    try donor_context.ensure();
    defer donor_context.deinit();
    const donor_key: ?[]const u8 = if (encrypted) key: {
        try tmp.dir.createDirPath(io, "source/group-8181");
        try tmp.dir.writeFile(io, .{ .sub_path = "donor.json", .data =
            \\{"active":"donor","keys":[{"id":"donor","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
        });
        const path = try tmp.dir.realPathFileAlloc(io, "donor.json", scratch);
        try client.Context.configureTableDirectoryKeys(donor_context.handle, source_root, path);
        break :key path;
    } else null;
    const table: abi.OpenRequest = .{
        .replicated_leann = @intFromBool(encrypted),
        .context = donor_context.handle,
        .path = .fromSlice(source_path),
        .table_name = .fromSlice("docs"),
        .group_id = 8181,
        .has_identity_namespace = 1,
        .identity_table_id = 81,
        .identity_shard_id = 8181,
        .identity_range_id = 8181,
        .schema_json = if (mode == .relational) .fromSlice(mode.schema()) else .{},
    };
    var donor = try client.Owner.open(table);
    var donor_open = true;
    defer if (donor_open) donor.deinit();
    var reads: RetainedDonorReads = undefined;
    if (encrypted) try reads.open(&donor, mode);
    defer if (encrypted) reads.deinit();
    {
        var interrupted: RetainedDonorReads.InterruptedRead = .{ .reads = &reads, .path = source_path };
        if (encrypted) try interrupted.open(mode);
        defer if (encrypted) interrupted.deinit();
        var write = try applyCommittedOwnerEntry(&donor, "docs", "{\"inserts\":{\"a\":{\"body\":\"protected fixture\"}},\"_timestamp_ns\":\"1234\",\"sync_level\":\"write\"}", 2, 5);
        write.deinit();
        const enrollment = @import("quepaxa_enrollment_fixture.zig");
        const image = try enrollment.checkpoint(scratch, &donor, donor_context.handle, source_projection, transfer, donor_key);
        if (encrypted) {
            try std.Io.Dir.rename(tmp.dir, "donor.json", tmp.dir, "retained-donor.json", io);
            try reads.expectHeld(source_path, RetainedDonorReads.initial_pins + 1);
        }
        try enrollment.installCheckpoint(scratch, image, transfer, destination, target_path, disk_keyring, table.schema_json, if (encrypted) .{
            .context = &interrupted,
            .observe = RetainedDonorReads.InterruptedRead.observe,
        } else null);
        if (encrypted) try interrupted.expectWithheld();
    }
    if (encrypted) try reads.expectHeld(source_path, RetainedDonorReads.initial_pins);
    try tmp.dir.deleteFile(io, "wire.json");
    const recipient: RetainedDonorReads.Recipient = .{
        .backend = .quepaxa,
        .root = destination,
        .path = target_path,
        .keyring = disk_keyring,
        .key_id = "disk",
        .table = table,
        .body = "protected fixture",
    };
    var published: ?RetainedDonorReads.StoreIds = null;
    if (encrypted) {
        published = try reads.observePublished(source_path, recipient, mode);
        const retained = try reads.drain(.quepaxa, source_root, source_path, try tmp.dir.realPathFileAlloc(io, "retained-donor.json", scratch), published.?);
        donor.deinit();
        donor_open = false;
        try RetainedDonorReads.reclaim(retained, recipient, published.?);
        try tmp.dir.deleteFile(io, "retained-donor.json");
    }
    const cold = try RetainedDonorReads.verifyReplacement(recipient, if (encrypted) reads.active.token else null, mode);
    if (published) |ids| try std.testing.expectEqualDeep(ids, cold);
}

test "opaque data raft apply owner preserves batch snapshot and placement lifecycle" {
    const source_root = "/tmp/antfly-storage-kernel-data-apply-source";
    const restored_root = "/tmp/antfly-storage-kernel-data-apply-restored";
    const authoritative_root = "/tmp/antfly-storage-kernel-data-apply-authoritative";
    cleanup(source_root);
    cleanup(restored_root);
    cleanup(authoritative_root);
    defer cleanup(source_root);
    defer cleanup(restored_root);
    defer cleanup(authoritative_root);

    var context = client.Context{};
    try context.ensure();
    defer context.deinit();

    var invalid_store: ?*anyopaque = @ptrFromInt(1);
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_data_apply_store_open(&.{
        .version = abi.abi_version + 1,
        .root_dir = .fromSlice(source_root),
    }, &invalid_store));
    try std.testing.expect(invalid_store == null);

    var source = try data_apply_client.RaftApplyStore.init(std.testing.allocator, .{
        .root_dir = source_root,
        .context = context.handle,
    });
    defer source.deinit();

    const payload = "opaque-data-apply";
    var encoded: [4 + 8 + 8 + 1 + 4 + payload.len]u8 = undefined;
    var pos: usize = 0;
    std.mem.writeInt(u32, encoded[pos..][0..4], 1, .little);
    pos += 4;
    std.mem.writeInt(u64, encoded[pos..][0..8], 4, .little);
    pos += 8;
    std.mem.writeInt(u64, encoded[pos..][0..8], 9, .little);
    pos += 8;
    encoded[pos] = 0;
    pos += 1;
    std.mem.writeInt(u32, encoded[pos..][0..4], payload.len, .little);
    pos += 4;
    @memcpy(encoded[pos..], payload);
    try source.applyBatch(81, 9, &encoded);
    const latest = (try source.latestBatch(81)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(@as(u64, 9), latest.commit_index);
    try std.testing.expectEqual(@as(u64, 9), latest.last_entry_index);
    try std.testing.expectEqual(@as(usize, 1), latest.normal_entry_count);
    const transition_latest = (try source.latestBatchForTransition(81)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(latest, transition_latest);
    var empty_observation = try source.observeSplitControl(std.testing.allocator, 81);
    defer empty_observation.deinit(std.testing.allocator);
    try std.testing.expect(empty_observation.state == null);
    try std.testing.expectEqual(@as(u64, 0), empty_observation.delta_sequence);

    var authoritative = try client.Owner.open(.{
        .context = context.handle,
        .path = .fromSlice(authoritative_root),
        .table_name = .fromSlice("docs"),
        .group_id = 81,
    });
    defer authoritative.deinit();
    var authoritative_batch = try authoritative.batchJson(
        "docs",
        "{\"inserts\":{\"doc:a\":{\"title\":\"alpha\"},\"doc:b\":{\"title\":\"beta\"}},\"sync_level\":\"write\"}",
    );
    authoritative_batch.deinit();
    var reconcile = try source.reconcileAuthoritativeOwner(
        std.testing.allocator,
        authoritative.handle,
        81,
        latest,
        false,
        1,
        1024 * 1024,
    );
    defer reconcile.deinit(std.testing.allocator);
    try std.testing.expect(reconcile == .reconciled);
    var projection_range = try source.currentRange(std.testing.allocator, 81);
    defer projection_range.deinit(std.testing.allocator);
    var projection_page = try source.groupStatePageInRange(
        std.testing.allocator,
        81,
        .{ .start = projection_range.start, .end = projection_range.end },
        null,
        8,
        1024 * 1024,
    );
    defer projection_page.deinit(std.testing.allocator);
    try std.testing.expect(projection_page.entries.len > 0);
    var key_page = try source.groupStateKeysPageInRange(
        std.testing.allocator,
        81,
        .{ .start = projection_range.start, .end = projection_range.end },
        null,
        1,
        1024,
    );
    defer key_page.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 1), key_page.entries.len);
    try std.testing.expectEqualStrings(projection_page.entries[0].key, key_page.entries[0].key);
    try std.testing.expectEqualStrings("", key_page.entries[0].value);
    try std.testing.expect(projection_page.entries[0].value.len != 0);
    try std.testing.expect(!key_page.exhausted);
    var following_keys = try source.groupStateKeysPageInRange(
        std.testing.allocator,
        81,
        .{ .start = projection_range.start, .end = projection_range.end },
        key_page.entries[0].key,
        8,
        1024,
    );
    defer following_keys.deinit(std.testing.allocator);
    try std.testing.expectEqual(projection_page.entries.len - 1, following_keys.entries.len);
    for (following_keys.entries) |entry| try std.testing.expectEqualStrings("", entry.value);
    var invalid_projection: abi.OwnedBytes = .{};
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_data_apply_store_projection(
        source.handle,
        &.{ .version = abi.abi_version + 1 },
        &invalid_projection,
    ));
    try std.testing.expectEqual(@as(u64, 0), invalid_projection.len);

    var placement = try source.beginActiveGroupTransition(&.{81});
    placement.commit();
    placement.deinit();
    try source.retainActiveGroups(&.{81});
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_data_apply_store_retain_groups(
        source.handle,
        &.{ .group_count = 1 },
    ));
    var aborted = try source.beginActiveGroupTransition(&.{ 81, 82 });
    aborted.abort();
    aborted.deinit();

    var prepared = (try source.prepareSnapshot(81, 9)) orelse return error.TestExpectedEqual;
    defer prepared.deinit();
    var materialized = try prepared.materializeFile(std.testing.allocator);
    defer materialized.deinit(std.testing.allocator);
    const materialized_bytes = try std.Io.Dir.cwd().readFileAlloc(
        std.Options.debug_io,
        materialized.path,
        std.testing.allocator,
        .limited(materialized.size + 1),
    );
    defer std.testing.allocator.free(materialized_bytes);
    try std.testing.expectEqual(materialized.size, @as(u64, @intCast(materialized_bytes.len)));

    var cancelled = (try source.prepareSnapshot(81, 9)) orelse return error.TestExpectedEqual;
    defer cancelled.deinit();
    cancelled.cancel();
    try std.testing.expectError(error.SnapshotBuildCancelled, cancelled.materializeFile(std.testing.allocator));

    const snapshot = try source.buildSnapshot(std.testing.allocator, 81);
    defer std.testing.allocator.free(snapshot);
    try std.testing.expect(snapshot.len > 0);

    var restored = try data_apply_client.RaftApplyStore.init(std.testing.allocator, .{
        .root_dir = restored_root,
        .context = context.handle,
    });
    defer restored.deinit();
    try restored.installSnapshot(81, 9, snapshot);
    const restored_latest = (try restored.latestBatch(81)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(latest.commit_index, restored_latest.commit_index);
    try std.testing.expectEqual(latest.last_entry_index, restored_latest.last_entry_index);

    try std.testing.expectEqual(abi.Status.busy, abi.antfly_storage_context_destroy(context.handle));
}

test "opaque metadata standalone portable export crosses the compiled owner boundary" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(root);
    var store = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = root });
    defer store.deinit();
    const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
    try store.replaceStandaloneCatalog(group, 0, &.{.{ .table_id = 1, .name = "portable", .schema_json = "{}", .indexes_json = "{}" }}, &.{}, "{}");
    const bytes = try store.exportStandalonePortableCatalog(a);
    defer a.free(bytes);
    var decoded = try std.json.parseFromSlice(@import("../system_catalog/projection.zig").Export, a, bytes, .{});
    defer decoded.deinit();
    try std.testing.expectEqual(@as(usize, 1), decoded.value.tables.len);
    try std.testing.expectEqualStrings("portable", decoded.value.tables[0].name);
    // The auxiliary catalog is not itself a portable table export.
    const auxiliary = (try store.loadStandaloneCatalog(a)).?;
    defer a.free(auxiliary);
    try std.testing.expectEqualStrings("{}", auxiliary);
}

test "opaque metadata HA callback preserves lost ack replay and full checkpoint authority" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const root = "/tmp/antfly-storage-kernel-metadata-ha-port";
    cleanup(root);
    defer cleanup(root);
    try std.Io.Dir.cwd().createDirPath(io, root);
    const primary_mod = @import("../replication/hot_standby/primary.zig");
    var primary = try primary_mod.Primary.open(alloc, root ++ "/ha.log", root ++ "/slots", .{ .cluster_id = 7, .shard_id = 0, .table_id = 0, .timeline_id = 1, .epoch = 1 }, .{});
    defer primary.close();
    var target = try metadata_apply_client.RaftApplyStore.init(alloc, .{ .root_dir = root ++ "/target" });
    defer target.deinit();
    const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
    const key = "\x00\x00__api_restore_jobs__:000000000000002a";
    const initial = "{\"job_id\":42,\"phase\":\"queued\"}";
    const updated = "{\"job_id\":42,\"phase\":\"importing\"}";
    const Failure = struct {
        fn wait(_: *anyopaque, _: *anyopaque, _: u64, _: primary_mod.SyncPolicy) !void {
            return error.HASyncCommitWouldBlock;
        }
    };
    var wait_ctx: u8 = 0;
    var transition: std.atomic.Mutex = .unlocked;
    {
        var source = try metadata_apply_client.RaftApplyStore.init(alloc, .{ .root_dir = root ++ "/source" });
        defer source.deinit();
        try source.migrateStandaloneRestoreJobs(&.{});
        // An opaque owner cannot retain a pointer to this stack-local Port;
        // only its heap-owned creator adapter survives each completed bind.
        try std.testing.expect(transition.tryLock());
        try source.bindHotStandby(.{ .borrowed = hot_standby_write_gate_adapter.bindPrimary(&primary) }, hot_standby_publisher_adapter.bindMirror(&primary, .{ .transition_mutex = &transition }));
        transition.unlock();
        try std.testing.expectError(error.MetadataHAMigrationAfterBinding, source.migrateStandaloneRestoreJobs(&.{}));
        try source.applyStandaloneCommand(group, .{ .upsert_restore_job = .{ .key = key, .value = initial } });
        var first = (try primary.log.entryAt(alloc, 1)).?;
        defer first.deinit(alloc);
        try target.applyHotStandbyRecord(first.record);
        try target.applyHotStandbyRecord(first.record);
        const actual = (try target.getRestoreJobValue(alloc, group, key)).?;
        defer alloc.free(actual);
        try std.testing.expectEqualStrings(initial, actual);
        try source.bindHotStandby(.{ .borrowed = hot_standby_write_gate_adapter.bindPrimary(&primary) }, hot_standby_publisher_adapter.bindMirror(&primary, .{ .transition_mutex = &transition, .sync_policy = .{ .mode = .remote_apply, .standby_names = &.{"replica"} }, .sync_wait_ctx = &wait_ctx, .sync_wait_fn = Failure.wait }));
        try std.testing.expectError(error.HASyncCommitWouldBlock, source.applyStandaloneCommand(group, .{ .upsert_restore_job = .{ .key = key, .value = updated } }));
        try std.testing.expectEqual(@as(u64, 2), primary.lastLsn());
        try std.testing.expectError(error.MetadataHAOutboxPending, source.exportHotStandbyCheckpoint(io, root ++ "/checkpoint"));
        try std.testing.expect(transition.tryLock());
        transition.unlock();
    }
    {
        var source = try metadata_apply_client.RaftApplyStore.init(alloc, .{ .root_dir = root ++ "/source" });
        defer source.deinit();
        try source.bindHotStandby(.{ .borrowed = hot_standby_write_gate_adapter.bindPrimary(&primary) }, hot_standby_publisher_adapter.bindMirror(&primary, .{ .transition_mutex = &transition }));
        try std.testing.expectError(error.SyncPolicyUnsatisfied, source.flushHotStandbyOutbox());
        try std.testing.expectError(error.MetadataHAOutboxPending, source.exportHotStandbyCheckpoint(io, root ++ "/checkpoint"));
        try primary.createSlot("replica", 0);
        try primary.standbyStatusUpdate("replica", primary.identity.timeline_id, 2, 2);
        try source.bindHotStandby(.{ .borrowed = hot_standby_write_gate_adapter.bindPrimary(&primary) }, hot_standby_publisher_adapter.bindMirror(&primary, .{
            .transition_mutex = &transition,
            .sync_policy = .{ .mode = .remote_apply, .standby_names = &.{"replica"} },
        }));
        try source.flushHotStandbyOutbox();
        try std.testing.expectEqual(@as(u64, 2), primary.lastLsn());
        const checkpoint = try source.exportHotStandbyCheckpoint(io, root ++ "/checkpoint");
        var restored = try metadata_apply_client.RaftApplyStore.init(alloc, .{ .root_dir = root ++ "/restored" });
        defer restored.deinit();
        try restored.importHotStandbyCheckpoint(io, root ++ "/checkpoint", checkpoint.size_bytes);
        const actual = (try restored.getRestoreJobValue(alloc, group, key)).?;
        defer alloc.free(actual);
        try std.testing.expectEqualStrings(updated, actual);
        var second = (try primary.log.entryAt(alloc, 2)).?;
        defer second.deinit(alloc);
        try restored.applyHotStandbyRecord(second.record);
        try std.testing.expectError(error.MetadataHACheckpointTargetNotEmpty, restored.importHotStandbyCheckpoint(io, root ++ "/checkpoint", checkpoint.size_bytes));
        // Catalog outcomes cross the separately compiled owner boundary too.
        // A stale bootstrap CAS is definitely rejected, while a failed remote
        // acknowledgement after the exact catalog commit is ambiguous.
        const revision = try source.standaloneRevision();
        try std.testing.expect(revision > 0);
        try std.testing.expectError(error.TableLifecycleConflict, source.replaceStandaloneCatalog(group, revision - 1, &.{}, &.{}, "{}"));
        try std.testing.expectEqual(revision, try source.standaloneRevision());
        try source.bindHotStandby(.{ .borrowed = hot_standby_write_gate_adapter.bindPrimary(&primary) }, hot_standby_publisher_adapter.bindMirror(&primary, .{ .transition_mutex = &transition, .sync_policy = .{ .mode = .remote_apply }, .sync_wait_ctx = &wait_ctx, .sync_wait_fn = Failure.wait }));
        try std.testing.expectError(error.MetadataReplicationPending, source.replaceStandaloneCatalog(group, revision, &.{}, &.{}, "{}"));
        try std.testing.expectEqual(revision + 1, try source.standaloneRevision());
        const catalog = (try source.loadStandaloneCatalog(alloc)).?;
        defer alloc.free(catalog);
        try std.testing.expectEqualStrings("{}", catalog);
    }
}

test "opaque metadata standby acknowledgement cannot retire an outbox across promotion" {
    const alloc = std.testing.allocator;
    const root = "/tmp/antfly-storage-kernel-metadata-promotion";
    cleanup(root);
    defer cleanup(root);
    try std.Io.Dir.cwd().createDirPath(std.testing.io, root);
    const primary_mod = @import("../replication/hot_standby/primary.zig");
    const gate_mod = @import("hot_standby/public_gate_state.zig");
    var primary = try primary_mod.Primary.open(alloc, root ++ "/standby.log", root ++ "/slots", .{ .cluster_id = 7, .shard_id = 0, .table_id = 0, .timeline_id = 1, .epoch = 1 }, .{});
    defer primary.close();
    try primary.createSlot("standby-a", 0);
    var gate: gate_mod.State = .{};
    gate.configurePrimary(&primary, false);
    var transition: std.atomic.Mutex = .unlocked;
    const Promote = struct {
        gate: *gate_mod.State,
        transition: *std.atomic.Mutex,

        fn wait(ptr: *anyopaque, owner_ctx: *anyopaque, lsn: u64, _: primary_mod.SyncPolicy) !void {
            const owner: *primary_mod.Primary = @ptrCast(@alignCast(owner_ctx));
            const self: *@This() = @ptrCast(@alignCast(ptr));
            // Remote acknowledgement waits must not retain the promotion
            // lock. Simulate a new authority generation before returning.
            if (!self.transition.tryLock()) return error.TestUnexpectedResult;
            defer self.transition.unlock();
            try owner.standbyStatusUpdate("standby-a", owner.identity.timeline_id, lsn, lsn);
            self.gate.publishPrimary(owner, false);
        }
    };
    var promote: Promote = .{ .gate = &gate, .transition = &transition };
    var source = try metadata_apply_client.RaftApplyStore.init(alloc, .{ .root_dir = root ++ "/source" });
    defer source.deinit();
    try source.bindHotStandby(.{ .shared = .{ .state = gate.storageWriteState() } }, hot_standby_publisher_adapter.bindMirror(&primary, .{
        .transition_mutex = &transition,
        .sync_policy = .{ .mode = .remote_apply, .standby_names = &.{"standby-a"} },
        .sync_wait_ctx = &promote,
        .sync_wait_fn = Promote.wait,
    }));
    const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
    try std.testing.expectError(error.HAPromotedStandbyRequiresPrimaryOpen, source.applyStandaloneCommand(group, .{ .upsert_restore_job = .{
        .key = "\x00\x00__api_restore_jobs__:000000000000002a",
        .value = "{\"job_id\":42,\"phase\":\"queued\"}",
    } }));
    try std.testing.expectError(error.MetadataHAOutboxPending, source.exportHotStandbyCheckpoint(std.testing.io, root ++ "/checkpoint"));
    try std.testing.expect(transition.tryLock());
    transition.unlock();
    const prior_lsn = primary.lastLsn();
    try source.bindHotStandby(.{ .shared = .{ .state = gate.storageWriteState() } }, hot_standby_publisher_adapter.bindMirror(&primary, .{ .transition_mutex = &transition }));
    try std.testing.expectError(error.SyncPolicyUnsatisfied, source.flushHotStandbyOutbox());
    try source.bindHotStandby(.{ .shared = .{ .state = gate.storageWriteState() } }, hot_standby_publisher_adapter.bindMirror(&primary, .{
        .transition_mutex = &transition,
        .sync_policy = .{ .mode = .remote_apply, .standby_names = &.{"standby-a"} },
    }));
    try source.flushHotStandbyOutbox();
    try std.testing.expectEqual(prior_lsn, primary.lastLsn());
    _ = try source.exportHotStandbyCheckpoint(std.testing.io, root ++ "/checkpoint");
}

test "opaque metadata initial FK reservation preserves placement authority across snapshot" {
    const alloc = std.testing.allocator;
    const publication = @import("../metadata/fk_generation_publication.zig");
    const catalog = @import("antfly_local_sources").system_catalog_domain;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const source_path = try std.fmt.allocPrint(alloc, "{s}/source", .{root});
    defer alloc.free(source_path);
    const restored_path = try std.fmt.allocPrint(alloc, "{s}/restored", .{root});
    defer alloc.free(restored_path);
    var store = try metadata_apply_client.RaftApplyStore.init(alloc, .{ .root_dir = source_path, .no_sync = true });
    defer store.deinit();
    const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
    try store.applyStandaloneCommand(group, .{ .initialize_metadata_incarnation = "11111111111111111111111111111111".* });
    const schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"foreign_keys":[{"name":"self_fk","child_columns":["parent_id"],"parent_table":"nodes","parent_columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"parent_id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const prepared_json = try store.fkInitialCreatePrepareJson(alloc, group, .{
        .namespace_id = catalog.default_namespace_id,
        .logical_name = "nodes",
        .candidate = .{ .table_id = 0, .name = "", .schema_json = schema },
    });
    defer alloc.free(prepared_json);
    const shared = try store.prepareRelationCreateJsonWithContext(alloc, group, .{
        .namespace_id = catalog.default_namespace_id,
        .logical_name = "nodes",
        .candidate = .{ .table_id = 0, .name = "", .schema_json = schema },
    }, .foreign_key, .{});
    defer alloc.free(shared);
    try std.testing.expectEqualStrings(prepared_json, shared);
    var prepared = try std.json.parseFromSlice(publication.InitialCreatePrepare, alloc, prepared_json, .{});
    defer prepared.deinit();
    var child = prepared.value.child;
    const replacement = try std.fmt.allocPrint(alloc, "\"parent_table\":\"{s}\"", .{child.name});
    defer alloc.free(replacement);
    const bound_schema = try std.mem.replaceOwned(u8, alloc, schema, "\"parent_table\":\"nodes\"", replacement);
    defer alloc.free(bound_schema);
    child.schema_json = bound_schema;
    const derived = try publication.deriveInitialTransitions(alloc, child.table_id, child.name, child.schema_json);
    defer publication.freeDerivedTransitions(alloc, derived);
    const plan: publication.InitialCreatePlan = .{
        .id = @splat(1),
        .retirement_scope = .hosted_store,
        .catalog_id = prepared.value.catalog_id,
        .expected_catalog_revision = prepared.value.expected_catalog_revision,
        .child = child,
        .child_ranges = prepared.value.child_ranges,
        .parents = &.{},
        .self_transitions = &.{derived[0].transition},
        .logical_name = "nodes",
        .namespace_id = catalog.default_namespace_id,
    };
    const hidden_group = plan.child_ranges[0].group_id;
    try std.testing.expect((try store.initialGroupReservation(group, hidden_group)) == null);
    const begin = try std.json.Stringify.valueAlloc(alloc, publication.InitialCommand{ .plan_id = plan.id, .child_table_id = child.table_id, .expected_revision = 0, .action = .begin, .plan = plan }, .{});
    defer alloc.free(begin);
    try store.applyStandaloneCommand(group, .{ .apply_fk_initial_create = begin });
    const expected: publication.InitialGroupReservation = .{
        .plan_id = plan.id,
        .child_table_id = child.table_id,
        .range_id = plan.child_ranges[0].range_id,
        .plan_digest = try plan.digest(alloc),
        .retirement_scope = .hosted_store,
    };
    const snapshot = try store.snapshotBuilder().buildSnapshot(alloc, group);
    defer alloc.free(snapshot);
    var restored = try metadata_apply_client.RaftApplyStore.init(alloc, .{ .root_dir = restored_path, .no_sync = true });
    defer restored.deinit();
    try std.testing.expect(try restored.snapshotBuilder().installSnapshot(alloc, group, 1, snapshot));
    for ([_]*metadata_apply_client.RaftApplyStore{ &store, &restored }) |owner| {
        const actual = (try owner.initialGroupReservation(group, hidden_group)) orelse return error.MissingInitialPlacementAuthority;
        try std.testing.expectEqualDeep(expected, actual);
        try std.testing.expect(publication.InitialPlacementProof.fromReservation(actual).activeMatches(expected));
        try std.testing.expect((try owner.initialGroupReservation(group + 1, hidden_group)) == null);
        try std.testing.expect((try owner.initialGroupReservation(group, hidden_group + 1)) == null);
    }
}

test "opaque metadata staging authority and binary receipts survive compiled projection and snapshot" {
    const alloc = std.testing.allocator;
    const staging = @import("../metadata/restore_staging.zig");
    const Helper = struct {
        fn apply(store: *metadata_apply_client.RaftApplyStore, group: u64, command: staging.Command) !void {
            const encoded = try std.json.Stringify.valueAlloc(std.testing.allocator, command, .{});
            defer std.testing.allocator.free(encoded);
            try store.applyStandaloneCommand(group, .{ .apply_restore_staging = encoded });
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const source_path = try std.fmt.allocPrint(alloc, "{s}/source", .{root});
    defer alloc.free(source_path);
    const restored_path = try std.fmt.allocPrint(alloc, "{s}/restored", .{root});
    defer alloc.free(restored_path);
    var store = try metadata_apply_client.RaftApplyStore.init(alloc, .{ .root_dir = source_path, .no_sync = true });
    defer store.deinit();
    const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
    const target: staging.Target = .{ .source_table_id = 1, .table = .{ .table_id = 11, .name = "private", .schema_json = "{}" }, .ranges = &.{.{ .table_id = 11, .group_id = 701, .range_id = 701, .doc_identity_shard_id = 701, .doc_identity_range_id = 701, .start_key = "" }} };
    const plan: staging.Plan = .{ .id = @splat(255), .cohort_digest = @splat(9), .targets = &.{target} };
    try Helper.apply(&store, group, .{ .id = plan.id, .action = .reserve, .plan = plan });
    try std.testing.expect(!try store.restoreStagingAuthorityAllowed(alloc, group, plan.id, 7, null));
    try store.applyStandaloneCommand(group, .{ .register_node = .{ .node_id = 7, .role = "data", .lifecycle = @import("../metadata/table_manager.zig").node_lifecycle_active } });
    try store.applyStandaloneCommand(group, .{ .upsert_replica_intent = .{
        .expected_metadata_version = null,
        .expected_version_fence = 0,
        .expected_target_drain_requested = false,
        .replacement = .{ .record = .{ .group_id = 701, .replica_id = 1, .local_node_id = 7 }, .store_id = 0, .peer_node_ids = &.{7} },
    } });
    try std.testing.expect(try store.restoreStagingAuthorityAllowed(alloc, group, plan.id, 7, null));
    try std.testing.expect(try store.restoreStagingAuthorityAllowed(alloc, group, plan.id, 7, 701));
    try std.testing.expect(!try store.restoreStagingAuthorityAllowed(alloc, group, plan.id, 8, 701));
    try std.testing.expect(!try store.restoreStagingAuthorityAllowed(alloc, group, @splat(254), 7, 701));
    try std.testing.expect(!try store.restoreStagingAuthorityAllowed(alloc, group, plan.id, 7, 0));
    try std.testing.expect((try store.loadRestoreStagingReceipt(alloc, group, plan.id, .importing, 701)) == null);

    var binary_digest: staging.Digest = @splat(255);
    binary_digest[0] = 0;
    const utf8_digest: staging.Digest = (z17RepeatArray([_]u8{ 0xc3, 0xa9, 0, 127 }, 8));
    const plan_digest = try plan.digest(alloc);
    try Helper.apply(&store, group, .{ .id = plan.id, .action = .imported, .expected_revision = 1, .receipt = .{ .group_id = 701, .range_id = 701, .plan_digest = plan_digest, .completion_digest = binary_digest } });
    const imported = (try store.loadRestoreStagingProgress(alloc, group, plan.id)).?;
    try std.testing.expectEqual(staging.State.validating, imported.state);
    try Helper.apply(&store, group, .{ .id = plan.id, .action = .begin_cancel, .expected_revision = imported.revision });
    const canceling = (try store.loadRestoreStagingProgress(alloc, group, plan.id)).?;
    try std.testing.expectEqual(staging.State.canceling, canceling.state);
    try Helper.apply(&store, group, .{ .id = plan.id, .action = .canceled, .expected_revision = canceling.revision, .receipt = .{ .group_id = 701, .range_id = 701, .plan_digest = plan_digest, .completion_digest = utf8_digest } });
    const canceled_owner = (try store.loadRestoreStagingProgress(alloc, group, plan.id)).?;
    try std.testing.expectEqual(@as(u32, 1), canceled_owner.completed_owners);
    try Helper.apply(&store, group, .{ .id = plan.id, .action = .finish_cancel, .expected_revision = canceled_owner.revision });
    try store.applyStandaloneCommand(group, .{ .remove_replica_intent = .{ .group_id = 701, .local_node_id = 7, .expected_metadata_version = 1 } });
    const snapshot = try store.snapshotBuilder().buildSnapshot(alloc, group);
    defer alloc.free(snapshot);
    var restored = try metadata_apply_client.RaftApplyStore.init(alloc, .{ .root_dir = restored_path, .no_sync = true });
    defer restored.deinit();
    try std.testing.expect(try restored.snapshotBuilder().installSnapshot(alloc, group, 1, snapshot));
    for ([_]*metadata_apply_client.RaftApplyStore{ &store, &restored }) |owner| {
        try std.testing.expect(try owner.restoreStagingAuthorityAllowed(alloc, group, plan.id, 7, 701));
        try std.testing.expectEqual(staging.State.canceled, (try owner.loadRestoreStagingProgress(alloc, group, plan.id)).?.state);
        var job = (try owner.loadRestoreStaging(alloc, group, plan.id)).?;
        defer job.deinit();
        try std.testing.expectEqual(plan.id, job.value.plan.id);
        const binary = (try owner.loadRestoreStagingReceipt(alloc, group, plan.id, .importing, 701)).?;
        defer alloc.free(binary);
        try std.testing.expectEqualSlices(u8, &binary_digest, binary);
        const utf8 = (try owner.loadRestoreStagingReceipt(alloc, group, plan.id, .canceling, 701)).?;
        defer alloc.free(utf8);
        try std.testing.expectEqualSlices(u8, &utf8_digest, utf8);
    }
}

test "opaque metadata compound rewrite admission preserves job and source reservation across native snapshot" {
    const alloc = std.testing.allocator;
    const stages = @import("../metadata/restore_staging.zig");
    const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    var source = try metadata_apply_client.RaftApplyStore.init(alloc, .{ .root_dir = try std.fmt.allocPrint(a, "{s}/source", .{root}), .no_sync = true });
    defer source.deinit();
    const original: @import("../metadata/table_manager.zig").TableRecord = .{ .table_id = 9, .name = "rows", .schema_json = "{\"version\":1,\"storage_mode\":\"document\"}" };
    const range: @import("../metadata/table_manager.zig").RangeRecord = .{ .table_id = 9, .group_id = 301, .range_id = 301, .start_key = "" };
    try source.updateStandaloneCatalog(group, try source.standaloneRevision(), .{
        .tables = &.{original},
        .ranges = &.{range},
        .auxiliary_json = "{}",
    });
    const scope: @import("antfly_local_sources").storage_db_online_source_contract.Scope = .{
        .fence = .{ .role = .rewrite_source, .transition_id = 7, .attempt = 1, .owner_group_id = 301, .peer_group_id = 401, .namespace = .{ .table_id = 9, .shard_id = 301, .range_id = 301 }, .catalog_digest = @splat(4) },
        .receiver_namespace = .{ .table_id = 10, .shard_id = 401, .range_id = 401 },
        .consumer_epoch = 1,
        .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
    };
    const plan: stages.Plan = .{
        .id = try stages.idForAttempt(7, 1),
        .cohort_digest = @splat(7),
        .preparing_sources = true,
        .targets = &.{.{
            .source_table_id = 9,
            .table = .{ .table_id = 10, .name = "rows", .schema_json = original.schema_json },
            .ranges = &.{.{ .table_id = 10, .group_id = 401, .range_id = 401, .doc_identity_shard_id = 401, .doc_identity_range_id = 401, .start_key = "" }},
            .replace = .{ .table = original, .ranges = &.{range}, .fences = &.{scope.fence} },
            .rewrite_sources = &.{scope},
            .rewrite = .{ .preserve_document = true, .source_schemas = &.{original.schema_json}, .target_schema = original.schema_json, .program_digest = @splat(6) },
            .generation_handoffs = &.{.{
                .source_group_id = 301,
                .target_group_id = 401,
                .source_namespace = scope.fence.namespace,
                .admissions = &.{},
                .admissions_digest = try @import("antfly_local_sources").storage_portable_backup.sourceGenerationAdmissionSummaryDigest(scope.fence.namespace, &.{}),
                .retired_digest = @splat(8),
                .retired_count = 0,
            }},
        }},
    };
    try plan.validate(alloc);
    const plan_json = try std.json.Stringify.valueAlloc(a, plan, .{});
    const key = "\x00\x00__api_restore_jobs__:0000000000000007";
    const value = "{\"job_id\":7,\"attempt_id\":1,\"staging_attempt_id\":1,\"source_kind\":\"schema_rewrite\",\"phase\":\"queued\"}";
    try source.applyStandaloneCommand(group, .{ .create_restore_job_with_staging = .{ .key = key, .value = value, .plan_json = plan_json } });
    const encoded = try source.snapshotBuilder().buildSnapshot(alloc, group);
    defer alloc.free(encoded);
    var replacement = try metadata_apply_client.RaftApplyStore.init(alloc, .{ .root_dir = try std.fmt.allocPrint(a, "{s}/replacement", .{root}), .no_sync = true });
    defer replacement.deinit();
    // This rewrite preserves an unmarked standalone document table. Neither
    // the incoming catalog nor its pending plan can grant the receiver that
    // role. Reject it before installing any job, reservation or checkpoint.
    try std.testing.expectError(error.InvalidMetadataSnapshot, replacement.snapshotBuilder().installSnapshot(alloc, group, 1, encoded));
    try std.testing.expect(try replacement.latestCheckpoint(group) == null);
    try std.testing.expect(try replacement.getRestoreJobValue(a, group, key) == null);
    try std.testing.expect(try replacement.loadRestoreStagingProgress(a, group, plan.id) == null);
    try replacement.updateStandaloneCatalog(group, try replacement.standaloneRevision(), .{
        .tables = &.{},
        .ranges = &.{},
        .auxiliary_json = "{}",
    });
    try std.testing.expect(try replacement.snapshotBuilder().installSnapshot(alloc, group, 1, encoded));
    for ([_]*metadata_apply_client.RaftApplyStore{ &source, &replacement }) |owner| {
        const stored = (try owner.getRestoreJobValue(alloc, group, key)) orelse return error.TestExpectedRestoreJob;
        defer alloc.free(stored);
        try std.testing.expectEqualStrings(value, stored);
        var admitted = (try owner.loadRestoreStaging(alloc, group, plan.id)).?;
        defer admitted.deinit();
        try std.testing.expectEqual(stages.State.preparing_sources, admitted.value.state);
        try std.testing.expectEqualSlices(u8, &try plan.digest(alloc), &admitted.value.plan_digest);
        try std.testing.expectEqual(stages.State.preparing_sources, (try owner.loadRestoreStagingProgress(alloc, group, plan.id)).?.state);
    }
}

test "opaque metadata schema validation reads cross compiled projection without activation" {
    const a = std.testing.allocator;
    const read = @import("../metadata/schema_validation/read.zig");
    const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    var store = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = path, .no_sync = true });
    defer store.deinit();
    const incarnation = "11111111111111111111111111111111".*;
    try store.applyStandaloneCommand(group, .{ .initialize_metadata_incarnation = incarnation });
    const revision = try store.standaloneRevision();
    const lookup: read.Lookup = .{ .group = group, .table = 7, .id = @splat(1), .metadata_incarnation = incarnation, .plan_digest = @splat(2) };
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, store.schemaValidationOwnerControlJson(a, group, lookup, 0, .begin));
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, store.schemaValidationOwnerInputBytes(a, group, lookup, 0));
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, store.schemaValidationReceiptJson(a, group, .{ .lookup = lookup, .expected = .admission }));
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, store.schemaValidationPreflightJson(a, group, "{}"));
    try std.testing.expectError(error.InvalidGenerationPublication, store.schemaValidationPreflightJson(a, group, ""));
    try std.testing.expectError(error.InvalidGenerationPublication, store.schemaValidationOwnerControlJson(a, group + 1, lookup, 0, .begin));
    try std.testing.expectError(error.InvalidGenerationPublication, store.schemaValidationOwnerInputBytes(a, group, lookup, 4096));
    try std.testing.expectEqual(revision, try store.standaloneRevision());
}

test "opaque metadata relational index controls cross compiled projection without mutation" {
    const alloc = std.testing.allocator;
    const publication = @import("../metadata/relational_index/publication.zig");
    const protocol = @import("../metadata/topology_protocol.zig");
    const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(path);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const plan = try publication.testing.plan(arena.allocator());
    var prepared = try plan.prepare(alloc);
    defer prepared.deinit();
    const incarnation = "11111111111111111111111111111111".*;
    const begin: publication.BeginRequest = .{ .metadata_incarnation = incarnation, .begin = .{ .plan = plan } };
    const observation = try begin.observation(&prepared);
    {
        var store = try metadata_apply_client.RaftApplyStore.init(alloc, .{ .root_dir = path, .no_sync = true });
        defer store.deinit();
        try store.applyStandaloneCommand(group, .{ .initialize_metadata_incarnation = incarnation });
        try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, store.relationalIndexAdmissionStatusJson(alloc, group, observation));
        const activation = try std.json.Stringify.valueAlloc(alloc, protocol.Activation{ .version = protocol.index_publication_head_version, .incarnation = incarnation, .member_count = 1, .membership_fingerprint = @splat(7) }, .{});
        defer alloc.free(activation);
        try store.applyStandaloneCommand(group, .{ .activate_topology_protocol = activation });
        const revision = try store.standaloneRevision();
        const bytes = try store.relationalIndexAdmissionStatusJson(alloc, group, observation);
        defer alloc.free(bytes);
        var status = try std.json.parseFromSlice(publication.AdmissionStatus, alloc, bytes, .{});
        defer status.deinit();
        try std.testing.expect(!try status.value.isAdmitted(observation));
        const decide: publication.DecidePublish = .{ .table_id = observation.table_id, .id = observation.id, .expected_revision = 1 };
        const cancel: publication.CancelDecision = .{ .table_id = decide.table_id, .id = decide.id, .expected_revision = 1, .failure = .requested };
        try std.testing.expectError(error.GenerationPublicationNotFound, store.relationalIndexPublicationDecisionStatusJson(alloc, group, decide));
        try std.testing.expectError(error.GenerationPublicationNotFound, store.relationalIndexCancellationStatusJson(alloc, group, cancel));
        try std.testing.expectError(error.CatalogOccupancyNotReady, store.validateRelationalIndexPublicationDecision(group, decide));
        try std.testing.expectError(error.CatalogOccupancyNotReady, store.validateRelationalIndexCancellation(group, cancel));
        try std.testing.expectError(error.CatalogOccupancyNotReady, store.validateRelationalIndexBegin(group, begin, &prepared));
        try std.testing.expectError(error.CatalogOccupancyNotReady, store.relationalIndexPrepareCutJson(alloc, group, .{ .guard = plan.table_guard, .index_name = plan.index_name }));
        try std.testing.expectError(error.CatalogOccupancyNotReady, store.relationalIndexStatusJson(alloc, group, .{ .guard = plan.table_guard, .index_name = plan.index_name, .admission = observation }));
        var foreign = begin;
        foreign.metadata_incarnation[0] = '2';
        try std.testing.expectError(error.MetadataIncarnationMismatch, store.validateRelationalIndexBegin(group, foreign, &prepared));
        try std.testing.expectEqual(revision, try store.standaloneRevision());
    }
    var recovered = try metadata_apply_client.RaftApplyStore.init(alloc, .{ .root_dir = path, .no_sync = true });
    defer recovered.deinit();
    const bytes = try recovered.relationalIndexAdmissionStatusJson(alloc, group, observation);
    defer alloc.free(bytes);
    var status = try std.json.parseFromSlice(publication.AdmissionStatus, alloc, bytes, .{});
    defer status.deinit();
    try std.testing.expect(!try status.value.isAdmitted(observation));
}

test "opaque metadata sequence catalog outcomes cross checked owner and cold reopen" {
    const a = std.testing.allocator;
    const sequences = @import("../system_catalog/sequence_catalog.zig");
    const r = @import("antfly_local_sources").system_catalog_relation_reconciliation;
    const control = @import("../metadata/relation_reconciliation_command.zig");
    const protocol = @import("../metadata/topology_protocol.zig");
    const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
    const T = struct {
        fn reconcile(store: *metadata_apply_client.RaftApplyStore, command: control.Command) !void {
            const bytes = try command.encodeAlloc(a);
            defer a.free(bytes);
            try store.applyStandaloneCommand(group, .{ .apply_relation_reconciliation = bytes });
        }
        fn mutate(store: *metadata_apply_client.RaftApplyStore, request: sequences.Mutation) !void {
            const bytes = try std.json.Stringify.valueAlloc(a, sequences.command(request), .{});
            defer a.free(bytes);
            try store.applyStandaloneCommand(group, .{ .apply_system_catalog = bytes });
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    var original: sequences.Mutation = undefined;
    var committed: sequences.Outcome = undefined;
    var invalid: sequences.Mutation = undefined;
    for (0..2) |pass| {
        var store = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = path });
        defer store.deinit();
        if (pass == 0) {
            try std.testing.expectError(error.InvalidMetadataIncarnation, store.sqlSequenceAdmissionHead(group));
            const identity = "11111111111111111111111111111111".*;
            const activation: protocol.Activation = .{ .version = protocol.current_version, .incarnation = identity, .member_count = 1, .membership_fingerprint = @splat(7) };
            const bytes = try std.json.Stringify.valueAlloc(a, activation, .{});
            defer a.free(bytes);
            try store.applyStandaloneCommand(group, .{ .initialize_metadata_incarnation = identity });
            try store.applyStandaloneCommand(group, .{ .activate_topology_protocol = bytes });
            var proof = activation;
            proof.version = protocol.constraint_occupancy_version;
            try T.reconcile(&store, .{ .adopt = proof });
            try std.testing.expectEqual(@as(u64, 0), try store.sqlSequenceAdmissionHead(group));
            const work = try store.relationReconciliationWork(group);
            const initial = try r.State.initWithCoverage(group, try r.nextJobId(null), work.epoch.?, .constraint_names);
            try T.reconcile(&store, .{ .start = .{ .next = initial } });
            for (0..8) |_| {
                const current = (try store.relationReconciliationWork(group)).current.?;
                if (current.phase == .ready) break;
                try T.reconcile(&store, .{ .advance = current });
            }
            const ready = (try store.relationReconciliationWork(group)).current.?;
            try std.testing.expectEqual(r.Phase.ready, ready.phase);
            // Use the compiled owner's normal immutable publication proof.
            var evidence: ?@import("../metadata/storage/raft_apply_contract.zig").RelationPublicationEvidence = null;
            for (0..16) |_| {
                evidence = try store.stepRelationPublicationProof(ready, @import("antfly_platform").time.monotonicNs());
                if (evidence != null) break;
            }
            try std.testing.expect(evidence != null);
            try T.reconcile(&store, .{ .publish = .{ .state = ready, .activation = proof } });
            original = .{ .admission = .{ .nonce = @splat(1), .head = 0 }, .target = .{ .table = "counter" }, .namespace_id = 2, .incarnation = work.epoch.?.incarnation, .operation = .{ .create = .{ .options = .{ .start = 7 } } } };
            const preview = try store.prepareSystemCatalogResult(a, group, sequences.command(original));
            defer a.free(preview);
            const typed_preview = try store.sqlSequencePreflight(a, group, original);
            try std.testing.expect(typed_preview == .success);
            try std.testing.expectEqual(@as(u64, 0), try store.sqlSequenceAdmissionHead(group));
            try T.mutate(&store, original);
            committed = try store.sqlSequenceOutcome(a, group, original);
            var rename = original;
            rename.admission = .{ .nonce = @splat(2), .head = try store.sqlSequenceAdmissionHead(group) };
            rename.operation = .{ .rename = .{ .expected = (try committed.result()).identity.?, .name = "renamed" } };
            try T.mutate(&store, rename);
            invalid = original;
            invalid.admission = .{ .nonce = @splat(3), .head = try store.sqlSequenceAdmissionHead(group) };
            invalid.target.table = "invalid";
            invalid.operation.create.options.cache = 0;
            try std.testing.expectError(error.InvalidSequenceDefinition, (try store.sqlSequencePreflight(a, group, invalid)).result());
            try std.testing.expectEqual(@as(u64, 2), try store.sqlSequenceAdmissionHead(group));
            try T.mutate(&store, invalid);
        }
        try std.testing.expectEqual(@as(u64, 3), try store.sqlSequenceAdmissionHead(group));
        try std.testing.expectEqualDeep(committed, try store.sqlSequenceOutcome(a, group, original));
        try std.testing.expectError(error.InvalidSequenceDefinition, (try store.sqlSequenceOutcome(a, group, invalid)).result());
        try std.testing.expectError(error.InvalidSequenceDefinition, (try store.sqlSequencePreflight(a, group, invalid)).result());
        try T.mutate(&store, original);
        try std.testing.expectEqual(@as(u64, 3), try store.sqlSequenceAdmissionHead(group));
        try std.testing.expectEqual(@as(u64, 2), (try store.systemCatalogMeta(a, group)).revision);
        {
            const checkpoint_path = try std.fmt.allocPrint(a, "{s}/paired-{d}.bin", .{ path, pass });
            defer a.free(checkpoint_path);
            const captured = try store.captureHotStandbyCatalogCheckpoint(a, std.testing.io, group, checkpoint_path);
            defer captured.deinit(a);
            var logical = try std.json.parseFromSlice(@import("../system_catalog/projection.zig").Export, a, captured.catalog_json, .{});
            defer logical.deinit();
            try std.testing.expectEqualDeep(captured.checkpoint, logical.value.native_checkpoint.?);
            try std.testing.expectError(error.SequenceCatalogStateRequired, store.exportSystemCatalog(a, group));
            const destination = try std.fmt.allocPrint(a, "{s}/paired-restored-{d}", .{ path, pass });
            defer a.free(destination);
            var restored = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = destination });
            defer restored.deinit();
            try restored.importHotStandbyCheckpoint(std.testing.io, checkpoint_path, captured.checkpoint.size_bytes);
            const projected = try restored.projectHotStandbyCheckpointCatalog(a, group, captured.checkpoint);
            defer a.free(projected);
            try std.testing.expectEqualStrings(captured.catalog_json, projected);
            try std.testing.expectEqualDeep(committed, try restored.sqlSequenceOutcome(a, group, original));
            try std.testing.expectError(error.InvalidSequenceDefinition, (try restored.sqlSequenceOutcome(a, group, invalid)).result());
        }
        const lookup: sequences.SnapshotRequest = .{ .targets = &.{ .{ .table = "counter" }, .{ .table = "renamed" }, .{ .namespace = "missing", .table = "counter" } } };
        {
            const bytes = try store.sqlSequenceSnapshot(a, group, lookup, .{});
            defer a.free(bytes);
            var cut = try std.json.parseFromSlice(sequences.Snapshot, a, bytes, .{});
            defer cut.deinit();
            try cut.value.validate(lookup);
            try std.testing.expectEqual(@as(u64, 3), cut.value.head);
            try std.testing.expectEqual(@as(u64, 2), cut.value.revision);
            try std.testing.expect(cut.value.entries[0].value == .absent);
            try std.testing.expectEqual((try committed.result()).identity.?.id, cut.value.entries[1].value.sequence.id);
            try std.testing.expect(cut.value.entries[2].value == .missing_namespace);
        }
        try std.testing.expectError(error.DeadlineExceeded, store.sqlSequenceSnapshot(a, group, lookup, .{ .deadline_ns = 0 }));
        var canceled = std.atomic.Value(bool).init(true);
        try std.testing.expectError(error.Canceled, store.sqlSequenceSnapshot(a, group, lookup, .{ .cancellation = @import("antfly_local_sources").api_operation.CancellationToken.fromAtomic(&canceled) }));
        var mismatched = original;
        mismatched.target.table = "forged";
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, store.sqlSequenceOutcome(a, group, mismatched));
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, store.prepareSystemCatalogResult(a, group, sequences.command(mismatched)));
    }
}

test "opaque metadata relation reconciliation work retains owned cuts across progress and reopen" {
    const a = std.testing.allocator;
    const r = @import("antfly_local_sources").system_catalog_relation_reconciliation;
    const control = @import("../metadata/relation_reconciliation_command.zig");
    const protocol = @import("../metadata/topology_protocol.zig");
    const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
    const T = struct {
        fn apply(store: *metadata_apply_client.RaftApplyStore, command: control.Command) !void {
            const bytes = try command.encodeAlloc(a);
            defer a.free(bytes);
            try store.applyStandaloneCommand(group, .{ .apply_relation_reconciliation = bytes });
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    var expected: r.Work = undefined;
    {
        var store = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = path, .no_sync = true });
        defer store.deinit();
        const empty = try store.relationReconciliationWork(group);
        try std.testing.expect(empty.epoch == null and empty.current == null and empty.garbage == null);
        const identity = "11111111111111111111111111111111".*;
        const proof: protocol.Activation = .{ .version = protocol.relation_reconciliation_version, .incarnation = identity, .member_count = 1, .membership_fingerprint = @splat(7) };
        const activation = try std.json.Stringify.valueAlloc(a, proof, .{});
        defer a.free(activation);
        try store.applyStandaloneCommand(group, .{ .initialize_metadata_incarnation = identity });
        try store.applyStandaloneCommand(group, .{ .activate_topology_protocol = activation });
        try T.apply(&store, .{ .adopt = proof });
        const tracked = try store.relationReconciliationWork(group);
        try std.testing.expectEqual(@as(u64, 1), tracked.epoch.?.revision);
        try std.testing.expect(tracked.current == null);
        const initial = try r.State.init(group, try r.nextJobId(null), tracked.epoch.?);
        try T.apply(&store, .{ .start = .{ .next = initial } });
        const before = try store.relationReconciliationWork(group);
        for (0..3) |_| {
            const work = try store.relationReconciliationWork(group);
            try T.apply(&store, .{ .advance = work.current.? });
        }
        const ready = (try store.relationReconciliationWork(group)).current.?;
        try std.testing.expectEqual(r.Phase.ready, ready.phase);
        var evidence: ?@import("../metadata/storage/raft_apply_contract.zig").RelationPublicationEvidence = null;
        for (0..16) |round| {
            evidence = try store.stepRelationPublicationProof(ready, round);
            if (evidence != null) break;
        }
        try std.testing.expect(evidence != null);
        try std.testing.expect(std.meta.eql(ready, evidence.?.state));
        try std.testing.expect(evidence.?.root == null);
        try std.testing.expect(std.meta.eql(evidence, try store.stepRelationPublicationProof(ready, 17)));
        try std.testing.expect(store.snapshotBuilder().isApplyRetryable(group, error.CatalogPublicationProofPending));
        try std.testing.expectError(error.CatalogPublicationProofPending, error_identity.statusToError(error_identity.statusFromError(error.CatalogPublicationProofPending)));
        try std.testing.expect(!store.snapshotBuilder().isApplyRetryable(group, error.ResourceTemporarilyUnavailable));
        var result: abi.MetadataRelationPublicationResult = .{ .ready = 1 };
        try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_metadata_apply_store_relation_publication(store.handle, &.{
            .group_id = group,
            .expected_state = .{ .len = r.State.encoded_len },
        }, &result));
        try std.testing.expectEqual(@as(u8, 0), result.ready);
        const encoded_ready = try ready.encode();
        try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_metadata_apply_store_relation_publication(store.handle, &.{
            .group_id = group + 1,
            .expected_state = .fromSlice(&encoded_ready),
        }, &result));
        try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_metadata_apply_store_relation_publication(store.handle, &.{
            .operation = @fromBackingInt(@intCast(99)),
        }, &result));
        try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_metadata_apply_store_relation_publication(store.handle, &.{ .version = abi.abi_version + 1 }, &result));
        try store.cancelRelationPublicationProof(group);
        _ = try store.stepRelationPublicationProof(ready, 18);
        try store.expireRelationPublicationProofs(18 + 60 * std.time.ns_per_s);
        store.closeRelationPublicationProof(group);
        try std.testing.expect(std.meta.eql(initial, before.current.?));
        const next = try r.State.init(group, try r.nextJobId(&ready), ready.epoch);
        try T.apply(&store, .{ .start = .{ .next = next, .prior = ready } });
        try std.testing.expectError(error.CatalogGenerationChanged, store.stepRelationPublicationProof(ready, 19));
        const retired = try store.relationReconciliationWork(group);
        try std.testing.expect(retired.garbage.?.generation.eql(r.Generation.of(&ready)));
        try T.apply(&store, .{ .garbage = retired.garbage.? });
        expected = try store.relationReconciliationWork(group);
        try std.testing.expect(expected.garbage == null and expected.root == null);
        try std.testing.expect(std.meta.eql(next, expected.current.?));
        try std.testing.expect(retired.garbage != null);
        const conflicting_schema =
            \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"email":{"type":"keyword"}},"additionalProperties":false}}},"relational_indexes":[{"name":"shared_key","keys":[{"column":"email"}]}]}
        ;
        try store.applyStandaloneCommand(group, .{ .upsert_table = .{ .table_id = 1, .name = "one", .schema_json = conflicting_schema } });
        try store.applyStandaloneCommand(group, .{ .upsert_table = .{ .table_id = 2, .name = "two", .schema_json = conflicting_schema } });
        const changed = try store.relationReconciliationWork(group);
        const attempt = try r.State.init(group, try r.nextJobId(&next), changed.epoch.?);
        try T.apply(&store, .{ .start = .{ .next = attempt, .prior = next } });
        try T.apply(&store, .{ .advance = attempt });
        expected = try store.relationReconciliationWork(group);
        try std.testing.expectEqual(r.FailureReason.name_conflict, expected.current.?.failure);
        try std.testing.expectEqual(@as(u64, 0), expected.current.?.pass.claims);
        try std.testing.expect(std.meta.eql(next, changed.current.?));
    }
    var recovered = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = path, .no_sync = true });
    defer recovered.deinit();
    try std.testing.expect(std.meta.eql(expected, try recovered.relationReconciliationWork(group)));
}

test "opaque metadata snapshot retries retain later committed prefix across reopen" {
    const a = std.testing.allocator;
    const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    var store = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = path, .no_sync = true });
    defer store.deinit();
    // A replicated document table must carry its incarnation and pending
    // statement initialization through both snapshot retries and reopen.
    const incarnation = "11111111111111111111111111111111".*;
    try store.applyStandaloneCommand(group, .{ .initialize_metadata_incarnation = incarnation });
    var definition: @import("../metadata/table_manager.zig").TableRecord = .{ .table_id = 8, .name = "before", .schema_json = "{}", .requires_statement_timeline = true };
    try store.applyStandaloneCommand(group, .{ .upsert_table = definition });
    const snapshot = try store.snapshotBuilder().buildSnapshot(a, group);
    defer a.free(snapshot);
    try std.testing.expect(try store.snapshotBuilder().installSnapshot(a, group, 11, snapshot));
    try store.snapshotBuilder().applyBatch(.{ .group_id = group, .commit_index = 12, .entries_bytes = "completed-prefix" });
    definition.name = "after";
    try store.applyStandaloneCommand(group, .{ .upsert_table = definition });
    try std.testing.expect(try store.snapshotBuilder().installSnapshot(a, group, 11, snapshot));
    store.deinit();
    store = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = path, .no_sync = true });
    try std.testing.expect(try store.snapshotBuilder().installSnapshot(a, group, 11, snapshot));
    try std.testing.expectEqual(@as(u64, 12), (try store.latestCheckpoint(group)).?.commit_index);
    const table = (try store.getTable(a, group, 8)).?;
    defer @import("../metadata/table_manager.zig").freeTable(a, table);
    try std.testing.expectEqualStrings("after", table.name);
    try std.testing.expect(table.requires_statement_timeline and table.statement_timeline == null);
    try std.testing.expectEqual(incarnation, (try store.getMetadataIncarnation(group)).?);
    var cursor: u64 = 0;
    try std.testing.expectEqual(@as(?u64, 8), try store.nextFreshStatement(group, &cursor, .{}));
    const changed = try a.dupe(u8, snapshot);
    defer a.free(changed);
    changed[changed.len - 1] ^= 1;
    try std.testing.expectError(error.InvalidMetadataSnapshot, store.snapshotBuilder().installSnapshot(a, group, 11, changed));
    try std.testing.expectError(error.InvalidMetadataSnapshot, store.snapshotBuilder().installSnapshot(a, group, 12, snapshot));
    try std.testing.expectEqual(@as(u64, 12), (try store.latestCheckpoint(group)).?.commit_index);
}
test "opaque metadata session reads retain binary values and survive raft snapshots" {
    const a = std.testing.allocator;
    const group: u64 = 41;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    const target_path = try std.fmt.allocPrint(a, "{s}/restored", .{path});
    defer a.free(target_path);
    var store = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = path, .no_sync = true });
    defer store.deinit();
    const records = @import("../metadata/transaction_session_record.zig");
    const key = try records.keyAlloc(a, group, "receipt");
    defer a.free(key);
    const first = try records.encode(a, .{ .changes = &.{.{ .key = "receipt", .expected = null, .value = "\xff\x00" }} });
    defer a.free(first);
    try store.applyStandaloneCommand(group, .{ .apply_transaction_sessions = first });
    var retained = try store.openSessionRead(a, group);
    defer retained.abort();
    try std.testing.expectEqualStrings("\xff\x00", try retained.get(key));
    try std.testing.expectError(error.InvalidArgument, retained.get("outside-session-namespace"));
    {
        var raw_read: ?*anyopaque = null;
        try std.testing.expectEqual(abi.Status.ok, abi.antfly_metadata_session_read_open(store.handle, &.{ .group_id = group }, &raw_read));
        var raw_cursor: ?*anyopaque = null;
        const opened = abi.antfly_metadata_session_cursor_open(raw_read, &raw_cursor);
        abi.antfly_metadata_session_read_close(raw_read);
        try std.testing.expectEqual(abi.Status.ok, opened);
        defer abi.antfly_metadata_session_cursor_close(raw_cursor);
        var output: abi.OwnedBytes = .{};
        defer abi.antfly_storage_owner_buffer_destroy(&output);
        try std.testing.expectEqual(abi.Status.ok, abi.antfly_metadata_session_cursor_invoke(raw_cursor, &.{ .operation = .seek_at_or_after, .key = .fromSlice(key), .length = 1 }, &output));
        try std.testing.expectEqualStrings(key, output.slice()[4..]);
    }
    const next = try records.encode(a, .{ .changes = &.{.{ .key = "receipt", .expected = "\xff\x00", .value = "\x80committed" }} });
    defer a.free(next);
    try store.applyStandaloneCommand(group, .{ .apply_transaction_sessions = next });
    try std.testing.expectEqualStrings("\xff\x00", try retained.get(key));
    var current = try store.openSessionRead(a, group);
    defer current.abort();
    try std.testing.expectEqualStrings("\x80committed", try current.get(key));
    {
        var reader = try store.openSessionRead(a, group);
        var ranged = reader.openReadScope(a) catch |err| {
            reader.abort();
            return err;
        };
        reader.abort();
        defer ranged.close();
        try std.testing.expectEqualStrings("commit", try ranged.getRange(key, 1, 6));
        try std.testing.expectError(error.EndOfStream, ranged.getRange(key, 8, 8));
        try std.testing.expectError(error.EndOfStream, ranged.getRange(key, 20, 0));
        try std.testing.expectError(error.InvalidArgument, ranged.getRange("outside-session-namespace", 0, 1));
        var old = try retained.openReadScope(a);
        defer old.close();
        try std.testing.expectEqualStrings("\x00", try old.getRange(key, 1, 1));
        // Non-session rows have no derived prefix-cache entry. Ordinary
        // range reads still reach the retained canonical value.
        try std.testing.expectEqualStrings("\xff", try old.getRange(key, 0, 1));
        try std.testing.expectError(error.EndOfStream, old.probePrefix(key, 1));
    }
    var parent = try store.openSessionRead(a, group);
    var cursor = parent.openCursor() catch |err| {
        parent.abort();
        return err;
    };
    parent.abort();
    {
        defer cursor.close();
        try std.testing.expectEqualStrings(key, (try cursor.last()).?.key);
        try std.testing.expectEqualStrings("\x80committed", (try cursor.seekAtOrAfter(key)).?.value);
        try std.testing.expect((try cursor.next()) == null);
    }
    const session = records.session_prefix ++ "00112233445566778899aabbccddeeff";
    const session_key = try records.keyAlloc(a, group, session);
    defer a.free(session_key);
    const large = try a.alloc(u8, 256 << 10);
    defer a.free(large);
    @memset(large, 'z');
    @memcpy(large[0..6], "header");
    const addition = try records.encode(a, .{ .changes = &.{.{ .key = session, .expected = null, .value = large }} });
    defer a.free(addition);
    try store.applyStandaloneCommand(group, .{ .apply_transaction_sessions = addition });
    const snapshot = try store.snapshotBuilder().buildSnapshot(a, group);
    defer a.free(snapshot);
    var restored = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = target_path, .no_sync = true });
    defer restored.deinit();
    try std.testing.expect(try restored.snapshotBuilder().installSnapshot(a, group, 11, snapshot));
    var recovered = try restored.openSessionRead(a, group);
    defer recovered.abort();
    try std.testing.expectEqualStrings("\x80committed", try recovered.get(key));
    var scoped = try recovered.openReadScope(a);
    defer scoped.close();
    try std.testing.expectEqualStrings("header", try scoped.getRange(session_key, 0, 6));
    try std.testing.expectEqualStrings("header", try scoped.probePrefix(session_key, 6));
    const prefix = try records.keyAlloc(a, group, records.session_prefix);
    defer a.free(prefix);
    try std.testing.expectEqual(@as(u64, 0), try retained.countPrefix(prefix));
    try std.testing.expectEqual(@as(u64, 1), try recovered.countPrefix(prefix));
    try std.testing.expectError(error.InvalidArgument, recovered.countPrefix("outside-session-namespace"));

    // Exercise the same opaque read-back and deletion used after Raft apply.
    const oversized = try a.alloc(u8, records.max_bytes + 1);
    defer a.free(oversized);
    const base_len = records.max_bytes - 512;
    const header = "{\"id\":1,\"execution_plan\":\"";
    @memset(oversized, 'z');
    @memcpy(oversized[0..header.len], header);
    const base = oversized[0..base_len];
    const Blake3 = std.crypto.hash.Blake3;
    var digest: [Blake3.digest_length]u8 = undefined;
    Blake3.hash(large, &digest, .{});
    const neighbor = session ++ "-next";
    const neighbor_key = try records.keyAlloc(a, group, neighbor);
    defer a.free(neighbor_key);
    const create = try records.encode(a, .{ .changes = &.{
        .{ .key = session, .expected = &digest, .value = base, .expected_is_digest = true },
        .{ .key = neighbor, .expected = null, .value = "neighbor" },
    } });
    defer a.free(create);
    try restored.applyStandaloneCommand(group, .{ .apply_transaction_sessions = create });
    oversized[oversized.len - 1] = '}';
    const patch = (try records.receiptSplice(a, base, oversized)).?;
    defer a.free(patch);
    Blake3.hash(base, &digest, .{});
    const update = try records.encode(a, .{ .changes = &.{.{
        .key = session,
        .expected = &digest,
        .value = patch,
        .expected_is_digest = true,
        .value_is_splice = true,
    }} });
    defer a.free(update);
    try restored.applyStandaloneCommand(group, .{ .apply_transaction_sessions = update });
    {
        var expanded = try restored.openSessionRead(a, group);
        defer expanded.abort();
        try std.testing.expectEqualSlices(u8, oversized, try expanded.get(session_key));
        var page_arena = std.heap.ArenaAllocator.init(a);
        defer page_arena.deinit();
        const rows = try expanded.readPrefixPage(page_arena.allocator(), session_key, null, 128);
        try std.testing.expectEqual(@as(usize, 2), rows.len);
        try std.testing.expectEqualStrings(session_key, rows[0].key);
        try std.testing.expectEqualSlices(u8, oversized[0..128], rows[0].value);
        const rest = try expanded.readPrefixPage(page_arena.allocator(), session_key, rows[0].key, 128);
        try std.testing.expectEqual(@as(usize, 1), rest.len);
        try std.testing.expectEqualStrings(neighbor_key, rest[0].key);
        var scan = try expanded.openCursor();
        defer scan.close();
        scan.setKeysOnly();
        const row = (try scan.seekAtOrAfter(session_key)).?;
        try std.testing.expectEqualStrings(session_key, row.key);
        try std.testing.expectEqual(@as(usize, 0), row.value.len);
        try std.testing.expectEqualStrings(neighbor_key, (try scan.next()).?.key);
        try std.testing.expectEqualStrings(session_key, (try scan.prev()).?.key);
    }
    Blake3.hash(oversized, &digest, .{});
    const remove = try records.encode(a, .{ .changes = &.{.{ .key = session, .expected = &digest, .value = null, .expected_is_digest = true }} });
    defer a.free(remove);
    try restored.applyStandaloneCommand(group, .{ .apply_transaction_sessions = remove });
    var after = try restored.openSessionRead(a, group);
    defer after.abort();
    try std.testing.expectError(error.NotFound, after.get(session_key));
}

test "opaque metadata reader projections preserve revision pairs capabilities and admission errors" {
    const a = std.testing.allocator;
    const group: u64 = 91;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    var store = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = path, .no_sync = true });
    defer store.deinit();
    try std.testing.expect(!(try store.getSchemaReaderFloor(group)).active());
    try std.testing.expectEqual(@as(u64, 0), (try store.standaloneRevisionState()).revision);
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, store.validateStoreRootEnrollmentProtocol(group));
    try std.testing.expectError(error.InvalidGenerationPublication, store.validateRelationalIndexOwnerAck(group, ""));
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, store.validateRelationalIndexOwnerAck(group, "{}"));
    const identity = "0123456789abcdef0123456789abcdef".*;
    try store.applyStandaloneCommand(group, .{ .initialize_metadata_incarnation = identity });
    const activation = try std.json.Stringify.valueAlloc(a, @import("../metadata/topology_protocol.zig").Activation{
        .version = @import("../metadata/topology_protocol.zig").schema_reader_capability_version,
        .incarnation = identity,
        .member_count = 1,
        .membership_fingerprint = @splat(7),
    }, .{});
    defer a.free(activation);
    try store.applyStandaloneCommand(group, .{ .activate_topology_protocol = activation });
    try store.validateStoreRootEnrollmentProtocol(group);
    const tables = @import("../metadata/table_manager.zig");
    try store.applyStandaloneCommand(group, .{ .register_store = .{ .store_id = 1, .node_id = 1, .reporter_incarnation = 7, .schema_reader = tables.SchemaReaderCapabilities.current } });
    const observed = (try store.readStore(a, group, 1, false)).?;
    defer tables.freeStore(a, observed);
    try std.testing.expectEqualDeep(tables.SchemaReaderCapabilities.current, observed.schema_reader);
    try store.applyStandaloneCommand(group, .{ .upsert_table = .{ .table_id = 8, .name = "reader_projection_rows", .schema_json = "{}" } });
    const revision = try store.standaloneRevisionState();
    try std.testing.expect(revision.revision > 0);
    try std.testing.expectEqual(try store.standaloneRevision(), revision.revision);
    try std.testing.expectEqual(revision.revision, revision.projection_revision);
    try std.testing.expectError(error.InvalidSchemaReaderRequirements, store.applyStandaloneCommand(group, .{ .apply_system_catalog = "{\"table\":{\"schema_reader_requirements\":{\"semantic_version\":30,\"encoding_version\":0}}}" }));
    try std.testing.expectEqualDeep(revision, try store.standaloneRevisionState());
    try std.testing.expect(!(try store.getSchemaReaderFloor(group)).active()); // Advertisement alone never activates a schema floor.
}

test "opaque metadata apply owner preserves semantic error identity" {
    const path = "/tmp/antfly-storage-kernel-metadata-errors";
    cleanup(path);
    defer cleanup(path);

    var store = try metadata_apply_client.RaftApplyStore.init(std.testing.allocator, .{
        .root_dir = path,
        .no_sync = true,
    });
    defer store.deinit();
    const snapshots = store.snapshotBuilder();

    // A present empty cursor is invalid, not an alias for the first page.
    try std.testing.expectError(error.InvalidBackupCohort, store.listBackupCohorts(std.testing.allocator, 91, "", 8));
    const cohorts = try store.listBackupCohorts(std.testing.allocator, 91, null, 8);
    defer {
        for (cohorts) |row| {
            std.testing.allocator.free(row.key);
            std.testing.allocator.free(row.value);
        }
        std.testing.allocator.free(cohorts);
    }
    try std.testing.expectEqual(@as(usize, 0), cohorts.len);

    var catalog_json: abi.OwnedBytes = .{};
    defer abi.antfly_storage_owner_buffer_destroy(&catalog_json);
    try std.testing.expectEqual(
        abi.Status.ok,
        abi.antfly_metadata_apply_store_projection(
            store.handle,
            &.{ .kind = .catalog_projection, .group_id = 91 },
            &catalog_json,
        ),
    );
    try std.testing.expect(std.mem.indexOf(u8, catalog_json.slice(), "\"tables\":[]") != null);
    try std.testing.expect(std.mem.indexOf(u8, catalog_json.slice(), "\"ranges\":[]") != null);
    var timeout_json: abi.OwnedBytes = .{};
    defer abi.antfly_storage_owner_buffer_destroy(&timeout_json);
    try std.testing.expectEqual(
        abi.Status.timeout,
        abi.antfly_metadata_apply_store_projection(
            store.handle,
            &.{ .kind = .catalog_projection, .group_id = 91, .arg0 = 1 },
            &timeout_json,
        ),
    );

    try std.testing.expectError(
        error.InvalidMetadataSnapshot,
        snapshots.installSnapshot(std.testing.allocator, 91, 7, "not-a-metadata-snapshot"),
    );

    // The concrete store deliberately preserves the committed watermark even
    // when a batch has no projectable metadata commands. That gives this
    // cross-archive test a real provider-side index mismatch to round-trip.
    try snapshots.applyBatch(.{
        .group_id = 91,
        .commit_index = 7,
        .entries_bytes = "not-projectable-entries",
    });
    const latest = (try store.latestCheckpoint(91)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(@as(u64, 7), latest.commit_index);
    try std.testing.expectEqual(@as(usize, "not-projectable-entries".len), latest.input_bytes);
    try std.testing.expectError(
        error.AppliedSnapshotIndexMismatch,
        snapshots.prepareSnapshot(91, 8),
    );
}

test "opaque metadata listener boundary preserves incarnation commit ordering" {
    const path = "/tmp/antfly-storage-kernel-metadata-listener-ordering";
    cleanup(path);
    defer cleanup(path);

    var store = try metadata_apply_client.RaftApplyStore.init(std.testing.allocator, .{
        .root_dir = path,
        .no_sync = true,
    });
    defer store.deinit();

    const Capture = struct {
        barrier_active: bool = false,
        ordering_violation: bool = false,
        began: usize = 0,
        ended: usize = 0,
        signals: usize = 0,
        last_kind: ?metadata_apply_client.ProjectionSignalKind = null,
        last_group_id: u64 = 0,

        fn begin(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.barrier_active) self.ordering_violation = true;
            self.barrier_active = true;
            self.began += 1;
        }

        fn end(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (!self.barrier_active) self.ordering_violation = true;
            self.barrier_active = false;
            self.ended += 1;
        }

        fn matchesKey(_: *anyopaque, _: metadata_apply_client.CommittedKeySignal) bool {
            return false;
        }
        fn onKey(_: *anyopaque, _: metadata_apply_client.CommittedKeySignal) void {}

        fn onProjection(ptr: *anyopaque, signal: metadata_apply_client.ProjectionSignal) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (!self.barrier_active) self.ordering_violation = true;
            self.signals += 1;
            self.last_kind = signal.kind;
            self.last_group_id = signal.metadata_group_id;
        }
    };
    const RawCallbacks = struct {
        fn projection(_: ?*anyopaque, _: *const abi.MetadataProjectionSignal) callconv(.c) void {}
        fn barrier(_: ?*anyopaque) callconv(.c) void {}
    };

    // ABI booleans are canonical 0/1 values. Rejecting other bit patterns
    // keeps foreign callers from accidentally selecting a different contract
    // than the storage owner installed.
    var registration_id: u64 = 0;
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_metadata_apply_store_add_listeners(
        store.handle,
        &.{
            .projection_fn = RawCallbacks.projection,
            .has_commit_barrier_kind = 2,
            .before_projection_commit_fn = RawCallbacks.barrier,
            .after_projection_commit_fn = RawCallbacks.barrier,
        },
        &registration_id,
    ));

    var capture = Capture{};
    try std.testing.expectError(error.InvalidProjectionCommitBarrier, store.addProjectionListener(.{
        .ptr = &capture,
        .commit_barrier_kind = .metadata_incarnation,
        .vtable = &.{ .on_projection_signal = Capture.onProjection },
    }));
    const registration = try store.addLifecycleListeners(.{
        .ptr = &capture,
        .commit_barrier_kind = .metadata_incarnation,
        .vtable = &.{
            .on_projection_signal = Capture.onProjection,
            .before_projection_commit = Capture.begin,
            .after_projection_commit = Capture.end,
        },
    }, .{ .ptr = &capture, .vtable = &.{ .matches_key = Capture.matchesKey, .on_committed_key = Capture.onKey } });

    // Keep this fixture at the actual compiled-owner wire. The transition is
    // `initialize_metadata_incarnation` (tag 45), wrapped in one normal Raft
    // entry using the stable committed-entry envelope.
    const transition = "afmd1\x2d0123456789abcdef0123456789abcdef";
    var encoded: [4 + 8 + 8 + 1 + 4 + transition.len]u8 = undefined;
    var pos: usize = 0;
    std.mem.writeInt(u32, encoded[pos..][0..4], 1, .little);
    pos += 4;
    std.mem.writeInt(u64, encoded[pos..][0..8], 1, .little);
    pos += 8;
    std.mem.writeInt(u64, encoded[pos..][0..8], 1, .little);
    pos += 8;
    encoded[pos] = 0;
    pos += 1;
    std.mem.writeInt(u32, encoded[pos..][0..4], transition.len, .little);
    pos += 4;
    @memcpy(encoded[pos..], transition);

    try store.snapshotBuilder().applyBatch(.{
        .group_id = 91,
        .commit_index = 1,
        .entries_bytes = &encoded,
    });
    try std.testing.expectEqual(@as(usize, 1), capture.began);
    try std.testing.expectEqual(@as(usize, 1), capture.signals);
    try std.testing.expectEqual(@as(usize, 1), capture.ended);
    try std.testing.expectEqual(metadata_apply_client.ProjectionSignalKind.metadata_incarnation, capture.last_kind.?);
    const checkpoint = (try store.latestCheckpoint(91)).?;
    try std.testing.expectEqual(@as(u64, 1), checkpoint.commit_index);
    try std.testing.expectEqual(@as(u64, encoded.len), checkpoint.input_bytes);
    try std.testing.expect((try store.topologyActivation(91)) == null);

    try std.testing.expectEqual(@as(u64, 91), capture.last_group_id);
    try std.testing.expect(!capture.barrier_active);
    try std.testing.expect(!capture.ordering_violation);
    try std.testing.expect(store.removeLifecycleListeners(registration));
    try std.testing.expect(!store.removeLifecycleListeners(registration));
    // A different metadata group initializes the same incarnation after detach.
    // No callback may retain the caller-owned capture after removal returns.
    try store.snapshotBuilder().applyBatch(.{ .group_id = 92, .commit_index = 1, .entries_bytes = &encoded });
    try std.testing.expectEqual(@as(usize, 1), capture.signals);
    try std.testing.expectEqual(@as(usize, 1), capture.began);
    try std.testing.expectEqual(@as(usize, 1), capture.ended);
}

test "storage kernel status registry is unique and lossless" {
    try error_identity.validateForTest();
    const runtime_error = @import("antfly_runtime_abi").error_abi;
    for ([_]anyerror{ error.IndexRebuilding, error.IncompletePublishedSnapshot, error.DistributedQueryUnavailable, error.TableTopologyProtocolUpgradeRequired, error.StorageReadTemporarilyUnavailable }) |expected| {
        const failure = error_identity.failureFromError(
            expected,
            .local_query,
            abi.query_abi_version,
            @backingInt(abi.LocalQueryOperation.execute_internal_query),
        );
        var forwarded: abi.FailureIdentity = .{};
        try local_query_client.acceptProviderFailure(failure.status, failure, .validate_provider_response, &forwarded);
        const received = blk: {
            client.statusToError(forwarded.status) catch |err| break :blk err;
            return error.ExpectedReadinessFailure;
        };
        try std.testing.expectEqual(expected, received);
        const public_status = runtime_error.statusFromError(received);
        const expected_code: runtime_error.Code = if (expected == error.TableTopologyProtocolUpgradeRequired) .unavailable else .retryable;
        try std.testing.expectEqual(@backingInt(expected_code), public_status.code);
        try std.testing.expectEqual(expected, runtime_error.errorFromStatus(public_status));
    }
}

test "failed owner configuration releases its writer and context lease" {
    const path = "/tmp/antfly-storage-owner-failed-configuration";
    cleanup(path);
    defer cleanup(path);
    var context = client.Context{};
    try context.ensure();
    defer context.deinit();
    var owner: ?*anyopaque = null;
    const failed = abi.antfly_storage_owner_open(&.{
        .context = context.handle,
        .path = .fromSlice(path),
        .table_name = .fromSlice("docs"),
        .indexes_json = .fromSlice("{"),
    }, &owner);
    try std.testing.expect(failed != .ok);
    try std.testing.expect(owner == null);
    var reopened = try client.Owner.open(.{
        .context = context.handle,
        .path = .fromSlice(path),
        .table_name = .fromSlice("docs"),
    });
    reopened.deinit();
    try std.testing.expectEqual(abi.Status.ok, abi.antfly_storage_context_destroy(context.handle));
    context.handle = null;
}

test "status text preserves its string wire representation and rejects oversized input" {
    const Text = @import("antfly_local_sources").storage_db_types.InlineStatusText(4);
    const alloc = std.testing.allocator;
    const json = try std.json.Stringify.valueAlloc(alloc, Text.init("test"), .{});
    defer alloc.free(json);
    var decoded = try std.json.parseFromSlice(Text, alloc, json, .{});
    defer decoded.deinit();
    try std.testing.expectEqualStrings("test", decoded.value.slice());
    try std.testing.expectError(error.Overflow, std.json.parseFromSlice(Text, alloc, "\"large\"", .{}));
}

test "interactive admission state is shared with the physical owner" {
    const activity = @import("antfly_local_sources").storage_db_enrichment_enrichment_types;
    const before = abi.antfly_storage_interactive_activity(0, 0);
    _ = activity.interactive_embed_inflight.fetchAdd(1, .monotonic);
    defer _ = activity.interactive_embed_inflight.fetchSub(1, .monotonic);
    try std.testing.expectEqual(before + 1, abi.antfly_storage_interactive_activity(0, 0));
    const generating = abi.antfly_storage_interactive_activity(1, 0);
    _ = activity.interactive_generate_inflight.fetchAdd(1, .monotonic);
    defer _ = activity.interactive_generate_inflight.fetchSub(1, .monotonic);
    try std.testing.expectEqual(generating + 1, abi.antfly_storage_interactive_activity(1, 0));
}

test "storage query wire preserves empty projection and decoded sort profile lifetime" {
    const alloc = std.testing.allocator;
    const contract = @import("antfly_local_sources").api_local_query_contract;
    const query = @import("antfly_local_sources").api_query_contract;
    const types = @import("antfly_local_sources").storage_db_types;
    const wire = try contract.encodeStorageKernelQueryRequest(alloc, .{
        .include_all_fields = false,
        .include_stored = false,
    });
    defer alloc.free(wire);
    var request = try query.parseQueryRequest(alloc, null, "docs", wire);
    defer request.deinit(alloc);
    try std.testing.expect(!request.req.include_all_fields);
    try std.testing.expect(!request.req.include_stored);
    try std.testing.expectEqual(@as(usize, 0), request.req.fields.len);

    const native: types.SearchResult = .{
        .alloc = alloc,
        .hits = &.{},
        .total_hits = 0,
        .sort_profile = .{
            .plan = "ordered_scan",
            .source = "native_doc_values",
            .candidate_source = "primary_key",
            .candidate_count = 13,
            .require_native = true,
            .sort_rejection_field = .init("nested.created_at"),
        },
    };
    var decoded = blk: {
        var encoded = try query.encodeQueryResponses(alloc, "docs", .{ .profile = true }, .{}, native);
        defer encoded.deinit(alloc);
        break :blk try contract.parseStorageKernelSearchResult(alloc, encoded.json);
    };
    defer decoded.deinit();
    const profile = decoded.sort_profile orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("ordered_scan", profile.plan);
    try std.testing.expectEqualStrings("native_doc_values", profile.source);
    try std.testing.expectEqualStrings("primary_key", profile.candidate_source);
    try std.testing.expectEqual(@as(u64, 13), profile.candidate_count);
    try std.testing.expect(profile.require_native);
    try std.testing.expectEqualStrings("nested.created_at", profile.sort_rejection_field.slice());
    // Replacing a decoded profile frees the previous string block, including
    // when the replacement's source strings alias the current owned block.
    try decoded.setOwnedSortProfile(profile);
    try std.testing.expectEqualStrings("ordered_scan", decoded.sort_profile.?.plan);
    var allocation_wire = try query.encodeQueryResponses(alloc, "docs", .{ .profile = true }, .{}, native);
    defer allocation_wire.deinit(alloc);
    // Arena spills must occur at the same allocation index on every run.
    try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, struct {
        fn decode(failing: std.mem.Allocator, bytes: []const u8) !void {
            var result = try @import("antfly_local_sources").api_local_query_contract.parseStorageKernelSearchResult(failing, bytes);
            defer result.deinit();
            try result.setOwnedSortProfile(result.sort_profile.?);
        }
    }.decode, .{allocation_wire.json});
}

test "storage and shard query contracts preserve search effort" {
    const alloc = std.testing.allocator;
    const contract = @import("antfly_local_sources").api_local_query_contract;
    const query = @import("antfly_local_sources").api_query_contract;
    // Start at the public request parser, as the benchmark adapter does.
    // Both the in-process storage boundary and shard forwarding re-encode it.
    for ([_]?f32{ null, 0, 0.35, 0.5, 1 }) |effort| {
        const public_wire = try std.json.Stringify.valueAlloc(alloc, .{
            .embeddings = .{ .vec = [_]f32{ 1, 0 } },
            .limit = @as(u32, 100),
            .fields = [_][]const u8{},
            .search_effort = effort,
        }, .{ .emit_null_optional_fields = false });
        defer alloc.free(public_wire);
        var original = try query.parsePublicQueryRequest(alloc, null, "docs", public_wire);
        defer original.deinit(alloc);
        try std.testing.expectEqual(effort, original.req.search_effort);
        inline for (.{ contract.encodeStorageKernelQueryRequest, contract.encodeQueryRequest }) |encode| {
            const wire = try encode(alloc, original.req);
            defer alloc.free(wire);
            var restored = try query.parseQueryRequest(alloc, null, "docs", wire);
            defer restored.deinit(alloc);
            try std.testing.expectEqual(effort, restored.req.search_effort);
            try std.testing.expectEqual(@as(u32, 100), restored.req.limit);
            try std.testing.expectEqual(@as(usize, 1), restored.req.dense_queries.len);
            if (effort == null) try std.testing.expect(std.mem.indexOf(u8, wire, "search_effort") == null);
        }
    }
}

test "storage query contract embedding numbers preserve relationship precision" {
    const alloc = std.testing.allocator;
    const query = @import("antfly_local_sources").api_query_contract;
    const body =
        \\{"embeddings":{"dense":[1,0.5,1e-3],"sparse":{"packed_indices":"AQAAAAUAAAA=","packed_values":"AAAAPwAAQD8=","k":4}},"indexes":["dense","sparse"],"limit":9,"graph_queries":{"walk":{"index":"g","traverse":{"start":{"keys":["Alice"]},"edge_filter":{"properties":[{"field":"/metadata/value","op":"eq","value":1.0000000000000001}]}}}}}
    ;
    var public = try query.parsePublicQueryRequest(alloc, null, "docs", body);
    defer public.deinit(alloc);
    try std.testing.expectEqualSlices(f32, &.{ 1, 0.5, 0.001 }, public.req.dense_queries[0].query.vector);
    try std.testing.expectEqualSlices(u32, &.{ 1, 5 }, public.req.sparse_queries[0].query.indices);
    try std.testing.expectEqual(@as(u32, 4), public.req.sparse_queries[0].query.k);
    try std.testing.expectEqualStrings("1.0000000000000001", public.req.graph_queries[0].query.params.edge_filter.properties[0].value_json);
    const contract = @import("antfly_local_sources").api_local_query_contract;
    const wire = try contract.encodeStorageKernelQueryRequest(alloc, public.req);
    defer alloc.free(wire);
    var internal = try query.parseQueryRequest(alloc, null, "docs", wire);
    defer internal.deinit(alloc);
    try std.testing.expectEqualSlices(f32, public.req.dense_queries[0].query.vector, internal.req.dense_queries[0].query.vector);
    try std.testing.expectEqual(@as(u32, 4), internal.req.sparse_queries[0].query.k);
    try std.testing.expectEqualStrings("1.0000000000000001", internal.req.graph_queries[0].query.params.edge_filter.properties[0].value_json);
    for ([_][]const u8{
        \\{"embeddings":{"s":{"indices":[-1],"values":[1]}}}
        ,
        \\{"embeddings":{"s":{"indices":[1],"values":[1],"k":4294967296}}}
        ,
        \\{"embeddings":{"d":[1e100]}}
        ,
        \\{"embeddings":{"d":"AACAfw=="}}
        ,
    }) |invalid| {
        try std.testing.expectError(error.InvalidQueryRequest, query.parsePublicQueryRequest(alloc, null, "docs", invalid));
    }
}

test "storage query contract preserves each vector candidate budget" {
    const alloc = std.testing.allocator;
    const contract = @import("antfly_local_sources").api_local_query_contract;
    const query = @import("antfly_local_sources").api_query_contract;
    const controls = @import("antfly_local_sources").storage_local_query_controls;
    const wire = try contract.encodeStorageKernelQueryRequest(alloc, .{
        .limit = 100,
        .dense_queries = &.{
            .{ .name = "a", .index_name = "a", .query = .{ .vector = &.{ 1, 0 }, .k = 3 } },
            .{ .name = "b", .index_name = "b", .query = .{ .vector = &.{ 0, 1 }, .k = 9 } },
        },
        .sparse_queries = &.{
            .{ .name = "s", .index_name = "s", .query = .{ .indices = &.{1}, .values = &.{1}, .k = 0 } },
        },
    });
    defer alloc.free(wire);
    var parsed = try query.parseQueryRequest(alloc, null, "docs", wire);
    defer parsed.deinit(alloc);
    controls.applyExecutionOptions(&parsed.req, .{ .enabled = 1 });
    try std.testing.expectEqual(@as(u32, 3), parsed.req.dense_queries[0].query.k);
    try std.testing.expectEqual(@as(u32, 9), parsed.req.dense_queries[1].query.k);
    try std.testing.expectEqual(@as(u32, 0), parsed.req.sparse_queries[0].query.k);
    try std.testing.expectEqual(@as(u32, 100), parsed.req.limit);
    const default_wire = try contract.encodeStorageKernelQueryRequest(alloc, .{
        .limit = 7,
        .dense_queries = &.{.{ .name = "a", .index_name = "a", .query = .{ .vector = &.{ 1, 0 }, .k = 7 } }},
    });
    defer alloc.free(default_wire);
    try std.testing.expect(std.mem.indexOf(u8, default_wire, "_embedding_limits") == null);
    // The extension is admitted only on internal query paths.
    try std.testing.expectError(error.InvalidQueryRequest, query.parsePublicQueryRequest(alloc, null, "docs", wire));

    const public_wire = "{\"embeddings\":{\"sparse_idx\":{\"indices\":[1,5],\"values\":[0.5,0.75],\"k\":4}},\"indexes\":[\"sparse_idx\"],\"limit\":9}";
    var original = try query.parsePublicQueryRequest(alloc, null, "docs", public_wire);
    defer original.deinit(alloc);
    const internal_wire = try contract.encodeStorageKernelQueryRequest(alloc, original.req);
    defer alloc.free(internal_wire);
    var restored = try query.parseQueryRequest(alloc, null, "docs", internal_wire);
    defer restored.deinit(alloc);
    try std.testing.expectEqual(@as(u32, 4), restored.req.sparse_queries[0].query.k);

    const legacy_wire = try contract.encodeStorageKernelQueryRequest(alloc, .{
        .index_name = "a",
        .dense = .{ .vector = &.{ 1, 0 }, .k = 7 },
        .limit = 100,
    });
    defer alloc.free(legacy_wire);
    var legacy = try query.parseQueryRequest(alloc, null, "docs", legacy_wire);
    defer legacy.deinit(alloc);
    try std.testing.expectEqual(@as(u32, 7), legacy.req.dense_queries[0].query.k);

    // Match by index, not iteration order, and reject malformed or unknown
    // budgets instead of silently reverting to the public result limit.
    const reordered = "{\"embeddings\":{\"a\":[1,0],\"b\":[0,1]},\"indexes\":[\"b\",\"a\"],\"_embedding_limits\":{\"a\":3,\"b\":9},\"limit\":100}";
    var order = try query.parseQueryRequest(alloc, null, "docs", reordered);
    defer order.deinit(alloc);
    try std.testing.expectEqualStrings("b", order.req.dense_queries[0].index_name);
    try std.testing.expectEqual(@as(u32, 9), order.req.dense_queries[0].query.k);
    try std.testing.expectEqual(@as(u32, 3), order.req.dense_queries[1].query.k);
    for ([_][]const u8{
        "{\"embeddings\":{\"a\":[1,0]},\"_embedding_limits\":{\"missing\":3}}",
        "{\"embeddings\":{\"a\":[1,0]},\"_embedding_limits\":{\"a\":-1}}",
        "{\"embeddings\":{\"a\":[1,0]},\"_embedding_limits\":{\"a\":4294967296}}",
    }) |invalid| {
        try std.testing.expectError(error.InvalidQueryRequest, query.parseQueryRequest(alloc, null, "docs", invalid));
    }
}

fn contextAllocationLifecycle(alloc: std.mem.Allocator) !void {
    const services = @import("kernel_runtime_services.zig");
    var bridge = services.memory.Allocator.fromStd(&alloc);
    // Keep executor creation outside the allocation sweep. std.Io.Threaded
    // reports thread admission failure as ConcurrencyUnavailable; this sweep
    // verifies the context's own fallible construction and unwind paths.
    var executor = services.executor.Borrow.init(&std.testing.io);
    var context = client.Context{};
    try context.ensureWithRuntime(.{ .allocator = &bridge, .io = &executor });
    defer context.deinit();
    try std.testing.expectEqual(@as(u64, 0), (try context.metrics()).lsm_cache_entry_count);
}

test "opaque context allocator failures release partial construction" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, contextAllocationLifecycle, .{});
}

test "opaque context rejects invalid runtime contracts before allocation" {
    const services = @import("kernel_runtime_services.zig");
    var context = client.Context{};
    try std.testing.expectError(error.InvalidAbiVersion, context.ensureWithRuntime(.{ .version = services.abi_version + 1 }));
    try std.testing.expect(context.handle == null);
    const alloc = std.testing.allocator;
    var bridge = services.memory.Allocator.fromStd(&alloc);
    bridge.version += 1;
    try std.testing.expectError(error.InvalidArgument, context.ensureWithRuntime(.{ .allocator = &bridge }));
    try std.testing.expect(context.handle == null);
}

test "opaque context stores use the borrowed VOPR filesystem and release handles" {
    const services = @import("kernel_runtime_services.zig");
    const alloc = std.testing.allocator;
    var simulator = try @import("vopr").vopr_io.VoprIo.init(.{
        .task_allocator = alloc,
        .file_allocator = alloc,
        .net_allocator = alloc,
        .process_allocator = alloc,
        .instrumentation_allocator = alloc,
    });
    defer simulator.deinit();
    const io = simulator.io();
    var borrow = services.executor.Borrow.init(&io);
    var allocator_bridge = services.memory.Allocator.fromStd(&alloc);
    {
        var context = client.Context{};
        try context.ensureWithRuntime(.{
            .context = .{ .auth_storage_path = .fromSlice("/vopr/linked-context/auth") },
            .allocator = &allocator_bridge,
            .io = &borrow,
        });
        defer context.deinit();
        var users = try context.systemStore(alloc, "system/auth-users");
        defer users.deinit();
        var write = try users.beginWrite();
        errdefer write.abort();
        try write.put("user", "value");
        try write.commit();
        var read = try users.beginRead();
        defer read.abort();
        try std.testing.expectEqualStrings("value", try read.get("user"));
        try std.testing.expect(try simulator.storageBytesUnderPrefix("/vopr/linked-context") > 0);
    }
    const resources = simulator.resourceSnapshot();
    try std.testing.expectEqual(@as(usize, 0), resources.open_file_handles);
    try std.testing.expectEqual(@as(usize, 0), resources.active_tasks);
}

test "opaque owner lookup and typed scans preserve metadata scope digest and row versions" {
    const alloc = std.testing.allocator;
    const contract = @import("antfly_local_sources").api_local_query_contract;
    const path = "/tmp/antfly-kernel-relational-lookup-scan";
    cleanup(path);
    defer cleanup(path);
    const schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","relational_indexes":[{"name":"count_id","keys":[{"column":"count","direction":"desc"},{"column":"id"}]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"string"},"count":{"type":"integer"},"payload":{"type":"json","nullable":true}},"additionalProperties":false}}}}
    ;
    var owner = try client.Owner.open(.{ .path = .fromSlice(path), .table_name = .fromSlice("rows"), .group_id = 7301, .has_identity_namespace = 1, .identity_table_id = 73, .identity_shard_id = 7301, .identity_range_id = 7301, .schema_json = .fromSlice(schema) });
    defer owner.deinit();
    const seed = try @import("antfly_local_sources").api_internal_batch.encodeOwnerBatchRequest(alloc, .{ .writes = &.{.{ .key = "r", .value = "{\"id\":\"a\",\"count\":9007199254740993,\"payload\":null}", .json_null_fields = &.{"payload"} }}, .sync_level = .write });
    defer alloc.free(seed);
    var applied = try owner.batchJson("rows", seed);
    applied.deinit();
    const full_request = try contract.encodeStorageKernelLookupRequest(alloc, "r", .{ .include_primary_digest = true });
    defer alloc.free(full_request);
    var full = try owner.lookupJson("rows", full_request);
    defer full.deinit();
    try std.testing.expect(full.expectedContentDigest() != null);
    try std.testing.expect(std.mem.indexOf(u8, full_request, "include_json_null_fields") == null);
    const typed_request = try contract.encodeStorageKernelLookupRequest(alloc, "r", .{ .include_primary_digest = true, .include_json_null_fields = true });
    defer alloc.free(typed_request);
    var typed_response = try owner.lookupJson("rows", typed_request);
    defer typed_response.deinit();
    var typed = try contract.StorageKernelTypedLookup.decode(alloc, typed_response.bytes());
    defer typed.deinit(alloc);
    try std.testing.expectEqualStrings(full.bytes(), typed.json);
    try std.testing.expectEqual(full.version(), typed_response.version());
    try std.testing.expectEqualSlices(u8, &full.expectedContentDigest().?, &typed_response.expectedContentDigest().?);
    try std.testing.expectEqual(@as(usize, 1), typed.json_null_fields.len);
    try std.testing.expectEqualStrings("payload", typed.json_null_fields[0]);
    try std.testing.expectError(error.InvalidResponse, contract.StorageKernelTypedLookup.decode(alloc, full.bytes()));
    try std.testing.expectError(error.InvalidResponse, contract.StorageKernelTypedLookup.decode(alloc, "{}"));
    try std.testing.expectError(error.InvalidArgument, owner.lookupJson("rows", "{\"key\":\"r\",\"unknown_typed_lookup_selector\":true}"));

    const projection_request = try contract.encodeStorageKernelLookupRequest(alloc, "r", .{ .include_primary_digest = true, .include_all_fields = false, .fields = &.{"id"} });
    defer alloc.free(projection_request);
    var projection = try owner.lookupJson("rows", projection_request);
    defer projection.deinit();
    try std.testing.expectEqual(full.version(), projection.version());
    try std.testing.expectEqualSlices(u8, &full.expectedContentDigest().?, &projection.expectedContentDigest().?);
    try std.testing.expect(std.mem.indexOf(u8, full.bytes(), "9007199254740993") != null);
    try std.testing.expect(std.mem.indexOf(u8, projection.bytes(), "count") == null);
    const wrong_scope = try contract.encodeStorageKernelLookupRequest(alloc, "r", .{ .restore_staging_scope = @splat(0xff) });
    defer alloc.free(wrong_scope);
    try std.testing.expectError(error.RestoreStagingScopeChanged, owner.lookupJson("rows", wrong_scope));
    const topology_request = try contract.encodeStorageKernelLookupRequest(alloc, "", .{ .relational_topology_json = "{\"mode\":\"identity\"}" });
    defer alloc.free(topology_request);
    var topology = try owner.lookupJson("rows", topology_request);
    defer topology.deinit();
    try std.testing.expectEqual(@as(u64, 0), topology.version());
    try std.testing.expect(topology.expectedContentDigest() == null);
    try std.testing.expect(std.mem.indexOf(u8, topology.bytes(), "catalog_digest") != null);
    const scan_request = try contract.encodeStorageKernelScanRequest(alloc, "", "", .{ .relational_query_json = "{\"schema_version\":1,\"fields\":[\"count\"]}", .include_documents = true, .limit = 4 });
    defer alloc.free(scan_request);
    var scanned = try owner.scanNdjson("rows", scan_request);
    defer scanned.deinit();
    var decoded = try std.json.parseFromSlice(std.json.Value, alloc, std.mem.trim(u8, scanned.bytes(), "\n"), .{ .parse_numbers = false });
    defer decoded.deinit();
    try std.testing.expectEqualStrings("1", decoded.value.object.get("schema_version").?.number_string);
    const expected_version = try std.fmt.allocPrint(alloc, "{d}", .{full.version()});
    defer alloc.free(expected_version);
    try std.testing.expectEqualStrings(expected_version, decoded.value.object.get("version").?.string);
    try std.testing.expectEqualStrings("9007199254740993", decoded.value.object.get("row").?.object.get("count").?.number_string);
    try std.testing.expect(decoded.value.object.get("row").?.object.get("id") == null);
    var second = try owner.batchJson("rows", "{\"inserts\":{\"s\":{\"id\":\"b\",\"count\":9007199254740992}},\"sync_level\":\"write\"}");
    second.deinit();
    const indexed_request = try contract.encodeStorageKernelScanRequest(alloc, "", "", .{
        .relational_query_json = "{\"schema_version\":1,\"index\":\"count_id\",\"fields\":[]}",
        .include_documents = true,
        .limit = 1,
    });
    defer alloc.free(indexed_request);
    const deadline = @import("antfly_platform").time.monotonicNs() + 15 * std.time.ns_per_s;
    var indexed = while (true) {
        break owner.scanNdjsonWithOptions("rows", indexed_request, .{ .execution_deadline_ns = deadline }) catch |err| switch (err) {
            error.RelationalIndexNotReady => {
                if (@import("antfly_platform").time.monotonicNs() >= deadline) return err;
                try std.testing.io.sleep(.fromMilliseconds(5), .awake);
                continue;
            },
            else => return err,
        };
    };
    defer indexed.deinit();
    var index_row = try std.json.parseFromSlice(std.json.Value, alloc, std.mem.trim(u8, indexed.bytes(), "\n"), .{});
    defer index_row.deinit();
    try std.testing.expectEqualStrings("r", index_row.value.object.get("_id").?.string);
    try std.testing.expectEqual(@as(usize, 0), index_row.value.object.get("row").?.object.count());
    const after = index_row.value.object.get("cursor").?.string;
    const resumed_query = try std.fmt.allocPrint(alloc, "{{\"schema_version\":1,\"index\":\"count_id\",\"fields\":[],\"after\":\"{s}\"}}", .{after});
    defer alloc.free(resumed_query);
    const resumed_request = try contract.encodeStorageKernelScanRequest(alloc, "", "", .{ .relational_query_json = resumed_query, .include_documents = true, .limit = 1 });
    defer alloc.free(resumed_request);
    var resumed = try owner.scanNdjson("rows", resumed_request);
    defer resumed.deinit();
    try std.testing.expect(std.mem.startsWith(u8, resumed.bytes(), "{\"_id\":\"s\""));
}

test "opaque WAL rejects custom simulation hooks even without a context pointer" {
    const Hooks = struct {
        fn now(_: ?*anyopaque) u64 {
            return 1;
        }
        fn sleep(_: ?*anyopaque, _: u64) void {}
        fn wait(_: ?*anyopaque, _: u64) !void {}
    };
    try std.testing.expectError(error.UnsupportedKernelWalOptions, wal_client.WAL.open("/unused", wal_client.WalOptions{ .clock = .{ .now_ns_fn = Hooks.now, .sleep_ns_fn = Hooks.sleep } }));
    try std.testing.expectError(error.UnsupportedKernelWalOptions, wal_client.WAL.open("/unused", TestWalOptions{ .commit_scheduler = .{ .wait_ns_fn = Hooks.wait } }));
}

test "opaque metadata secret collection preserves binary ciphertext across owner ABI" {
    const alloc = std.testing.allocator;
    const records = @import("antfly_local_sources").common_secret_record;
    const collections = @import("../common/secret_collection.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "keyring.json", .data = "{\"active\":\"test\",\"keys\":[{\"id\":\"test\",\"key\":\"1111111111111111111111111111111111111111111111111111111111111111\"}]}" });
    const keyring_path = try tmp.dir.realPathFileAlloc(std.testing.io, "keyring.json", alloc);
    defer alloc.free(keyring_path);
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(path);
    var keys = @import("antfly_local_sources").common_secret_keyring.Keyring{ .alloc = alloc, .io = std.testing.io, .path = keyring_path };
    const identity = records.Identity{ .scope = "scope", .key = "token", .revision = 1 };
    const envelope = try records.seal(alloc, std.testing.io, keys.provider(), identity, "\x00\xff\xfe\x01");
    defer alloc.free(envelope);
    var before = try collections.decode(alloc, "scope", null);
    defer before.deinit(alloc);
    const collection = try collections.replace(alloc, std.testing.io, "scope", before, "token", envelope);
    defer alloc.free(collection);
    // Transition tag 60 contains expected-revision (0) followed by AFSC.
    const transition = try alloc.alloc(u8, 6 + 4 + 8 + collection.len);
    defer alloc.free(transition);
    @memcpy(transition[0..6], "afmd1\x3c");
    std.mem.writeInt(u32, transition[6..10], @intCast(8 + collection.len), .little);
    std.mem.writeInt(u64, transition[10..18], 0, .little);
    @memcpy(transition[18..], collection);
    const committed = try @import("../raft/state_machine/mod.zig").encodeCommittedEntries(alloc, &.{.{ .term = 1, .index = 1, .entry_type = .normal, .data = transition }});
    defer alloc.free(committed);
    var store = try metadata_apply_client.RaftApplyStore.init(alloc, .{ .root_dir = path });
    defer store.deinit();
    try std.testing.expect((try store.getSecretCollection(alloc, 91, "scope")) == null);
    try store.snapshotBuilder().applyBatch(.{ .group_id = 91, .commit_index = 1, .entries_bytes = committed });
    const recovered = (try store.getSecretCollection(alloc, 91, "scope")).?;
    defer alloc.free(recovered);
    try std.testing.expectEqualSlices(u8, collection, recovered);
    var decoded = try collections.decode(alloc, "scope", recovered);
    defer decoded.deinit(alloc);
    var opened = try records.open(alloc, keys.provider(), identity, decoded.entries[0].envelope);
    defer opened.deinit(alloc);
    try std.testing.expectEqualSlices(u8, "\x00\xff\xfe\x01", opened.bytes);
}

fn z17RepeatArray(comptime array: anytype, comptime repetitions: usize) [array.len * repetitions]@TypeOf(array[0]) {
    var result: [array.len * repetitions]@TypeOf(array[0]) = undefined;
    for (0..repetitions) |i| @memcpy(result[i * array.len ..][0..array.len], &array);
    return result;
}

test "opaque metadata job projections retain binary checkpoints and authoritative quotas" {
    const a = std.testing.allocator;
    const group: u64 = 41;
    const jobs = @import("../metadata/job_state.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    var store = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = path, .no_sync = true });
    defer store.deinit();
    try std.testing.expect((try store.getJobState(a, group, "documents/missing")) == null);
    try std.testing.expectEqual(@as(u64, 0), try store.getJobOwnerCount(a, group, "alice"));
    const checkpoint = "\xff\x00\x80checkpoint";
    try store.applyStandaloneCommand(group, .{ .compare_and_set_job_state = .{ .key = "checkpoints/opaque", .expected_hash = "", .value = checkpoint } });
    const binary = (try store.getJobState(a, group, "checkpoints/opaque")).?;
    defer a.free(binary);
    const queued = "{\"owner\":\"alice\",\"state\":\"queued\"}";
    try store.applyStandaloneCommand(group, .{ .compare_and_set_job_state = .{ .key = "documents/native", .expected_hash = "", .value = queued } });
    try std.testing.expectEqual(@as(u64, 1), try store.getJobOwnerCount(a, group, "alice"));
    const page_bytes = try store.scanJobState(a, group, null);
    defer a.free(page_bytes);
    var page = try std.json.parseFromSlice(jobs.Page, a, page_bytes, .{ .allocate = .alloc_always });
    defer page.deinit();
    try std.testing.expectEqual(@as(usize, 1), page.value.rows.len);
    try std.testing.expectEqualStrings("documents/native", page.value.rows[0].key);
    try std.testing.expectEqualStrings(queued, page.value.rows[0].value);
    try std.testing.expectEqualSlices(u8, checkpoint, binary);
    const hash = jobs.digest(queued);
    const finished = "{\"owner\":\"alice\",\"state\":\"succeeded\"}";
    try store.applyStandaloneCommand(group, .{ .compare_and_set_job_state = .{ .key = "documents/native", .expected_hash = &hash, .value = finished } });
    try std.testing.expectEqual(@as(u64, 0), try store.getJobOwnerCount(a, group, "alice"));
    try std.testing.expectError(error.InvalidDocumentCheckpoint, store.getJobState(a, group, "../outside"));
    try std.testing.expectError(error.InvalidDocumentCheckpoint, store.scanJobState(a, group, "../outside"));
}

test "opaque metadata durable job state reads preserve group cursor and ownership" {
    // These identities are published on main, independent of SQL's appended
    // schema validation operations and private ABI version.
    try std.testing.expectEqual(@as(u32, 72), @backingInt(abi.MetadataProjectionKind.job_state));
    try std.testing.expectEqual(@as(u32, 73), @backingInt(abi.MetadataProjectionKind.job_state_scan));
    try std.testing.expectEqual(@as(u32, 74), @backingInt(abi.MetadataProjectionKind.job_owner_count));
    try std.testing.expectEqual(@as(u32, 838), @backingInt(abi.Status.unsupported_exact_sort));
    try std.testing.expectEqual(@as(u32, 839), @backingInt(abi.Status.invalid_document_checkpoint));
    try std.testing.expectEqual(@as(u32, 840), @backingInt(abi.Status.too_many_active_jobs));
    const a = std.testing.allocator;
    const contract = @import("../metadata/job_state.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    var store = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = path, .no_sync = true });
    defer store.deinit();
    const key = "documents/compiled-job-state";
    const value = "{\"owner\":\"compiled\",\"state\":\"queued\"}";
    var previous: abi.MetadataProjectionRequest = .{ .kind = .job_state };
    previous.version = abi.abi_version - 1;
    var rejected: abi.OwnedBytes = .{};
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_metadata_apply_store_projection(null, &previous, &rejected));
    try std.testing.expectEqual(@as(u64, 0), rejected.len);
    try std.testing.expect((try store.getJobState(a, 41, key)) == null);
    try std.testing.expectEqual(@as(u64, 0), try store.getJobOwnerCount(a, 41, "compiled"));
    try store.applyStandaloneCommand(41, .{ .compare_and_set_job_state = .{ .key = key, .expected_hash = "", .value = value } });
    {
        const found = (try store.getJobState(a, 41, key)).?;
        defer a.free(found);
        try std.testing.expectEqualStrings(value, found);
        try std.testing.expectEqual(@as(u64, 1), try store.getJobOwnerCount(a, 41, "compiled"));
        try std.testing.expectEqual(@as(u64, 0), try store.getJobOwnerCount(a, 42, "compiled"));
        try std.testing.expectEqual(@as(u64, 0), try store.getJobOwnerCount(a, 41, "other"));
        try std.testing.expect((try store.getJobState(a, 42, key)) == null);
        const bytes = try store.scanJobState(a, 41, null);
        defer a.free(bytes);
        const page = try std.json.parseFromSlice(contract.Page, a, bytes, .{});
        defer page.deinit();
        try std.testing.expectEqual(@as(usize, 1), page.value.rows.len);
        try std.testing.expectEqualStrings(key, page.value.rows[0].key);
        try std.testing.expectEqualStrings(value, page.value.rows[0].value);
        const rest_bytes = try store.scanJobState(a, 41, "0:0000000000000000:" ++ key);
        defer a.free(rest_bytes);
        const rest = try std.json.parseFromSlice(contract.Page, a, rest_bytes, .{});
        defer rest.deinit();
        try std.testing.expectEqual(@as(usize, 0), rest.value.rows.len);
        try std.testing.expectError(error.InvalidDocumentCheckpoint, store.scanJobState(a, 41, ""));
    }
    store.deinit();
    store = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = path, .no_sync = true });
    const recovered = (try store.getJobState(a, 41, key)).?;
    defer a.free(recovered);
    try std.testing.expectEqualStrings(value, recovered);
}

test "metadata durable job facade preserves state owner counts and bounded scan envelopes" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(root);
    var store = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = root, .no_sync = true });
    defer store.deinit();
    try std.testing.expect((try store.getJobState(a, 41, "documents/example")) == null);
    try std.testing.expectEqual(@as(u64, 0), try store.getJobOwnerCount(a, 41, "alice"));
    const queued = "{\"owner\":\"alice\",\"state\":\"queued\"}";
    try store.applyStandaloneCommand(41, .{ .compare_and_set_job_state = .{ .key = "documents/example", .expected_hash = "", .value = queued } });
    const value = (try store.getJobState(a, 41, "documents/example")).?;
    defer a.free(value);
    try std.testing.expectEqualStrings(queued, value);
    try std.testing.expectEqual(@as(u64, 1), try store.getJobOwnerCount(a, 41, "alice"));
    const encoded = try store.scanJobState(a, 41, null);
    defer a.free(encoded);
    const page = try std.json.parseFromSlice(@import("../metadata/job_state.zig").Page, a, encoded, .{});
    defer page.deinit();
    try std.testing.expectEqual(@as(usize, 1), page.value.rows.len);
    try std.testing.expectEqualStrings("documents/example", page.value.rows[0].key);
    try std.testing.expectEqualStrings(queued, page.value.rows[0].value);
    try std.testing.expectError(error.InvalidDocumentCheckpoint, store.scanJobState(a, 41, "../bad"));
    const limit = @import("../metadata/job_state.zig").max_active_per_owner;
    for (1..limit) |i| {
        const key = try std.fmt.allocPrint(a, "documents/example-{d}", .{i});
        defer a.free(key);
        try store.applyStandaloneCommand(41, .{ .compare_and_set_job_state = .{ .key = key, .expected_hash = "", .value = queued } });
    }
    try std.testing.expectEqual(limit, try store.getJobOwnerCount(a, 41, "alice"));
    // Raft apply rejects quota conflicts as deterministic no-ops; the service
    // reports TooManyActiveJobs before proposal using this owner-count read.
    try store.applyStandaloneCommand(41, .{ .compare_and_set_job_state = .{ .key = "documents/over-quota", .expected_hash = "", .value = queued } });
    try std.testing.expect((try store.getJobState(a, 41, "documents/over-quota")) == null);
    try std.testing.expectEqual(limit, try store.getJobOwnerCount(a, 41, "alice"));
    try std.testing.expectError(error.TooManyActiveJobs, error_identity.statusToError(error_identity.statusFromError(error.TooManyActiveJobs)));
}

test "opaque volatile owner failed durable close retains acknowledged typed rows and retries before clean proof" {
    const services = @import("kernel_runtime_services.zig");
    const persistence = @import("antfly_local_sources").common_topology_records.RelationPersistence;
    const Fault = struct {
        var armed: std.atomic.Value(bool) = .init(false);
        var failures: std.atomic.Value(u32) = .init(0);
        fn createFile(userdata: ?*anyopaque, dir: std.Io.Dir, path: []const u8, options: std.Io.Dir.CreateFileOptions) std.Io.File.OpenError!std.Io.File {
            if (armed.load(.acquire)) {
                _ = failures.fetchAdd(1, .monotonic);
                return error.NoSpaceLeft;
            }
            return std.testing.io.vtable.dirCreateFile(userdata, dir, path, options);
        }
    };
    Fault.armed.store(false, .release);
    Fault.failures.store(0, .release);
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const parent = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(parent);
    const path = try std.fmt.allocPrint(a, "{s}/volatile", .{parent});
    defer a.free(path);
    var io_vtable = std.testing.io.vtable.*;
    io_vtable.dirCreateFile = Fault.createFile;
    var io = std.testing.io;
    io.vtable = &io_vtable;
    const borrow = services.executor.Borrow.init(&io);
    var context: client.Context = .{};
    try std.testing.expectEqual(abi.Status.ok, services.antfly_storage_context_create_with_runtime(&.{ .io = &borrow }, &context.handle));
    defer context.deinit();
    const instance = (try context.metrics()).execution_instance;
    const descriptor: persistence.Descriptor = .{ .kind = .unlogged, .owner_node_id = 9, .owner_store_id = 11, .generation_instance = instance, .data_generation = 1 };
    const host: persistence.Context = .{ .node_id = 9, .store_id = 11, .execution_instance = instance, .generation_instance = instance, .data_generation = 1 };
    const descriptor_json = try std.json.Stringify.valueAlloc(a, descriptor, .{});
    defer a.free(descriptor_json);
    const host_json = try std.json.Stringify.valueAlloc(a, host, .{});
    defer a.free(host_json);
    const boot_json = try std.json.Stringify.valueAlloc(a, persistence.Boot{ .instance = instance, .unclean_restart = false }, .{});
    defer a.free(boot_json);
    const request: abi.OpenRequest = .{
        .context = context.handle,
        .path = .fromSlice(path),
        .table_name = .fromSlice("rows"),
        .group_id = 72,
        .has_identity_namespace = 1,
        .identity_table_id = 7,
        .identity_shard_id = 172,
        .identity_range_id = 272,
        .online_source_authority = 2,
        .sql_persistence_json = .fromSlice(descriptor_json),
        .sql_persistence_context_json = .fromSlice(host_json),
        .persistence_boot_json = .fromSlice(boot_json),
        .schema_json = .fromSlice(
            \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"status":{"type":"string"}},"additionalProperties":false}}}}
        ),
        .indexes_json = .fromSlice("{}"),
    };
    var owner = try client.Owner.open(request);
    var owner_live = true;
    defer {
        Fault.armed.store(false, .release);
        if (owner_live) owner.deinit();
    }
    var written = try owner.batchJson("rows", "{\"inserts\":{\"row:one\":{\"id\":1,\"status\":\"acknowledged\"}},\"sync_level\":\"write\"}");
    defer written.deinit();
    try std.testing.expect(std.mem.indexOf(u8, written.bytes(), "\"inserted\":1") != null);
    const original_handle = owner.handle;
    Fault.armed.store(true, .release);
    try std.testing.expectError(error.NoSpaceLeft, owner.deinitFallible());
    try std.testing.expect(Fault.failures.load(.acquire) > 0);
    try std.testing.expectEqual(original_handle, owner.handle);
    const retained = try context.relationLifetime(.observe, instance);
    try std.testing.expectEqual(@as(u64, 1), retained.live_owners);
    try std.testing.expect(std.mem.allEqual(u8, &retained.clean_digest, 0));
    Fault.armed.store(false, .release);
    try owner.deinitFallible();
    owner_live = false;
    owner = try client.Owner.open(request);
    owner_live = true;
    var row = try owner.lookupJson("rows", "{\"key\":\"row:one\"}");
    defer row.deinit();
    try std.testing.expect(std.mem.indexOf(u8, row.bytes(), "acknowledged") != null);
    try owner.deinitFallible();
    owner_live = false;
    const clean = try context.relationLifetime(.begin_drain, instance);
    try std.testing.expectEqual(@as(u64, 0), clean.live_owners);
    try std.testing.expectEqual(@as(u64, 0), clean.opening_owners);
    try std.testing.expectEqual(@as(u64, 0), clean.failed_closes);
    try std.testing.expect(!std.mem.allEqual(u8, &clean.clean_digest, 0));
}

test "opaque volatile owner clean adoption preserves prepared decisions and rows and rejects data operations on recovery handles" {
    const P = @import("antfly_local_sources").common_topology_records.RelationPersistence;
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const parent = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(parent);
    const path = try std.fmt.allocPrint(a, "{s}/adoption", .{parent});
    defer a.free(path);
    const txn_id: [16]u8 = .{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15 };
    const txn_hex = "000102030405060708090a0b0c0d0e0f";
    const participant = "table2:00000004:rows:172";
    const now = @import("antfly_platform").time.realtimeNs();
    const external_owner: @import("antfly_local_sources").storage_transactions.ExternalDecisionOwner = .{
        .metadata_incarnation = @splat('a'),
        .operation_id = @splat(1),
        .admission_digest = @splat(2),
        .expires_at_unix_ns = now + std.time.ns_per_min,
    };
    var previous: P.Descriptor = undefined;
    var previous_binding: P.NativeBinding = undefined;
    {
        var context: client.Context = .{};
        try context.ensure();
        defer context.deinit();
        const instance = (try context.metrics()).execution_instance;
        previous = .{ .kind = .unlogged, .owner_node_id = 9, .owner_store_id = 11, .generation_instance = instance, .data_generation = 1 };
        const host: P.Context = .{ .node_id = 9, .store_id = 11, .execution_instance = instance, .generation_instance = instance, .data_generation = 1 };
        const descriptor_json = try std.json.Stringify.valueAlloc(a, previous, .{});
        defer a.free(descriptor_json);
        const host_json = try std.json.Stringify.valueAlloc(a, host, .{});
        defer a.free(host_json);
        const boot_json = try std.json.Stringify.valueAlloc(a, P.Boot{ .instance = instance, .unclean_restart = false }, .{});
        defer a.free(boot_json);
        var owner = try client.Owner.open(.{
            .context = context.handle,
            .path = .fromSlice(path),
            .table_name = .fromSlice("rows"),
            .group_id = 172,
            .has_identity_namespace = 1,
            .identity_table_id = 7,
            .identity_shard_id = 172,
            .identity_range_id = 272,
            .online_source_authority = 2,
            .sql_persistence_json = .fromSlice(descriptor_json),
            .sql_persistence_context_json = .fromSlice(host_json),
            .persistence_boot_json = .fromSlice(boot_json),
            .schema_json = .fromSlice("{\"version\":1,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\"}},\"additionalProperties\":false}}}}"),
        });
        var live = true;
        defer if (live) owner.deinit();
        var written = try owner.batchJson("rows", "{\"inserts\":{\"a\":{\"id\":17}},\"sync_level\":\"write\"}");
        written.deinit();
        // Exercise the real native participant dispatcher, not the live
        // row-batch entry point. Native votes carry an immutable decision owner.
        {
            const json = try std.json.Stringify.valueAlloc(a, .{ ._transaction = .{
                .phase = "external_begin_v1",
                .txn_id = txn_hex,
                .begin_timestamp = now,
                .created_at_ns = now,
                .topology_epoch = @as(u64, 7),
                .retain_terminal = true,
                .participants = &.{participant},
                .external_decision_owner = external_owner,
            }, .sync_level = "write" }, .{});
            defer a.free(json);
            var control = try owner.replicatedBatchJson("rows", json);
            defer control.deinit();
        }
        try std.testing.expectEqual(abi.TxnStatus.pending, try owner.externalTransactionStatus("rows", txn_id, external_owner));
        var wrong_owner = external_owner;
        wrong_owner.operation_id[0] ^= 1;
        try std.testing.expectError(error.ExternalTransactionDecisionChanged, owner.externalTransactionStatus("rows", txn_id, wrong_owner));
        var missing = txn_id;
        missing[0] ^= 1;
        try std.testing.expectError(error.TxnNotFound, owner.externalTransactionStatus("rows", missing, external_owner));
        {
            const json = try std.json.Stringify.valueAlloc(a, .{ .inserts = .{ .b = .{ .id = @as(i64, 18) } }, ._transaction = .{
                .phase = "external_prepare_v1",
                .txn_id = txn_hex,
                .topology_epoch = @as(u64, 7),
                .external_decision_owner = external_owner,
                .external_activation = false,
            }, .sync_level = "write" }, .{});
            defer a.free(json);
            var control = try owner.replicatedBatchJson("rows", json);
            defer control.deinit();
        }
        previous_binding = try owner.nativeRelationBinding(a, "rows");
        try owner.deinitFallible();
        live = false;
        const clean = try context.relationLifetime(.begin_drain, instance);
        try std.testing.expect(!std.mem.allEqual(u8, &clean.clean_digest, 0));
    }
    var context: client.Context = .{};
    try context.ensure();
    defer context.deinit();
    const instance = (try context.metrics()).execution_instance;
    try std.testing.expect(!std.mem.eql(u8, &instance, &previous.generation_instance));
    const next = previous;
    const host: P.Context = .{ .node_id = 9, .store_id = 11, .execution_instance = instance, .generation_instance = previous.generation_instance, .data_generation = 1 };
    const descriptor_json = try std.json.Stringify.valueAlloc(a, next, .{});
    defer a.free(descriptor_json);
    const host_json = try std.json.Stringify.valueAlloc(a, host, .{});
    defer a.free(host_json);
    const recovery_boot: P.Boot = .{ .instance = instance, .unclean_restart = false, .adoption = .{ .before = previous, .metadata_group_id = 1, .boot_generation = 2, .table_id = 7, .shard_id = 172, .range_id = 272, .physical_root_incarnation = previous_binding.physical_root_incarnation } };
    const boot_json = try std.json.Stringify.valueAlloc(a, recovery_boot, .{});
    defer a.free(boot_json);
    var request: abi.OpenRequest = .{
        .context = context.handle,
        .path = .fromSlice(path),
        .table_name = .fromSlice("rows"),
        .group_id = 172,
        .has_identity_namespace = 1,
        .identity_table_id = 7,
        .identity_shard_id = 172,
        .identity_range_id = 272,
        .online_source_authority = 2,
        .sql_persistence_json = .fromSlice(descriptor_json),
        .sql_persistence_context_json = .fromSlice(host_json),
        .persistence_boot_json = .fromSlice(boot_json),
        .catalog_mode = .lifetime_recovery,
    };
    var owner = try client.Owner.open(request);
    var live = true;
    defer if (live) owner.deinit();
    const adopted = try owner.nativeRelationBinding(a, "rows");
    try std.testing.expect(adopted.descriptor.eql(next));
    try std.testing.expectEqual(previous_binding.physical_root_incarnation, adopted.physical_root_incarnation);
    try std.testing.expectEqual(previous_binding.schema_version, adopted.schema_version);
    try std.testing.expectEqual(previous_binding.catalog_generation, adopted.catalog_generation);
    try std.testing.expectError(error.InvalidArgument, owner.lookupJson("rows", "{\"key\":\"a\"}"));
    try std.testing.expectError(error.InvalidArgument, owner.batchJson("rows", "{\"inserts\":{\"b\":{\"id\":18}}}"));
    try std.testing.expectError(error.InvalidArgument, owner.configure("rows", "", "{}"));
    try std.testing.expectError(error.InvalidArgument, owner.maintenance("rows", .inspect));
    try std.testing.expectError(error.InvalidArgument, owner.captureNativeRaftSnapshot(172, 0));
    var hidden_response: abi.OwnedBytes = .{};
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_owner_hidden_restore_json(owner.handle, &.{ .operation = .read_bootstrap, .table_id = 7 }, &hidden_response));
    try std.testing.expectEqual(@as(u64, 0), hidden_response.len);
    try owner.deinitFallible();
    live = false;
    // Exact control retry observes the durable postimage without advancing it.
    owner = try client.Owner.open(request);
    live = true;
    try std.testing.expectEqual(adopted.catalog_generation, (try owner.nativeRelationBinding(a, "rows")).catalog_generation);
    try owner.deinitFallible();
    live = false;
    const ready_boot_json = try std.json.Stringify.valueAlloc(a, P.Boot{ .instance = instance, .unclean_restart = false, .initialized = adopted }, .{});
    defer a.free(ready_boot_json);
    request.catalog_mode = .descriptor;
    request.persistence_boot_json = .fromSlice(ready_boot_json);
    owner = try client.Owner.open(request);
    live = true;
    try std.testing.expectEqual(abi.TxnStatus.pending, try owner.externalTransactionStatus("rows", txn_id, external_owner));
    {
        const json = try std.json.Stringify.valueAlloc(a, .{ ._transaction = .{
            .phase = "external_prepare_v1",
            .txn_id = txn_hex,
            .topology_epoch = @as(u64, 7),
            .external_decision_owner = external_owner,
            .external_activation = true,
        }, .sync_level = "write" }, .{});
        defer a.free(json);
        var control = try owner.replicatedBatchJson("rows", json);
        defer control.deinit();
    }
    {
        const json = try std.json.Stringify.valueAlloc(a, .{ ._transaction = .{
            .phase = "external_resolve_v1",
            .txn_id = txn_hex,
            .status = "committed",
            .commit_version = now + 2,
            .external_decision_owner = external_owner,
        }, .sync_level = "write" }, .{});
        defer a.free(json);
        var control = try owner.replicatedBatchJson("rows", json);
        defer control.deinit();
    }
    try std.testing.expectEqual(abi.TxnStatus.committed, try owner.externalTransactionStatus("rows", txn_id, external_owner));
    {
        const json = try std.json.Stringify.valueAlloc(a, .{ ._transaction = .{
            .phase = "external_acknowledge_v1",
            .txn_id = txn_hex,
            .participant = participant,
            .external_decision_owner = external_owner,
        }, .sync_level = "write" }, .{});
        defer a.free(json);
        var control = try owner.replicatedBatchJson("rows", json);
        defer control.deinit();
    }
    var row = try owner.lookupJson("rows", "{\"key\":\"a\"}");
    defer row.deinit();
    try std.testing.expect(std.mem.indexOf(u8, row.bytes(), "17") != null);
    var committed = try owner.lookupJson("rows", "{\"key\":\"b\"}");
    defer committed.deinit();
    try std.testing.expect(std.mem.indexOf(u8, committed.bytes(), "18") != null);
    try owner.deinitFallible();
    live = false;
}

test "opaque native private SQL lock observations require actual frozen participant owner and physical image" {
    const local = @import("antfly_local_sources");
    const P = local.common_topology_records.RelationPersistence;
    const locks = local.storage_pessimistic_lock_control;
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const parent = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(parent);
    const path = try std.fmt.allocPrint(a, "{s}/native-private-lock", .{parent});
    defer a.free(path);
    var context: client.Context = .{};
    try context.ensure();
    defer context.deinit();
    const instance = (try context.metrics()).execution_instance;
    const descriptor: P.Descriptor = .{ .kind = .unlogged, .owner_node_id = 9, .owner_store_id = 11, .generation_instance = instance, .data_generation = 1 };
    const descriptor_json = try std.json.Stringify.valueAlloc(a, descriptor, .{});
    defer a.free(descriptor_json);
    const host_json = try std.json.Stringify.valueAlloc(a, P.Context{ .node_id = 9, .store_id = 11, .execution_instance = instance, .generation_instance = instance, .data_generation = 1 }, .{});
    defer a.free(host_json);
    const boot_json = try std.json.Stringify.valueAlloc(a, P.Boot{ .instance = instance, .unclean_restart = false }, .{});
    defer a.free(boot_json);
    const open: abi.OpenRequest = .{ .context = context.handle, .path = .fromSlice(path), .table_name = .fromSlice("rows"), .group_id = 72, .has_identity_namespace = 1, .identity_table_id = 7, .identity_shard_id = 172, .identity_range_id = 272, .online_source_authority = 2, .schema_json = .fromSlice("{\"version\":1,\"storage_mode\":\"document\"}"), .sql_persistence_json = .fromSlice(descriptor_json), .sql_persistence_context_json = .fromSlice(host_json), .persistence_boot_json = .fromSlice(boot_json) };
    var owner = try client.Owner.open(open);
    var owner_live = true;
    defer if (owner_live) owner.deinit();
    const binding = try owner.nativeRelationBinding(a, "rows");
    const txn: [16]u8 = @splat(9);
    const txn_hex = std.fmt.bytesToHex(txn, .lower);
    const now = @import("antfly_platform").time.realtimeNs();
    const now_ms: u64 = @intCast(@divFloor(now, std.time.ns_per_ms));
    const external_owner: local.storage_transactions.ExternalDecisionOwner = .{ .metadata_incarnation = @splat('a'), .operation_id = @splat(14), .admission_digest = @splat(15), .expires_at_unix_ns = now + std.time.ns_per_min };
    var realm: [16]u8 = undefined;
    _ = try std.fmt.hexToBytes(&realm, &external_owner.metadata_incarnation);
    const admission: @FieldType(locks.Query, "admission") = .{
        .purpose = .resolution,
        .binding = .{ .namespace = .{ .home = .data, .group = 72, .incarnation = realm }, .identity = .{ .table_id = 7, .shard_id = 172, .range_id = 272 } },
        .source = .{ .group = 1, .lease = .{ .backend = .{ .incarnation = realm, .id = @splat(2), .fence = 1 }, .database = 4, .node = 9, .principal = @splat(6), .expires_at_ms = now_ms + 60_000 }, .connection = @splat('a'), .nonce = @splat(8), .standalone = false },
        .transaction = txn,
        .generation = 1,
        .parent_command = .{ .sequence = 1, .nonce = @splat(10), .executor = @splat(11) },
        .serial = 1,
    };
    const control: locks.NativeControl = .{
        .route = .{ .metadata_group_id = 1, .metadata_incarnation = external_owner.metadata_incarnation, .catalog_revision = 2, .table_id = 7, .topology_epoch = 7, .route = .{ .group_id = 72, .range_id = 272, .identity_namespace = .{ .table_id = 7, .shard_id = 172, .range_id = 272 }, .execution = .{ .native_local = descriptor } }, .native_participant = try P.PhysicalPin.fromBinding(binding) },
        .owner = external_owner,
        .decision = .{ .operation = external_owner.operation_id, .admission = external_owner.admission_digest },
    };
    // The private storage command receives the accepting metadata projection;
    // this fixture qualifies native application, not metadata authorization.
    var execution = admission;
    execution.purpose = .execution;
    var slots: [64]u64 = @splat(0);
    slots[0] = execution.generation;
    const checked: locks.Checked = .{
        .source = .{ .registration = execution.source, .data = .{ .next_generation = 2, .slots = slots, .open = 1 }, .command = execution.parent_command, .transaction = .{ .id = txn } },
        .participant = .{ .spec = .{ .table_name = "rows", .route = control.route, .schema_version = binding.schema_version }, .admission = execution },
        .admitted_at_ms = now_ms,
    };
    try checked.requireExecuting(execution);
    try qualifyNativeAbsentAbort(&owner, &owner_live, open, admission, control, checked, now, now_ms);
    const commands = [_]locks.Command{
        .{ .admission = execution, .checked = checked, .operation = .begin },
        .{ .admission = execution, .checked = checked, .operation = .{ .acquire = .{ .backend = (try execution.registration()).lease.backend, .sequence = 1, .nonce = @splat(12), .action = .{ .try_acquire = .{ .resource = try execution.binding.table(), .mode = .{ .table = .access_share }, .scope = .{ .transaction = .{ .id = txn, .subtransaction = 0 } } } } } } },
    };
    for (commands) |command| {
        // Use the production private-control envelope, including its
        // sql_lock_v1 checkpoint discriminator and native live dispatcher.
        const raw_command = try local.api_internal_batch.encodeOwnerBatchRequest(a, .{ .sql_lock = command, .sync_level = .write });
        defer a.free(raw_command);
        var applied = try owner.batchJson("rows", raw_command);
        applied.deinit();
    }
    {
        const raw = try std.json.Stringify.valueAlloc(a, locks.Query{ .admission = execution }, .{});
        defer a.free(raw);
        const body = try local.api_local_query_contract.encodeStorageKernelLookupRequest(a, "", .{ .sql_lock_query_json = raw });
        defer a.free(body);
        var observed = try owner.lookupJson("rows", body);
        defer observed.deinit();
        var state = try std.json.parseFromSlice(locks.Snapshot, a, observed.bytes(), .{});
        defer state.deinit();
        try std.testing.expect(state.value.scope != null and state.value.owner != null and state.value.frozen == null);
    }
    const participant = "table2:00000004:rows:72";
    const begin = try std.json.Stringify.valueAlloc(a, .{ ._transaction = .{ .phase = "external_begin_v1", .txn_id = &txn_hex, .begin_timestamp = now, .created_at_ns = now, .topology_epoch = @as(u64, 7), .retain_terminal = true, .participants = &.{participant}, .external_decision_owner = external_owner, .sql_locks = .{ .admission = admission, .decision = control.decision } }, .sync_level = "write" }, .{});
    defer a.free(begin);
    var begun = try owner.replicatedBatchJson("rows", begin);
    begun.deinit();
    for (0..7) |scenario| {
        var query: locks.Query = .{ .admission = admission, .native_control = control };
        if (scenario == 1) {
            query.native_control.?.owner.operation_id[0] ^= 1;
            query.native_control.?.decision.operation = query.native_control.?.owner.operation_id;
        } else if (scenario == 2) {
            query.native_control.?.route.native_participant.?.physical_root_incarnation ^= 1;
        } else if (scenario == 3) {
            query.admission.source.lease.backend.id[0] ^= 1;
        } else if (scenario == 4) query.admission.transaction[0] ^= 1 else if (scenario == 5) {
            query.admission.binding.namespace.group = 73;
            query.native_control.?.route.route.group_id = 73;
        } else if (scenario == 6) query.native_control = null;
        const raw = try std.json.Stringify.valueAlloc(a, query, .{});
        defer a.free(raw);
        const body = try local.api_local_query_contract.encodeStorageKernelLookupRequest(a, "", .{ .sql_lock_query_json = raw });
        defer a.free(body);
        if (scenario == 0) {
            var observed = try owner.lookupJson("rows", body);
            defer observed.deinit();
            var snapshot = try std.json.parseFromSlice(locks.Snapshot, a, observed.bytes(), .{});
            defer snapshot.deinit();
            const sealed = snapshot.value.frozen orelse return error.MissingNativeLockRef;
            try std.testing.expect(std.meta.eql(sealed.ref.admission, admission));
            try std.testing.expect(std.meta.eql(sealed.ref.decision, control.decision));
        } else try std.testing.expectError(if (scenario == 4) error.TxnNotFound else if (scenario == 5) error.IdentityNamespaceMismatch else error.ExternalTransactionDecisionChanged, owner.lookupJson("rows", body));
    }
    try std.testing.expectError(error.SqlRelationRecoveryIncomplete, owner.deinitFallible());
}

/// Uses the actual native dispatcher/LSM/ACK/GC paths. Checked here models the
/// accepting metadata projection, as in the surrounding physical-owner fixture;
/// production authorization is qualified by the mounted SQL rollback campaign.
fn qualifyNativeAbsentAbort(owner: *client.Owner, owner_live: *bool, open: abi.OpenRequest, original: @FieldType(@import("antfly_local_sources").storage_pessimistic_lock_control.Query, "admission"), original_control: @import("antfly_local_sources").storage_pessimistic_lock_control.NativeControl, original_checked: @import("antfly_local_sources").storage_pessimistic_lock_control.Checked, now: u64, now_ms: u64) !void {
    const local = @import("antfly_local_sources");
    const locks = local.storage_pessimistic_lock_control;
    const a = std.testing.allocator;
    var execution = original;
    execution.purpose = .execution;
    execution.transaction = @splat(33);
    execution.source.lease.backend.id = @splat(34);
    execution.source.lease.expires_at_ms = now_ms - 1;
    var checked = original_checked;
    checked.admitted_at_ms = now_ms - 2;
    checked.source.registration = execution.source;
    checked.source.transaction.?.id = execution.transaction;
    checked.participant.admission = execution;
    try checked.requireExecuting(execution);
    var admission = execution;
    admission.purpose = .resolution;
    admission.serial += 1;
    var control = original_control;
    control.owner.operation_id = @splat(35);
    control.owner.admission_digest = @splat(36);
    control.owner.expires_at_unix_ns = now - 1;
    control.decision = .{ .operation = control.owner.operation_id, .admission = control.owner.admission_digest };
    const txn_hex = std.fmt.bytesToHex(admission.transaction, .lower);
    const participant = try local.api_local_transaction_contract.participantIdForGroupScoped(a, "rows", open.group_id, null, null);
    defer a.free(participant);
    const missing_commit = try std.json.Stringify.valueAlloc(a, .{ ._transaction = .{ .phase = "external_resolve_v1", .txn_id = &txn_hex, .status = "committed", .commit_version = now, .external_decision_owner = control.owner }, .sync_level = "write" }, .{});
    defer a.free(missing_commit);
    try std.testing.expectError(error.TxnNotFound, owner.replicatedBatchJson("rows", missing_commit));
    const abort = try std.json.Stringify.valueAlloc(a, .{ ._transaction = .{ .phase = "external_resolve_v1", .txn_id = &txn_hex, .status = "aborted", .commit_version = now, .external_decision_owner = control.owner }, .sync_level = "write" }, .{});
    defer a.free(abort);
    var aborted = try owner.replicatedBatchJson("rows", abort);
    aborted.deinit();
    try std.testing.expectEqual(abi.TxnStatus.aborted, try owner.externalTransactionStatus("rows", admission.transaction, control.owner));
    // The typed private retained-state request uses the actual owner group72,
    // never its physical namespace shard172, and preserves the real roster.
    const pin = control.route.native_participant.?;
    var retained_state = try owner.externalTransactionRetention(a, "rows", open.group_id, admission.transaction, control.owner, pin);
    defer retained_state.deinit();
    try std.testing.expect(retained_state.status == .aborted and !retained_state.coordinator and retained_state.intents_resolved);
    try std.testing.expectEqual(@as(usize, 1), retained_state.participants.value.len);
    try std.testing.expectEqualStrings(participant, retained_state.participants.value[0]);
    try std.testing.expect(open.group_id != pin.shard_id);
    try std.testing.expectError(error.ExternalTransactionDecisionChanged, owner.externalTransactionRetention(a, "rows", pin.shard_id, admission.transaction, control.owner, pin));
    const query: locks.Query = .{ .admission = admission, .native_control = control };
    const raw_query = try std.json.Stringify.valueAlloc(a, query, .{});
    defer a.free(raw_query);
    const lookup = try local.api_local_query_contract.encodeStorageKernelLookupRequest(a, "", .{ .sql_lock_query_json = raw_query });
    defer a.free(lookup);
    // The real abort decision alone does not relax sealed observation.
    try std.testing.expectError(error.ExternalTransactionDecisionChanged, owner.lookupJson("rows", lookup));
    const cleanup_json = try std.json.Stringify.valueAlloc(a, .{ ._transaction = .{ .phase = "cleanup", .txn_id = &txn_hex, .cutoff_timestamp = now, .retained_cutoff_timestamp = now }, .sync_level = "write" }, .{});
    defer a.free(cleanup_json);
    var retained = try owner.replicatedBatchJson("rows", cleanup_json);
    retained.deinit();
    // Losing the resolve reply must retain the genuine native owner even when
    // the named decision is later than the original admission expiry.
    try std.testing.expectEqual(abi.TxnStatus.aborted, try owner.externalTransactionStatus("rows", admission.transaction, control.owner));
    const resolve: locks.Command = .{ .admission = admission, .native_control = control, .operation = .{ .resolve = control.decision } };
    // Omitting the envelope must not fall through the ordinary Raft dialect
    // and adopt an ABORT without the actual native Owner/Pin check.
    for ([_]locks.Command.Operation{ .{ .prepare = control.decision }, .{ .resolve = control.decision } }) |operation| {
        var missing_envelope = resolve;
        missing_envelope.native_control = null;
        missing_envelope.operation = operation;
        const raw = try local.api_internal_batch.encodeOwnerBatchRequest(a, .{ .sql_lock = missing_envelope, .sync_level = .write });
        defer a.free(raw);
        try std.testing.expectError(error.ExternalTransactionDecisionChanged, owner.batchJson("rows", raw));
    }
    for (0..2) |_| {
        const raw = try local.api_internal_batch.encodeOwnerBatchRequest(a, .{ .sql_lock = resolve, .sync_level = .write });
        defer a.free(raw);
        var applied = try owner.batchJson("rows", raw);
        applied.deinit();
        var observed = try owner.lookupJson("rows", lookup);
        defer observed.deinit();
        var state = try std.json.parseFromSlice(locks.Snapshot, a, observed.bytes(), .{});
        defer state.deinit();
        try std.testing.expect(state.value.frozen.?.retired);
        try std.testing.expect(state.value.scope == null and state.value.owner == null and state.value.prepared_owner == null);
    }
    // No source/lease was fabricated to acknowledge this pre-BEGIN abort.
    var retained_again = try owner.replicatedBatchJson("rows", cleanup_json);
    retained_again.deinit();
    try std.testing.expectEqual(abi.TxnStatus.aborted, try owner.externalTransactionStatus("rows", admission.transaction, control.owner));
    var wrong_group = resolve;
    wrong_group.admission.binding.namespace.group = 73;
    wrong_group.native_control.?.route.route.group_id = 73;
    const wrong_raw = try local.api_internal_batch.encodeOwnerBatchRequest(a, .{ .sql_lock = wrong_group, .sync_level = .write });
    defer a.free(wrong_raw);
    try std.testing.expectError(error.IdentityNamespaceMismatch, owner.batchJson("rows", wrong_raw));
    const ack = try std.json.Stringify.valueAlloc(a, .{ ._transaction = .{ .phase = "external_acknowledge_v1", .txn_id = &txn_hex, .participant = participant, .external_decision_owner = control.owner }, .sync_level = "write" }, .{});
    defer a.free(ack);
    var acknowledged = try owner.replicatedBatchJson("rows", ack);
    acknowledged.deinit();
    var reclaimed = try owner.replicatedBatchJson("rows", cleanup_json);
    reclaimed.deinit();
    try std.testing.expectError(error.TxnNotFound, owner.externalTransactionStatus("rows", admission.transaction, control.owner));
    // Real GC removed both terminal native record and frozen Ref. Delayed
    // executing controls must still refuse, before they can recreate custody.
    const late = [_]locks.Command{
        .{ .admission = execution, .checked = checked, .operation = .begin },
        .{ .admission = execution, .checked = checked, .operation = .{ .acquire = .{ .backend = (try execution.registration()).lease.backend, .sequence = 1, .nonce = @splat(37), .action = .{ .try_acquire = .{ .resource = try execution.binding.table(), .mode = .{ .table = .access_share }, .scope = .{ .transaction = .{ .id = execution.transaction, .subtransaction = 0 } } } } } } },
    };
    for (late) |command| {
        const raw = try local.api_internal_batch.encodeOwnerBatchRequest(a, .{ .sql_lock = command, .sync_level = .write });
        defer a.free(raw);
        try std.testing.expectError(error.LockEffectExpired, owner.batchJson("rows", raw));
    }
    // Missing ACK is not generically success: Source must rejoin the completed
    // canonical metadata handoff before translating this storage rejection.
    try std.testing.expectError(error.CommitDecisionUnknown, owner.replicatedBatchJson("rows", ack));
    const before = try owner.nativeRelationBinding(a, "rows");
    try owner.deinitFallible();
    owner_live.* = false;
    owner.* = try client.Owner.open(open);
    owner_live.* = true;
    const after = try owner.nativeRelationBinding(a, "rows");
    try std.testing.expectEqualDeep(before, after);
    const late_raw = try local.api_internal_batch.encodeOwnerBatchRequest(a, .{ .sql_lock = late[0], .sync_level = .write });
    defer a.free(late_raw);
    try std.testing.expectError(error.LockEffectExpired, owner.batchJson("rows", late_raw));
}

test "opaque metadata coupled policy preparation preserves exact source and refuses stale substitutions" {
    const a = std.testing.allocator;
    const metadata = @import("../metadata/table_manager.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    var store = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = path, .no_sync = true });
    defer store.deinit();
    const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
    const seed: metadata.TableRecord = .{ .table_id = 7, .name = "table:policy-pair", .schema_json = "{}" };
    try store.updateStandaloneCatalog(group, try store.standaloneRevision(), .{ .tables = &.{seed}, .ranges = &.{}, .auxiliary_json = "{}" });
    var region = std.heap.ArenaAllocator.init(a);
    defer region.deinit();
    const arena = region.allocator();
    const before = (try store.getTable(arena, group, 7)).?;
    var after = before;
    after.schema_json = "{\"version\":1}";
    try std.testing.expect((try store.prepareTriggerPolicySchema(arena, group, before, &after)) == null);
    try std.testing.expectEqualStrings("{\"version\":1}", after.schema_json);
    const still_before = (try store.getTable(arena, group, 7)).?;
    try std.testing.expect(metadata.tableDefinitionsEqual(before, still_before));
    var stale = before;
    stale.schema_json = "{\"version\":77}";
    try std.testing.expectError(error.CatalogGenerationChanged, store.prepareTriggerPolicySchema(arena, group, stale, &after));
    var foreign = after;
    foreign.table_id = 8;
    try std.testing.expectError(error.InvalidCatalogMutation, store.prepareTriggerPolicySchema(arena, group, before, &foreign));
}

test "privacy indexed metadata reads cross the compiled owner boundary" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    var store = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = root, .no_sync = true });
    defer store.deinit();
    const group = 7302;
    const privacy = @import("antfly_local_sources").privacy_catalog;
    var resource = try privacy.next(a, null, .{ .mode = .monitor, .fields = &.{"body"} }, null);
    resource.coverage.retry_after_millis = 20;
    try std.testing.expect(try store.nextPrivacyTable(a, group, 100) == null);
    try std.testing.expect(try store.tableByName(a, group, "private") == null);
    try store.applyStandaloneCommand(group, .{ .upsert_table = .{ .table_id = 50, .name = "private", .indexes_json = try privacy.install(a, "{}", resource) } });
    try std.testing.expect(try store.nextPrivacyTable(a, group, 19) == null);
    try std.testing.expectEqualStrings("private", (try store.nextPrivacyTable(a, group, 20)).?.name);
    const before = (try store.tableByName(a, group, "private")).?;
    resource.coverage.retry_after_millis = 200;
    var replacement = before;
    replacement.indexes_json = try privacy.replaceResource(a, before.indexes_json, resource);
    try store.applyStandaloneCommand(group, .{ .compare_and_replace_table = .{ .expected = before, .replacement = replacement } });
    try std.testing.expect(try store.nextPrivacyTable(a, group, 100) == null);
    try store.rebuildDerivedCatalogIndexes(group);
    try std.testing.expectEqual(@as(u64, 50), (try store.nextPrivacyTable(a, group, 200)).?.table_id);
    const fence = try store.getTableTransitionFence(group, 50);
    try store.applyStandaloneCommand(group, .{ .remove_table = .{ .table_id = 50, .expected_transition_generation = fence.generation } });
    try std.testing.expect(try store.nextPrivacyTable(a, group, 1000) == null);
    try std.testing.expect(try store.tableByName(a, group, "private") == null);
}

test "opaque native retirement status requires exact current image and stored fence without public lookup authority" {
    const local = @import("antfly_local_sources");
    const P = local.common_topology_records.RelationPersistence;
    const topology = local.storage_db_relational_integrity_topology_contract;
    const transition = local.storage_db_relational_transition_contract;
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const parent = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(parent);
    const path = try std.fmt.allocPrint(a, "{s}/native-retirement-read", .{parent});
    defer a.free(path);
    var context: client.Context = .{};
    try context.ensure();
    defer context.deinit();
    const instance = (try context.metrics()).execution_instance;
    const descriptor: P.Descriptor = .{ .kind = .unlogged, .owner_node_id = 9, .owner_store_id = 11, .generation_instance = instance, .data_generation = 1 };
    const descriptor_json = try std.json.Stringify.valueAlloc(a, descriptor, .{});
    defer a.free(descriptor_json);
    const host_json = try std.json.Stringify.valueAlloc(a, P.Context{ .node_id = 9, .store_id = 11, .execution_instance = instance, .generation_instance = instance, .data_generation = 1 }, .{});
    defer a.free(host_json);
    const boot_json = try std.json.Stringify.valueAlloc(a, P.Boot{ .instance = instance, .unclean_restart = false }, .{});
    defer a.free(boot_json);
    const open: abi.OpenRequest = .{ .context = context.handle, .path = .fromSlice(path), .table_name = .fromSlice("rows"), .group_id = 72, .has_identity_namespace = 1, .identity_table_id = 7, .identity_shard_id = 172, .identity_range_id = 272, .online_source_authority = 2, .schema_json = .fromSlice("{\"version\":1,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\"}},\"additionalProperties\":false}}}}"), .sql_persistence_json = .fromSlice(descriptor_json), .sql_persistence_context_json = .fromSlice(host_json), .persistence_boot_json = .fromSlice(boot_json) };
    var owner = try client.Owner.open(open);
    defer owner.deinit();
    const binding = try owner.nativeRelationBinding(a, "rows");
    const identity_body = try std.json.Stringify.valueAlloc(a, @as(transition.Request, .identity), .{});
    defer a.free(identity_body);
    var identity_bytes: abi.OwnedBytes = .{};
    try error_identity.statusToError(abi.antfly_storage_owner_relational_transition_read(owner.handle, &.{ .table_name = .fromSlice("rows"), .request_json = .fromSlice(identity_body) }, &identity_bytes));
    defer abi.antfly_storage_owner_buffer_destroy(&identity_bytes);
    var identity = try std.json.parseFromSlice(topology.Identity, a, identity_bytes.slice(), .{});
    defer identity.deinit();
    const fence: topology.Fence = .{ .transition_id = 71, .attempt = 1, .admission_epoch = identity.value.next_epoch, .owner_group_id = 72, .peer_group_id = 72, .role = .child_generation_source, .namespace = identity.value.namespace, .catalog_digest = identity.value.catalog_digest };
    const request: transition.NativeRetirementStatusRequest = .{ .fence = fence, .descriptor = descriptor, .pin = try P.PhysicalPin.fromBinding(binding), .native_instance = instance };
    // Matching wire claims alone do not establish the sealed live fence.
    try std.testing.expectError(error.IntegrityTopologyChanged, owner.nativeRetirementStatusJson(a, "rows", request));
    const begin = try local.api_internal_batch.encodeBatchRequest(a, .{ .relational_topology = .{ .action = .begin, .fence = fence, .sql_drop_control = true } });
    defer a.free(begin);
    var applied = try owner.nativeFkGenerationControlJson("rows", begin);
    applied.deinit();
    // The component owns a genuine native image and durable fence. Metadata
    // authorization is independently exercised by the Source/mounted tests.
    var result = try owner.nativeRetirementStatusJson(a, "rows", request);
    defer result.deinit();
    var status = try std.json.parseFromSlice(topology.Status, a, result.bytes(), .{});
    defer status.deinit();
    try std.testing.expect(status.value.drained and status.value.fence.?.eql(fence));
    var repeated = try owner.nativeRetirementStatusJson(a, "rows", request);
    defer repeated.deinit();
    try std.testing.expectEqualStrings(result.bytes(), repeated.bytes());
    const ordinary = try local.api_local_query_contract.encodeStorageKernelLookupRequest(a, "", .{ .relational_topology_json = "{\"mode\":\"retirement_status\"}", .fk_generation_source_control = true });
    defer a.free(ordinary);
    try std.testing.expect(std.mem.indexOf(u8, ordinary, "fk_generation_source_control") == null);
    try std.testing.expectError(error.InvalidSqlRelationPersistence, owner.lookupJson("rows", ordinary));
    try std.testing.expectError(error.InvalidArgument, owner.nativeRetirementStatusJson(a, "other", request));
    var wrong = request;
    wrong.fence.owner_group_id = 172; // Actual group72 differs from shard172.
    try std.testing.expectError(error.IdentityNamespaceMismatch, owner.nativeRetirementStatusJson(a, "rows", wrong));
    wrong = request;
    wrong.pin.shard_id += 1;
    wrong.fence.namespace.shard_id = wrong.pin.shard_id;
    try std.testing.expectError(error.IdentityNamespaceMismatch, owner.nativeRetirementStatusJson(a, "rows", wrong));
    wrong = request;
    wrong.pin.physical_root_incarnation ^= 1;
    try std.testing.expectError(error.SqlRelationOwnerChanged, owner.nativeRetirementStatusJson(a, "rows", wrong));
    wrong = request;
    wrong.descriptor.owner_store_id += 1;
    try std.testing.expectError(error.SqlRelationOwnerChanged, owner.nativeRetirementStatusJson(a, "rows", wrong));
    wrong = request;
    wrong.native_instance[0] ^= 1;
    try std.testing.expectError(error.SqlRelationOwnerChanged, owner.nativeRetirementStatusJson(a, "rows", wrong));
    wrong = request;
    wrong.fence.attempt += 1;
    try std.testing.expectError(error.IntegrityTopologyChanged, owner.nativeRetirementStatusJson(a, "rows", wrong));
    const encoded = try std.json.Stringify.valueAlloc(a, transition.Request{ .native_retirement_status = request }, .{});
    defer a.free(encoded);
    var output: abi.OwnedBytes = .{};
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_owner_relational_transition_read(owner.handle, &.{ .version = 118, .table_name = .fromSlice("rows"), .request_json = .fromSlice(encoded) }, &output));
    try std.testing.expect(output.ptr == null and output.len == 0);
    const mixed = try std.fmt.allocPrint(a, "{s},\"key\":\"user-row\"}}", .{encoded[0 .. encoded.len - 1]});
    defer a.free(mixed);
    const mixed_status = abi.antfly_storage_owner_relational_transition_read(owner.handle, &.{ .table_name = .fromSlice("rows"), .request_json = .fromSlice(mixed) }, &output);
    try std.testing.expect(mixed_status != .ok);
    try std.testing.expect(output.ptr == null and output.len == 0);
    const missing = "{\"native_retirement_status\":{}}";
    try std.testing.expect(abi.antfly_storage_owner_relational_transition_read(owner.handle, &.{ .table_name = .fromSlice("rows"), .request_json = .fromSlice(missing) }, &output) != .ok);
    try std.testing.expect(output.ptr == null and output.len == 0);
    // Real cancellation removes the current fence; a prior positive status
    // can never authorize a new absent-fence observation after that cut.
    const cancel = try local.api_internal_batch.encodeBatchRequest(a, .{ .relational_topology = .{ .action = .cancel_child_generation_source, .fence = fence, .sql_drop_control = true } });
    defer a.free(cancel);
    var canceled = try owner.nativeFkGenerationControlJson("rows", cancel);
    canceled.deinit();
    try std.testing.expectError(error.IntegrityTopologyChanged, owner.nativeRetirementStatusJson(a, "rows", request));
    // A current ordinary owner cannot borrow native control authority either.
    const permanent_path = try std.fmt.allocPrint(a, "{s}/ordinary", .{parent});
    defer a.free(permanent_path);
    var permanent = try client.Owner.open(.{ .context = context.handle, .path = .fromSlice(permanent_path), .table_name = .fromSlice("rows"), .group_id = 72, .has_identity_namespace = 1, .identity_table_id = 7, .identity_shard_id = 172, .identity_range_id = 272, .schema_json = open.schema_json });
    defer permanent.deinit();
    try std.testing.expectError(error.InvalidSqlRelationPersistence, permanent.nativeRetirementStatusJson(a, "rows", request));
}

test "opaque storage pipeline metrics snapshot versions and ownership" {
    var context: client.Context = .{};
    defer context.deinit();
    var response = try context.pipelineMetricsJson();
    defer response.deinit();
    const Metrics = @import("antfly_platform").document_pipeline_metrics;
    const parsed = try std.json.parseFromSlice(Metrics.Snapshot, std.testing.allocator, response.bytes(), .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(u32, 1), parsed.value.version);
    try std.testing.expectEqual(@typeInfo(Metrics.Phase).@"enum".field_names.len, parsed.value.counts.len);
    var rejected: abi.OwnedBytes = .{};
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_context_pipeline_metrics_json(null, 1, &rejected));
    try std.testing.expect(rejected.ptr == null);
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_context_pipeline_metrics_json(context.handle, 2, &rejected));
    try std.testing.expect(rejected.ptr == null);
}

test "time series owner query preserves invalid histogram class before runtime callbacks" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(path);
    var owner = try client.Owner.open(.{
        .path = .fromSlice(path),
        .table_name = .fromSlice("docs"),
        .group_id = 7013,
        .has_identity_namespace = 1,
        .identity_table_id = 7,
        .identity_shard_id = 7013,
        .identity_range_id = 7013,
    });
    defer owner.deinit();
    var batch = try owner.batchJson("docs",
        \\{"inserts":{"lo":{"ts":-170141183460469231731687303715884105728},"hi":{"ts":170141183460469231731687303715884105727}},"sync_level":"full_index"}
    );
    defer batch.deinit();
    const runtime_error = @import("antfly_runtime_abi").error_abi;
    for ([_][]const u8{
        \\{"query":{"match_all":{}},"limit":0,"aggregations":{"points":{"type":"date_histogram","field":"ts","fixed_interval":"1ns","min_doc_count":0}}}
        ,
        \\{"query":{"match_all":{}},"limit":0,"aggregations":{"points":{"type":"date_histogram","field":"ts","fixed_interval":"1ns","min_doc_count":1}}}
        ,
    }) |query| {
        var response: abi.QueryOwnedResponse = .{};
        defer abi.antfly_storage_owner_buffer_destroy(&response.buffer);
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_query_json(owner.handle, &.{ .control = .{
            .version = abi.query_request_version,
            .table_name = .fromSlice("docs"),
            .request_json = .fromSlice(query),
        } }, &response, &failure);
        try std.testing.expectEqual(abi.Status.invalid_query, status);
        try std.testing.expectEqual(status, failure.status);
        try std.testing.expectEqual(abi.FailureBoundary.local_query, failure.boundary);
        try std.testing.expectEqual(abi.query_abi_version, failure.boundary_version);
        try std.testing.expectEqual(@backingInt(abi.LocalQueryOperation.execute_internal_query), failure.operation);
        try std.testing.expectEqualStrings("InvalidQueryRequest", failure.errorName());
        const received = blk: {
            client.statusToError(status) catch |err| break :blk err;
            return error.ExpectedInvalidHistogram;
        };
        const transported = runtime_error.statusFromError(received);
        try std.testing.expectEqual(@backingInt(runtime_error.Code.invalid_argument), transported.code);
        try std.testing.expectEqual(error.InvalidQueryRequest, runtime_error.errorFromStatus(transported));
    }
    var healthy = try owner.queryJson("docs", "{\"query\":{\"match_all\":{}},\"limit\":1}");
    defer healthy.deinit();
}

test "selected owner readiness compiled statement base owns the whole route" {
    const a = std.testing.allocator;
    const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
    const identity = "11111111111111111111111111111111".*;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    var store = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = path, .no_sync = true });
    defer store.deinit();
    try store.applyStandaloneCommand(group, .{ .initialize_metadata_incarnation = identity });
    try store.applyStandaloneCommand(group, .{ .upsert_table = .{ .table_id = 9, .name = "rows", .requires_statement_timeline = true } });
    try store.applyStandaloneCommand(group, .{ .upsert_range = .{ .table_id = 9, .group_id = 301, .start_key = "", .end_key = "m" } });
    try store.applyStandaloneCommand(group, .{ .upsert_range = .{ .table_id = 9, .group_id = 302, .start_key = "m" } });
    var ranges: [2]@import("../metadata/storage/statement_activation.zig").Base.Range = undefined;
    try std.testing.expect(try store.statementBase(group, identity, 9, &.{301}, ranges[0..1], .{}) == null);
    try std.testing.expect(try store.statementBase(group, identity, 9, &.{ 302, 301 }, &ranges, .{}) == null);
    const base = try store.statementBase(group, identity, 9, &.{ 301, 302 }, &ranges, .{}) orelse return error.MissingStatementBase;
    try std.testing.expect(base.ranges.ptr == ranges[0..].ptr);
    try std.testing.expect(!@hasField(@TypeOf(base), "predecessor"));
    try std.testing.expectEqual(@as(u64, 301), base.ranges[0].group);
    try std.testing.expectEqual(@as(u64, 302), base.ranges[1].group);
    try std.testing.expect(!std.meta.eql(base.ranges[0].bounds, base.ranges[1].bounds));
}

test "selected owner readiness compiled timeline preparation survives store replacement" {
    const a = std.testing.allocator;
    const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
    const incarnation = "11111111111111111111111111111111".*;
    const enrollment = @import("../metadata/store_root_enrollment.zig");
    const timeline = @import("../metadata/storage/statement_activation.zig");
    const protocol = @import("../metadata/topology_protocol.zig");
    const seed: [32]u8 = @splat(9);
    const key = (try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed)).public_key.toBytes();
    const signer = try timeline.StatementSigner.fixture(.{ .root_incarnation = 7, .seed = seed, .public_key = key });
    const claim: timeline.SignerClaim = .{ .node = 2, .store = 3, .root = 7, .classical = key };
    const signed = try enrollment.Request.sign(.{ .metadata_incarnation = incarnation, .node_id = 2, .store_id = 3, .root_incarnation = 7, .public_key = key }, seed);
    const registration = try std.json.Stringify.valueAlloc(a, signed, .{});
    defer a.free(registration);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    const ids = [_]u64{ 301, 302 };
    const bytes = blk: {
        var store = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = path });
        defer store.deinit();
        try store.applyStandaloneCommand(group, .{ .initialize_metadata_incarnation = incarnation });
        try store.applyStandaloneCommand(group, .{ .register_node = .{ .node_id = 2, .role = "data", .lifecycle = @import("../metadata/table_manager.zig").node_lifecycle_active } });
        try store.applyStandaloneCommand(group, .{ .register_store = .{ .store_id = 3, .node_id = 2, .reporter_incarnation = 4, .replica_root_incarnation = 7, .replica_root_public_key = key, .live = true, .role = "data" } });
        try store.applyStandaloneCommand(group, .{ .apply_store_root_enrollment = registration });
        try std.testing.expect(try store.statementSignerPin(group, claim, .{}) == null);
        const floor = try std.json.Stringify.valueAlloc(a, protocol.Activation{
            .version = protocol.pq_store_root_version,
            .incarnation = incarnation,
            .member_count = 1,
            .membership_fingerprint = @splat(7),
        }, .{});
        defer a.free(floor);
        try store.applyStandaloneCommand(group, .{ .activate_topology_protocol = floor });
        const hybrid = try @import("../metadata/consensus_proof_fixture.zig").hybridEnrollment(a, incarnation, claim.node, claim.store, signer.root, null);
        defer a.free(hybrid);
        try store.applyStandaloneCommand(group, .{ .apply_store_root_enrollment = hybrid });
        try std.testing.expectEqualDeep(signer.pin(), (try store.statementSignerPin(group, claim, .{})).?);
        try store.applyStandaloneCommand(group, .{ .upsert_table = .{ .table_id = 9, .name = "rows", .requires_statement_timeline = true } });
        try store.applyStandaloneCommand(group, .{ .upsert_range = .{ .table_id = 9, .group_id = 301, .start_key = "", .end_key = "m" } });
        try store.applyStandaloneCommand(group, .{ .upsert_range = .{ .table_id = 9, .group_id = 302, .start_key = "m" } });
        // Creation submits version zero. Apply assigns fence one, which
        // is the version each owner must attest in the initial cut.
        for (ids) |id| try store.applyStandaloneCommand(group, .{ .upsert_replica_intent = .{
            .expected_metadata_version = null,
            .expected_version_fence = 0,
            .expected_target_drain_requested = false,
            .replacement = .{ .record = .{ .group_id = id, .local_node_id = 2, .replica_id = id, .metadata_version = 0 }, .store_id = 3, .peer_node_ids = &.{2} },
        } });
        const fences = try store.listPlacementVersionFences(a, group);
        defer a.free(fences);
        try std.testing.expectEqual(ids.len, fences.len);
        for (fences) |fence| try std.testing.expectEqual(1, fence.version);
        var ranges: [2]timeline.Base.Range = undefined;
        const base = try store.statementBase(group, incarnation, 9, &ids, &ranges, .{}) orelse return error.MissingStatementBase;
        var parts: [2]timeline.Range = undefined;
        for (&parts, ranges) |*part, route| part.* = .{
            .placement = .{ .node = 2, .store = 3, .replica = route.group, .version = 1, .root = 7 },
            .group = route.group,
            .shard = route.shard,
            .range = route.range,
            .bounds = route.bounds,
            .primary_root = route.group + 100,
        };
        const intent = timeline.Intent{ .table = 9, .definition = base.definition, .incarnation = incarnation, .metadata_group = group, .generation = base.generation, .baseline = 1, .ranges = &parts };
        const digest = try intent.digest(a);
        const observation = try timeline.OwnerProof.sign(digest, 9, parts[0].group, parts[0].placement, parts[0].primary_root, 1, &signer);
        try store.verifyStatementOwner(group, 9, parts[0].group, digest, observation, .{});
        var incomplete = observation;
        incomplete.signature = incomplete.signature.compact();
        try std.testing.expectError(error.InvalidTimelineOwner, store.verifyStatementOwner(group, 9, parts[0].group, digest, incomplete, .{}));
        const encoded = try std.json.Stringify.valueAlloc(a, intent, .{});
        errdefer a.free(encoded);
        try store.applyStandaloneCommand(group, .{ .prepare_statement_timeline = encoded });
        const confirmation = @import("../metadata/storage/raft_apply_contract.zig").StatementPreparationCheck{
            .table = 9,
            .name = "rows",
            .incarnation = incarnation,
            .digest = digest,
        };
        const selection = @import("../metadata/storage/raft_apply_contract.zig").StatementPreparationSelection{
            .table = confirmation.table,
            .name = confirmation.name,
            .digest = confirmation.digest,
        };
        const exact = try store.getStatementPreparationForInstall(a, group, selection, .{}) orelse return error.MissingStatementPreparation;
        defer a.free(exact);
        try std.testing.expectEqualSlices(u8, encoded, exact);
        var wrong_selection = selection;
        wrong_selection.name = "other";
        try std.testing.expectError(error.InvalidTableTransitionFence, store.getStatementPreparationForInstall(a, group, wrong_selection, .{}));
        wrong_selection = selection;
        wrong_selection.digest[0] ^= 1;
        try std.testing.expectError(error.InvalidTableTransitionFence, store.getStatementPreparationForInstall(a, group, wrong_selection, .{}));
        try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, store.getStatementPreparationForInstall(a, group, selection, .{ .deadline_ns = 0 }));
        try std.testing.expect(try store.statementPreparationMatches(group, confirmation, .{}));
        var changed = confirmation;
        changed.incarnation[0] ^= 1;
        try std.testing.expect(!try store.statementPreparationMatches(group, changed, .{}));
        changed = confirmation;
        changed.name = "other";
        try std.testing.expect(!try store.statementPreparationMatches(group, changed, .{}));
        try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, store.statementPreparationMatches(group, confirmation, .{ .deadline_ns = 0 }));
        const pages = @import("../metadata/storage/statement_evidence.zig");
        const vector = try pages.Vector.init(.activation, group, 9, pages.per_page + 1, encoded);
        const rows = try a.alloc(@TypeOf(observation), pages.per_page + 1);
        defer a.free(rows);
        @memset(rows, observation);
        const probe = try vector.encodePage(a, 0, rows);
        defer a.free(probe);
        try std.testing.expect(!try store.statementPageMatches(group, probe, .{}));
        try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, store.statementPageMatches(group, probe, .{ .deadline_ns = 0 }));
        const applied = try store.getStatementPreparationWithBudget(a, group, 9, .{}) orelse return error.MissingStatementPreparation;
        defer a.free(applied);
        try std.testing.expectEqualSlices(u8, encoded, applied);
        break :blk encoded;
    };
    defer a.free(bytes);
    var reopened = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = path });
    defer reopened.deinit();
    try std.testing.expectEqualDeep(signer.pin(), (try reopened.statementSignerPin(group, claim, .{})).?);
    var stale = claim;
    stale.root += 1;
    try std.testing.expect(try reopened.statementSignerPin(group, stale, .{}) == null);
    const admission = (try reopened.snapshotBuilder().proposalAdmission(group)).?;
    try std.testing.expect(admission.ptr == @as(*anyopaque, @ptrCast(&reopened.frontier_admission)));
    try std.testing.expect(reopened.frontier_admission.activated.load(.acquire));
    try std.testing.expectError(error.ConflictingMetadataAdmission, reopened.snapshotBuilder().proposalAdmission(group + 1));
    const observed = try reopened.statementProtocol(group, .{});
    try std.testing.expectEqual(.native, observed.format);
    try std.testing.expectEqualDeep(incarnation, observed.incarnation.?);
    const recovered = try reopened.getStatementPreparationWithBudget(a, group, 9, .{}) orelse return error.MissingStatementPreparation;
    defer a.free(recovered);
    try std.testing.expectEqualSlices(u8, bytes, recovered);
    var ranges: [2]timeline.Base.Range = undefined;
    // A fresh coordinator may resume this intent, never start over.
    try std.testing.expect(try reopened.statementBase(group, incarnation, 9, &ids, &ranges, .{}) == null);
    var cursor: u64 = 0;
    // A direct upsert has no CREATE reservation. Its receipt is available
    // by ID, but cannot nominate the table for initialization.
    // A prepared CREATE must resume after replacement, but must not start
    // another preparation against the fenced route.
    try std.testing.expectEqual(@as(?u64, 9), try reopened.nextFreshStatement(group, &cursor, .{}));
    try std.testing.expectEqual(9, cursor);
    try std.testing.expect(try reopened.nextFreshStatement(group, &cursor, .{}) == null);
    try std.testing.expectEqual(0, cursor);
}

test "selected owner readiness compiled catalog reads hand off before polling cancellation" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    var store = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = path, .no_sync = true });
    defer store.deinit();
    const group = 7303;
    try store.applyStandaloneCommand(group, .{ .upsert_table = .{ .table_id = 7, .name = "rows" } });
    const Handoff = struct {
        pins: u32 = 0,
        early_poll: bool = false,
        fn captured(ctx: ?*anyopaque) callconv(.c) void {
            const probe: *@This() = @ptrCast(@alignCast(ctx.?));
            probe.pins += 1;
        }
        fn cancel(ctx: *const anyopaque) bool {
            const probe: *@This() = @ptrCast(@alignCast(@constCast(ctx)));
            if (probe.pins == 0) probe.early_poll = true;
            return true;
        }
    };
    var probe: Handoff = .{};
    const signal = @import("antfly_local_sources").api_operation.CancellationToken{ .ptr = &probe, .is_cancelled_fn = Handoff.cancel };
    const guard: @import("antfly_local_sources").api_operation.CatalogCapture = .{ .ctx = &probe, .notify = Handoff.captured };
    try std.testing.expectError(error.Canceled, store.resolveSystemCatalogIdentitiesWithCapture(a, group, .{
        .targets = &.{.{ .table = "rows" }},
    }, .{ .cancellation = signal }, guard));
    try std.testing.expectEqual(@as(u32, 1), probe.pins);
    try std.testing.expect(!probe.early_poll);
    probe = .{};
    try std.testing.expectError(error.Canceled, store.resolverCatalogReadWithBudget(a, group, .{
        .table_name = "rows",
        .standalone = true,
    }, .{ .cancellation = signal }, guard));
    try std.testing.expectEqual(@as(u32, 1), probe.pins);
    try std.testing.expect(!probe.early_poll);
}

test "selected owner readiness compiled projections retain independent query control versions" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    var store = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = path, .no_sync = true });
    defer store.deinit();
    const group = 7303;
    try std.testing.expectEqual(.empty, (try store.statementProtocol(group, .{})).state);
    try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, store.statementProtocol(group, .{ .deadline_ns = 0 }));
    // Cold reads must cross the compiled boundary even for an absent head.
    var ranges: [1]@import("../metadata/storage/statement_activation.zig").Base.Range = undefined;
    try std.testing.expect(try store.statementBase(group, @splat(1), 7, &.{9}, &ranges, .{}) == null);
    try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, store.getStatementPreparationWithBudget(a, group, 7, .{ .deadline_ns = 0 }));
    try store.applyStandaloneCommand(group, .{ .upsert_table = .{ .table_id = 7, .name = "rows" } });
    const input: @import("../metadata/api.zig").OwnerReadinessRequest = .{ .table_id = 7, .owners = &.{.{ .group_id = 3, .shard_id = 3, .range_id = 3 }} };
    try std.testing.expectEqual(.topology_changed, (try store.ownerReadiness(a, group, input, .{})).status);
    const checks = try store.ownerReadinessTransitions(a, group, input, .{});
    defer a.free(checks);
    try std.testing.expectEqual(@as(usize, 0), checks.len);
    try std.testing.expectEqual(.unidentified, (try store.statementProtocol(group, .{})).state);
    // A storage header cannot substitute for the independently versioned
    // shared query control, even when the outer projection header is valid.
    const invalid_control_version = if (abi.abi_version != abi.query_abi_version) abi.abi_version else abi.query_abi_version + 1;
    const contract = @import("../metadata/storage/raft_apply_contract.zig");
    for ([_]contract.CatalogProjectionRequest{ .{ .owner_readiness = input }, .{ .owner_readiness_transitions = input }, .{ .statement_base = .{ .incarnation = @splat(1), .table = 7, .ids = &.{9} } }, .statement_protocol }) |projection| {
        const bytes = try std.json.Stringify.valueAlloc(a, projection, .{});
        defer a.free(bytes);
        var rejected: abi.OwnedBytes = .{};
        defer abi.antfly_storage_owner_buffer_destroy(&rejected);
        try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_metadata_apply_store_projection(store.handle, &.{ .kind = .system_catalog, .group_id = group, .key = .fromSlice(bytes), .control = .{ .version = invalid_control_version } }, &rejected));
        try std.testing.expect(rejected.ptr == null);
    }
}

test "compiled metadata owner projects changefeed and source control reads" {
    const a = std.testing.allocator;
    const feed = @import("../metadata/changefeed_control.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    var store = try metadata_apply_client.RaftApplyStore.init(a, .{ .root_dir = path, .no_sync = true });
    defer store.deinit();
    const group = 7304;

    const encoded = try store.getChangefeedControl(a, group, @splat(1));
    defer a.free(encoded);
    var state = try feed.parse(a, encoded);
    defer state.deinit();
    try std.testing.expectEqual(.empty, state.value.phase);
    try std.testing.expectEqual(null, try store.getChangefeedAuthority(a, group));
    const page = try store.scanChangefeedMaintenance(a, group, 1, null);
    try std.testing.expectEqual(@as(usize, 0), page.items().len);
    try std.testing.expectEqual(null, page.next);
    try std.testing.expectError(error.InvalidChangefeed, store.scanChangefeedMaintenance(a, group, 0, null));
    try std.testing.expectEqual(null, try store.getPgPublication(a, group, @splat(1), "absent"));
    const source_control = @import("../metadata/source_control.zig");
    const source_bytes = try store.getSourceControl(a, group, 7, @splat(1));
    defer a.free(source_bytes);
    var source_state = try source_control.parse(a, source_bytes);
    defer source_state.deinit();
    try std.testing.expectEqual(@as(u64, 0), source_state.value.revision);
    try std.testing.expect(try store.legacyReplicationSourceIntakeAllowed(a, group, 7, 0, @splat(1)));
    try std.testing.expectEqual(null, try store.nativeSourceRecoveryScope(a, group, 7, 0, @splat(1)));
    try std.testing.expectEqual(@as(usize, 0), (try store.sourceCheckpointActors(group, 17, null)).len);
    try std.testing.expectError(error.ReadUnavailable, store.captureSourceScope(a, .{
        .metadata_group_id = group,
        .metadata_incarnation = @splat('1'),
        .actor_table_id = 7,
        .source_id = @splat(1),
        .minimum_applied_index = 1,
    }));
}

test "compiled ordered history completion scheduling crosses the native maintenance callback" {
    const a = std.testing.allocator;
    const local = @import("antfly_local_sources");
    const wire = local.storage_history_recovery_wire;
    const Frozen = @import("../api/completion_plan.zig");
    const Recorder = struct {
        claimed: std.atomic.Value(bool) = .init(false),
        ready: std.atomic.Value(bool) = .init(false),
        valid: bool = false,
        owner: ?@FieldType(wire.Request, "owner") = null,
        transaction_id: [16]u8 = @splat(0),
        digest: [32]u8 = @splat(0),
        fn enqueue(ptr: ?*anyopaque, raw: abi.BorrowedBytes) callconv(.c) abi.Status {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            if (self.claimed.swap(true, .acq_rel)) return .ok;
            defer self.ready.store(true, .release);
            var parsed = wire.decode(std.heap.page_allocator, raw.slice()) catch return .invalid_argument;
            defer parsed.deinit();
            self.owner = parsed.value.owner;
            self.transaction_id = parsed.value.transaction_id;
            self.digest = parsed.value.admission_digest;
            self.valid = parsed.value.resolution_timestamp_ns > 0 and std.mem.eql(u8, parsed.value.coordinator_locator, "table2:00000004:docs:7001");
            return .ok;
        }
        fn resolve(_: ?*anyopaque, _: *const abi.TxnId, _: abi.BorrowedBytes, _: abi.TxnStatus, _: u64) callconv(.c) abi.Status {
            return .invalid_argument;
        }
        fn owns(_: ?*anyopaque, _: abi.BorrowedBytes) callconv(.c) u8 {
            return 1;
        }
        fn ack(_: ?*anyopaque, _: *const abi.TxnId, _: abi.BorrowedBytes, _: abi.BorrowedBytes) callconv(.c) abi.Status {
            return .invalid_argument;
        }
        fn cleanup(_: ?*anyopaque, _: *const abi.TxnId, _: abi.BorrowedBytes, _: u64, _: u64) callconv(.c) abi.Status {
            return .invalid_argument;
        }
    };
    var recorder: Recorder = .{};
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    var owner = try client.Owner.open(.{ .path = .fromSlice(path), .table_name = .fromSlice("docs"), .group_id = 7001, .has_identity_namespace = 1, .identity_table_id = 7, .identity_shard_id = 11, .identity_range_id = 13, .schema_json = .fromSlice("{}"), .indexes_json = .fromSlice("{}"), .transaction_recovery = .{ .enabled = 1, .replicated_metadata = 1, .interval_ms = 1, .callback_ctx = &recorder, .owner_id = .fromSlice("completion-native-test"), .resolve_participant_fn = Recorder.resolve, .owns_recovery_fn = Recorder.owns, .acknowledge_participant_fn = Recorder.ack, .cleanup_transaction_fn = Recorder.cleanup, .enqueue_completion_fn = Recorder.enqueue } });
    defer owner.deinit();
    var namespace: [24]u8 = undefined;
    std.mem.writeInt(u64, namespace[0..8], 7, .big);
    std.mem.writeInt(u64, namespace[8..16], 11, .big);
    std.mem.writeInt(u64, namespace[16..24], 13, .big);
    const control = local.api_local_table_writes.table_write_source.history_consumer;
    const command: control.Command = .{ .enroll = .{ .namespace = namespace, .authority = @splat(1), .consumer = @splat(2), .definition = @splat(3), .sequence = 1, .expires_at_seconds = 1000, .policy_revision = 1 } };
    const json = try std.json.Stringify.valueAlloc(a, command, .{});
    defer a.free(json);
    var enrolled = try owner.orderedHistoryControlJson("docs", json, 1, 1);
    enrolled.deinit();
    const binding: Frozen.completion.RoutedOwner = .{ .metadata_group_id = 1, .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .namespace = namespace, .table_binding = @splat(4), .root_generation = 0, .group_id = 7001, .topology_epoch = 1 };
    const id: [16]u8 = @splat(5);
    var plan = try Frozen.Plan.freeze(a, id, @splat(6), binding, &.{.{ .owner = binding, .locator = "table2:00000004:docs:7001", .roles = Frozen.completion.Roles.guards, .prepare = .{ .timestamp_ns = 1000, .document_version_scheme = .revision_v1, .sync_level = .write, .transaction = .{ .prepare = .{ .txn_id = id, .topology_epoch = 1, .completion_owner = binding } } } }}, 1001);
    defer plan.deinit();
    const begin = try local.api_internal_batch.encodeBatchRequest(a, try plan.begin(0));
    defer a.free(begin);
    var begun = try owner.replicatedBatchAtRaftEntryJson("docs", begin, 1, 2);
    begun.deinit();
    const deadline = @import("antfly_platform").time.monotonicNs() + 6 * std.time.ns_per_s;
    while (!recorder.ready.load(.acquire)) {
        if (@import("antfly_platform").time.monotonicNs() >= deadline) return error.Timeout;
        try std.testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    try std.testing.expect(recorder.valid);
    try std.testing.expectEqual(binding, recorder.owner.?);
    try std.testing.expectEqual(id, recorder.transaction_id);
    try std.testing.expectEqual(plan.admission.digest(), recorder.digest);
    try std.testing.expectEqual(abi.TxnStatus.pending, try owner.transactionStatus("docs", id));
}

test "compiled ordered history root policy captures without consumers and fences legacy admission" {
    const a = std.testing.allocator;
    const local = @import("antfly_local_sources");
    const source = local.api_local_table_writes.table_write_source;
    const control = source.history_consumer;
    const Fixture = struct {
        fn command(alloc: std.mem.Allocator, owner: *client.Owner, index: *u64, value: control.Command) !source.history_ordered.Outcome {
            const bytes = try std.json.Stringify.valueAlloc(alloc, value, .{});
            defer alloc.free(bytes);
            index.* += 1;
            var applied = try owner.orderedHistoryControlJson("docs", bytes, 1, index.*);
            applied.deinit();
            return owner.orderedHistoryOutcome(alloc, "docs", .{ .command = value, .entry = .{ .term = 1, .index = index.* }, .minimum_applied_index = index.* });
        }
        fn batch(alloc: std.mem.Allocator, owner: *client.Owner, index: *u64, value: local.storage_db_selected_root.db.types.BatchRequest) !void {
            const bytes = try local.api_internal_batch.encodeBatchRequest(alloc, value);
            defer alloc.free(bytes);
            index.* += 1;
            var applied = try applyRaftEntryEventually(owner, "docs", bytes, 1, index.*);
            applied.deinit();
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    const options: abi.OpenRequest = .{ .path = .fromSlice(path), .table_name = .fromSlice("docs"), .group_id = 7001, .has_identity_namespace = 1, .identity_table_id = 7, .identity_shard_id = 11, .identity_range_id = 13, .schema_json = .fromSlice("{}"), .indexes_json = .fromSlice("{}") };
    var owner = try client.Owner.open(options);
    var live = true;
    defer if (live) owner.deinit();
    var namespace: [24]u8 = undefined;
    std.mem.writeInt(u64, namespace[0..8], 7, .big);
    std.mem.writeInt(u64, namespace[8..16], 11, .big);
    std.mem.writeInt(u64, namespace[16..24], 13, .big);
    var index: u64 = 0;
    const first: local.storage_committed_history.Policy = .{ .namespace = namespace, .authority = @splat(1), .previous_revision = 0, .revision = 1, .limit = 16 * 1024 * 1024 };
    try std.testing.expect((try owner.splitHistoryPolicy()) == null);
    try Fixture.batch(a, &owner, &index, .{ .transaction = .{ .begin = .{ .txn_id = @splat(41), .begin_timestamp = 10, .created_at_ns = 11, .topology_epoch = 1, .participants = &.{"table2:00000004:docs:7001"} } } });
    try Fixture.batch(a, &owner, &index, .{ .transaction = .{ .prepare = .{ .txn_id = @splat(41), .topology_epoch = 1 } }, .writes = &.{.{ .key = "legacy", .value = "{\"v\":1}" }} });
    try std.testing.expectEqual(.prepared_transactions, (try Fixture.command(a, &owner, &index, .{ .configure_policy = first })).rejected);
    try Fixture.batch(a, &owner, &index, .{ .transaction = .{ .resolve = .{ .txn_id = @splat(41), .status = .aborted, .commit_version = 20 } } });
    try Fixture.batch(a, &owner, &index, .{ .transaction = .{ .begin = .{ .txn_id = @splat(42), .begin_timestamp = 30, .created_at_ns = 31, .topology_epoch = 1, .participants = &.{"table2:00000004:docs:7001"} } } });
    const configured = try Fixture.command(a, &owner, &index, .{ .configure_policy = first });
    try std.testing.expect(configured.applied.consumer == null);
    try std.testing.expectEqual(@as(u64, 1), configured.applied.policy.?.revision);
    try std.testing.expectEqual(first.limit, configured.applied.policy.?.limit);
    try std.testing.expectEqualDeep(first, (try owner.splitHistoryPolicy()).?);
    const routed_owner: source.history_resolution_wire.completion.RoutedOwner = .{ .metadata_group_id = 1, .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .namespace = namespace, .table_binding = @splat(3), .root_generation = 0, .group_id = 7001, .topology_epoch = 1 };
    const qualified = try owner.historyAdmission(a, "docs", .{ .owner = routed_owner });
    try std.testing.expectEqual(first.limit, qualified.retention_limit_bytes);
    const completion = source.history_resolution_wire.completion;
    const legacy_admission: completion.Admission = .{ .version = 2, .transaction_id = @splat(44), .admission_digest = @splat(6), .coordinator_namespace = namespace, .coordinator_fence = routed_owner.digest(), .participants = &.{.{ .namespace = namespace, .owner_fence = routed_owner.digest(), .roles = completion.Roles.effects, .input_digest = @splat(8), .locator = "table2:00000004:docs:7001" }} };
    const legacy_plan = try completion.encodeAdmission(a, legacy_admission);
    defer a.free(legacy_plan);
    try std.testing.expectError(error.ChangefeedCapabilityUnsupported, Fixture.batch(a, &owner, &index, .{ .transaction = .{ .begin = .{ .txn_id = legacy_admission.transaction_id, .begin_timestamp = 60, .created_at_ns = 61, .topology_epoch = 1, .participants = &.{"table2:00000004:docs:7001"}, .retain_terminal = true, .completion_owner = routed_owner, .completion_admission = legacy_plan } } }));

    try std.testing.expectError(error.ChangefeedCapabilityUnsupported, Fixture.batch(a, &owner, &index, .{ .transaction = .{ .prepare = .{ .txn_id = @splat(42), .topology_epoch = 1 } }, .writes = &.{.{ .key = "legacy", .value = "{\"v\":2}" }} }));
    try std.testing.expectError(error.ChangefeedCapabilityUnsupported, Fixture.batch(a, &owner, &index, .{ .transaction = .{ .begin = .{ .txn_id = @splat(43), .begin_timestamp = 40, .created_at_ns = 41, .topology_epoch = 1, .participants = &.{"table2:00000004:docs:7001"} } } }));
    try Fixture.batch(a, &owner, &index, .{ .transaction = .{ .resolve = .{ .txn_id = @splat(42), .status = .aborted, .commit_version = 50 } } });
    const large = try a.alloc(u8, 4 * 1024 * 1024);
    defer a.free(large);
    @memset(large, 'x');
    const image = try std.fmt.allocPrint(a, "{{\"blob\":\"{s}\"}}", .{large});
    defer a.free(image);
    try Fixture.batch(a, &owner, &index, .{ .writes = &.{.{ .key = "row", .value = image }} });
    try std.testing.expectEqualDeep(configured, try Fixture.command(a, &owner, &index, .{ .configure_policy = first }));
    var changed = first;
    changed.limit += 1;
    try std.testing.expectEqual(.checkpoint_conflict, (try Fixture.command(a, &owner, &index, .{ .configure_policy = changed })).rejected);
    changed = first;
    changed.previous_revision = 1;
    changed.revision = 2;
    changed.limit = 4 * 1024 * 1024;
    try std.testing.expectEqual(.full, (try Fixture.command(a, &owner, &index, .{ .configure_policy = changed })).rejected);
    changed.limit = 2 * first.limit;
    const upgraded = try Fixture.command(a, &owner, &index, .{ .configure_policy = changed });
    const upgrade_index = index;
    try std.testing.expectEqual(@as(u64, 2), upgraded.applied.policy.?.revision);
    owner.deinit();
    live = false;
    owner = try client.Owner.open(options);
    live = true;
    try std.testing.expectEqualDeep(changed, (try owner.splitHistoryPolicy()).?);
    try std.testing.expectEqualDeep(upgraded, try owner.orderedHistoryOutcome(a, "docs", .{ .command = .{ .configure_policy = changed }, .entry = .{ .term = 1, .index = upgrade_index }, .minimum_applied_index = upgrade_index }));
    try std.testing.expectEqualDeep(upgraded, try Fixture.command(a, &owner, &index, .{ .inspect_policy = .{ .namespace = namespace, .authority = first.authority } }));
    var grant: control.Grant = .{ .namespace = namespace, .authority = first.authority, .sequence = 1, .consumer = @splat(2), .definition = @splat(3), .expires_at_seconds = 1000, .policy_revision = 17, .limit = changed.limit };
    const enrolled = (try Fixture.command(a, &owner, &index, .{ .enroll = grant })).applied.consumer.?;
    try std.testing.expectEqual(@as(u64, 1), enrolled.epoch);
    try std.testing.expectEqual(@as(u64, 1), enrolled.start);
    // Lease authorization generation is independent of the root retention
    // configuration revision, but remains immutable for this actual lease.
    try std.testing.expectEqual(@as(u64, 17), enrolled.policy_revision);
    var changed_authorization = grant;
    changed_authorization.policy_revision = 18;
    try std.testing.expectEqual(.consumer_conflict, (try Fixture.command(a, &owner, &index, .{ .enroll = changed_authorization })).rejected);
    const retained_policy = try Fixture.command(a, &owner, &index, .{ .inspect_policy = .{ .namespace = namespace, .authority = first.authority } });
    try std.testing.expectEqual(@as(u64, 2), retained_policy.applied.policy.?.revision);

    try Fixture.batch(a, &owner, &index, .{ .writes = &.{.{ .key = "row", .value = "{\"v\":2}" }} });
    var page = try owner.orderedHistoryPage(a, "docs", .{ .reference = .{ .namespace = namespace, .authority = grant.authority, .consumer = grant.consumer, .epoch = enrolled.epoch, .grant = grant.sequence, .definition = grant.definition }, .after = .{ .sequence = 1 }, .now_seconds = 100, .max_bytes = 16 * 1024 * 1024 }, index);
    defer page.deinit();
    try std.testing.expectEqual(@as(usize, 1), page.events.len);
    try std.testing.expect(std.mem.eql(u8, image, page.events[0].before.?));
    try std.testing.expectEqualStrings("{\"v\":2}", page.events[0].after.?);
    _ = try Fixture.command(a, &owner, &index, .{ .retire = .{ .namespace = namespace, .authority = grant.authority, .consumer = grant.consumer, .definition = grant.definition, .grant = 1, .sequence = 2 } });
    try Fixture.batch(a, &owner, &index, .{ .writes = &.{.{ .key = "row", .value = "{\"v\":3}" }} });
    grant.sequence = 3;
    grant.consumer = @splat(4);
    const reenrolled = (try Fixture.command(a, &owner, &index, .{ .enroll = grant })).applied.consumer.?;
    try std.testing.expectEqual(@as(u64, 2), reenrolled.epoch);
    try std.testing.expectEqual(@as(u64, 3), reenrolled.start);
}

test "compiled source plan opaque transport retains sealed binary and exact ordered outcomes" {
    const a = std.testing.allocator;
    const wire = @import("antfly_local_sources").storage_source_plan_wire;
    const control = wire.control;
    const storage = control.storage;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    const options: abi.OpenRequest = .{ .path = .fromSlice(path), .table_name = .fromSlice("docs"), .group_id = 7001, .has_identity_namespace = 1, .identity_table_id = 7, .identity_shard_id = 11, .identity_range_id = 13, .schema_json = .fromSlice("{}"), .indexes_json = .fromSlice("{}") };
    var owner = try client.Owner.open(options);
    var opened = true;
    defer if (opened) owner.deinit();
    var namespace: [24]u8 = undefined;
    std.mem.writeInt(u64, namespace[0..8], 7, .big);
    std.mem.writeInt(u64, namespace[8..16], 11, .big);
    std.mem.writeInt(u64, namespace[16..24], 13, .big);
    const root: storage.Root = .{ .authority = .raft, .namespace = namespace, .generation = 0, .fence = @splat(2) };
    var frame: [128]u8 = @splat(255);
    @memcpy(frame[0..4], "AFP1");
    std.mem.writeInt(u32, frame[4..8], 1, .little);
    std.mem.writeInt(u64, frame[8..16], 10, .little);
    std.mem.writeInt(u64, frame[16..24], 11, .little);
    std.mem.writeInt(u64, frame[24..32], 1, .little);
    const plan_digest = try storage.frozenDigest(&frame);
    @memcpy(frame[32..64], &plan_digest);
    var checksum: storage.Digest = undefined;
    std.crypto.hash.sha2.Sha256.hash(&frame, &checksum, .{});
    const hashes = [_]storage.Digest{storage.chunkDigest(0, &frame)};
    var attempt: [16]u8 = @splat(1);
    std.mem.writeInt(u64, attempt[0..8], 1, .big);
    const spec: storage.Spec = .{ .namespace = storage.namespaceFor(root, 1), .storage_epoch = 1, .binding = @splat(3), .domain = storage.domainFor(@splat(3)), .attempt = attempt, .bytes = frame.len, .checksum = checksum, .plan_digest = plan_digest, .chunk_hashes = &hashes };
    var command: control.Request = .{ .root = root, .spec = spec, .action = .begin };
    const Helper = struct {
        fn apply(alloc: std.mem.Allocator, target: *client.Owner, request: control.Request, index: u64) !control.Outcome {
            const encoded = try wire.encode(alloc, request);
            defer alloc.free(encoded);
            var response = try target.orderedSourcePlanControlJson("docs", encoded, 1, index);
            defer response.deinit();
            var parsed = try std.json.parseFromSlice(control.Outcome, alloc, response.bytes(), .{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" });
            defer parsed.deinit();
            return parsed.value;
        }
    };
    try std.testing.expectError(error.InvalidSourcePlanWire, owner.sourcePlanJson(.native_control, "docs", "{}"));
    try std.testing.expectError(error.InvalidSourcePlanWire, owner.sourcePlanJson(.observation, "docs", "{}"));
    try std.testing.expectError(error.InvalidSourcePlanWire, owner.sourcePlanJson(.chunk, "docs", "{}"));
    try std.testing.expectError(error.InvalidSourcePlanWire, owner.sourcePlanJson(.outcome, "docs", "{}"));
    var rejected_bytes: abi.OwnedBytes = .{};
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_owner_ordered_source_plan_control(null, &.{ .version = abi.abi_version - 1 }, &rejected_bytes));
    try std.testing.expect((try Helper.apply(a, &owner, command, 1)) == .applied);
    command.action = .seal;
    const rejected = try Helper.apply(a, &owner, command, 2);
    try std.testing.expect(rejected == .rejected and rejected.rejected == .pending);
    var recovery_command = try wire.Encoded.init(a, command);
    defer recovery_command.deinit();
    const recovery = try std.json.Stringify.valueAlloc(a, wire.Recovery{ .command = recovery_command.command, .entry = .{ .term = 1, .index = 2 }, .minimum_applied_index = 2 }, .{});
    defer a.free(recovery);
    {
        var response = try owner.sourcePlanJson(.outcome, "docs", recovery);
        defer response.deinit();
        var parsed = try std.json.parseFromSlice(control.Outcome, a, response.bytes(), .{});
        defer parsed.deinit();
        try std.testing.expectEqualDeep(rejected, parsed.value);
    }
    command.action = .chunk;
    command.chunk = &frame;
    try std.testing.expect((try Helper.apply(a, &owner, command, 3)) == .applied);
    command.action = .seal;
    command.chunk = "";
    const sealed = try Helper.apply(a, &owner, command, 4);
    try std.testing.expectEqualDeep(sealed, try Helper.apply(a, &owner, command, 4));
    const seal = sealed.applied.seal.?;
    owner.deinit();
    opened = false;
    owner = try client.Owner.open(options);
    opened = true;
    const query: control.Query = .{ .root = root, .spec = spec, .minimum_applied_index = 4 };
    const query_json = try std.json.Stringify.valueAlloc(a, query, .{});
    defer a.free(query_json);
    {
        var response = try owner.sourcePlanJson(.observation, "docs", query_json);
        defer response.deinit();
        var parsed = try std.json.parseFromSlice(wire.ObservationReply, a, response.bytes(), .{});
        defer parsed.deinit();
        try std.testing.expectEqual(seal, parsed.value.observation.status.?.seal.?);
        try std.testing.expectEqual(@as(u64, 4), std.mem.readInt(u64, parsed.value.observation.cut[8..16], .little));
    }
    const read_json = try std.json.Stringify.valueAlloc(a, control.ReadRequest{ .query = query, .seal = seal, .ordinal = 0 }, .{});
    defer a.free(read_json);
    {
        var response = try owner.sourcePlanJson(.chunk, "docs", read_json);
        defer response.deinit();
        var parsed = try std.json.parseFromSlice(wire.ChunkReply, a, response.bytes(), .{});
        defer parsed.deinit();
        var decoded: [128]u8 = undefined;
        try std.base64.standard.Decoder.decode(&decoded, parsed.value.chunk_base64);
        try std.testing.expectEqualSlices(u8, &frame, &decoded);
        try std.testing.expectEqual(seal, parsed.value.observation.status.?.seal.?);
    }
    const typed_observation = try owner.sourcePlanObservation(a, "docs", query);
    try std.testing.expectEqual(seal, typed_observation.status.?.seal.?);
    const typed_chunk = try owner.sourcePlanChunk(a, "docs", .{ .query = query, .seal = seal, .ordinal = 0 });
    defer a.free(typed_chunk.bytes);
    try std.testing.expectEqualSlices(u8, &frame, typed_chunk.bytes);
    command.action = .fence;
    try std.testing.expect((try Helper.apply(a, &owner, command, 5)) == .applied);
    command.action = .reclaim;
    try std.testing.expect((try Helper.apply(a, &owner, command, 6)).applied.reclamation != null);
    try std.testing.expectError(error.SourceReceiptExpired, owner.sourcePlanJson(.chunk, "docs", read_json));
    command.action = .begin;
    const expired = try Helper.apply(a, &owner, command, 7);
    try std.testing.expect(expired == .rejected and expired.rejected == .expired);
}
