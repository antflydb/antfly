// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const antfly = @import("antfly");
const sm = antfly.raft.state_machine;
const Cluster = @import("http_cluster.zig").Cluster;
const a = std.testing.allocator;
const MetadataStore = antfly.metadata.ApplyStore;

// Unconstrained relational rows use the native range protocol. Keep the
// stored definition and transition contracts identical in the voter tests.
const relational_row_schema =
    \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
;

fn advertiseStatementDecoder(cluster: *Cluster) void {
    for (&cluster.peers) |*peer| CatalogProbe.decoder(peer, antfly.metadata.topology_protocol.statement_version);
}

fn proposeFirstDocumentUpsert(catalog: anytype, request_id: u128, table: antfly.metadata.TableRecord) !antfly.metadata.quepaxa_catalog.CommittedReceipt {
    try std.testing.expect(table.awaitingStatementTimeline());
    const command: antfly.metadata.TransitionCommand = .{ .upsert_table = table };
    const before = try catalog.readCut();
    try std.testing.expectError(error.PrefixChanged, catalog.proposeAfter(before, request_id, command));
    const enrolled = try catalog.readCut();
    try std.testing.expectEqual(before.index + 1, enrolled.index);
    return catalog.proposeAfter(enrolled, request_id, command);
}

fn metadataApplied(ctx: *anyopaque, id: u64) !u64 {
    const store: *MetadataStore = @ptrCast(@alignCast(ctx));
    return if (try store.latestCheckpoint(id)) |checkpoint| checkpoint.commit_index else 0;
}

test "QuePaxa HTTP journal proposal counters distinguish stale cuts from proposal conflicts" {
    var counters: antfly.metadata.quepaxa_catalog.JournalCounters = .{};
    const before = counters.snapshot();
    counters.record(.superseded);
    counters.record(.prefix_changed);
    counters.record(.superseded);
    counters.record(.committed);
    const after = counters.snapshot();
    try std.testing.expectEqual(@as(u64, 0), before.superseded);
    try std.testing.expectEqual(@as(u64, 2), after.superseded);
    try std.testing.expectEqual(@as(u64, 1), after.prefix_changed);
    try std.testing.expectEqual(@as(u64, 1), after.committed);
    try std.testing.expectEqual(@as(u64, 0), after.admission_error);
    try std.testing.expectEqual(@as(u64, 0), after.proposal_error);
}

test "QuePaxa HTTP successor admission refreshes lost cuts without replaying uncertain outcomes" {
    const change = antfly.metadata.quepaxa_catalog_http.TestDriver.changeSuccessor;
    const request = antfly.public_api.operation.RequestContext{ .setting_admin = true };
    const Session = struct {
        const Group = struct {
            peer: struct { io: std.Io } = .{ .io = std.testing.io },
            attempts: usize = 0,
            races: usize = 0,
            terminal: ?anyerror = null,
            fresh: bool = true,

            fn submit(self: *@This(), plan: [32]u8) ![32]u8 {
                try std.testing.expect(self.fresh);
                try std.testing.expectEqual(@as([32]u8, @splat(0x52)), plan);
                self.fresh = false;
                self.attempts += 1;
                if (self.attempts <= self.races) return error.PrefixChanged;
                if (self.terminal) |err| return err;
                return plan;
            }
        };
        group: *Group,

        pub fn discardReadCut(self: *@This()) void {
            self.group.fresh = true;
        }
    };
    const plan: [32]u8 = @splat(0x52);
    var group = Session.Group{ .races = 5 };
    var session = Session{ .group = &group };
    try std.testing.expectError(error.Forbidden, change([32]u8, &session, .{}, Session.Group.submit, plan));
    try std.testing.expectEqual(@as(usize, 0), group.attempts);
    try std.testing.expectEqual(plan, try change([32]u8, &session, request, Session.Group.submit, plan));
    try std.testing.expectEqual(@as(usize, 6), group.attempts);

    group = .{ .races = 10 };
    try std.testing.expectError(error.MetadataMutationNotApplied, change([32]u8, &session, request, Session.Group.submit, plan));
    try std.testing.expectEqual(@as(usize, 8), group.attempts);
    for ([_]anyerror{ error.MetadataMutationOutcomeUnknown, error.QuorumUnavailable, error.ConflictingSuccessorPlan, error.ConflictingSuccessorReadiness, error.SuccessorPlacementChanged, error.ApplicationDecoderUnavailable }) |err| {
        group = .{ .races = 1, .terminal = err };
        const expected = if (err == error.ApplicationDecoderUnavailable) error.TableTopologyProtocolUpgradeRequired else err;
        try std.testing.expectError(expected, change([32]u8, &session, request, Session.Group.submit, plan));
        try std.testing.expectEqual(@as(usize, 2), group.attempts);
    }
}

test "QuePaxa HTTP catalog retries only proven non-application with the original command" {
    const retryUnapplied = antfly.metadata.quepaxa_catalog_http.TestDriver.retry;
    const Fake = struct {
        cut: ?u64 = 1,
        calls: usize = 0,
        failures: []const anyerror,
        prior_submission: bool = false,

        pub fn discardReadCut(self: *@This()) void {
            self.cut = null;
        }

        fn cancelledAfterConflict(ptr: *const anyopaque) bool {
            const self: *const @This() = @ptrCast(@alignCast(ptr));
            return self.calls >= 4;
        }

        fn submit(self: *@This(), request: antfly.public_api.operation.RequestContext, command: []u8) ![]u8 {
            try std.testing.expectEqualStrings("original command", command);
            if (self.calls != 0) try std.testing.expect(self.cut == null);
            try std.testing.expectEqual(self.prior_submission, request.sql_completion_submission.?.*);
            self.cut = 1;
            request.markSQLSubmission();
            defer self.calls += 1;
            if (self.calls < self.failures.len) return self.failures[self.calls];
            return command;
        }
    };
    var command = "original command".*;
    var submitted = false;
    const request: antfly.public_api.operation.RequestContext = .{ .sql_completion_submission = &submitted };
    var session: Fake = .{ .failures = &.{error.MetadataMutationNotApplied} };
    try std.testing.expectEqualStrings(&command, try retryUnapplied(&session, request, Fake.submit, .{ request, &command }));
    try std.testing.expectEqual(@as(usize, 2), session.calls);
    try std.testing.expect(submitted);

    submitted = false;
    session = .{ .failures = &.{ error.MetadataMutationNotApplied, error.MetadataMutationOutcomeUnknown } };
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, retryUnapplied(&session, request, Fake.submit, .{ request, &command }));
    try std.testing.expectEqual(@as(usize, 2), session.calls);
    try std.testing.expect(submitted);

    submitted = false;
    session = .{ .failures = &.{ error.MetadataMutationNotApplied, error.TableGenerationChanged } };
    try std.testing.expectError(error.TableGenerationChanged, retryUnapplied(&session, request, Fake.submit, .{ request, &command }));
    try std.testing.expectEqual(@as(usize, 2), session.calls);

    var bounded = request;
    bounded.deadline_ns = antfly.platform_time.monotonicNs() + std.time.ns_per_s;
    submitted = false;
    session = .{ .failures = &(@as([4]anyerror, @splat(error.MetadataMutationNotApplied))) };
    try std.testing.expectEqualStrings(&command, try retryUnapplied(&session, bounded, Fake.submit, .{ bounded, &command }));
    try std.testing.expectEqual(@as(usize, 5), session.calls);
    try std.testing.expect(submitted);
    submitted = false;
    session = .{ .failures = &(@as([8]anyerror, @splat(error.MetadataMutationNotApplied))) };
    try std.testing.expectError(error.MetadataMutationNotApplied, retryUnapplied(&session, bounded, Fake.submit, .{ bounded, &command }));
    try std.testing.expectEqual(@as(usize, 8), session.calls);
    try std.testing.expect(!submitted);

    for ([_]bool{ false, true }) |prior_submission| {
        submitted = prior_submission;
        session = .{ .failures = &(@as([4]anyerror, @splat(error.MetadataMutationNotApplied))), .prior_submission = prior_submission };
        try std.testing.expectError(error.MetadataMutationNotApplied, retryUnapplied(&session, request, Fake.submit, .{ request, &command }));
        try std.testing.expectEqual(@as(usize, 4), session.calls);
        try std.testing.expectEqual(prior_submission, submitted);
    }

    const retryAtPrefix = antfly.metadata.quepaxa_catalog_http.TestDriver.retryAtPrefix;
    var conflicts: [8]anyerror = @splat(error.MetadataMutationNotApplied);
    submitted = false;
    session = .{ .failures = conflicts[0..7] };
    try std.testing.expectEqualStrings(&command, try retryAtPrefix(&session, request, Fake.submit, .{ request, &command }, std.testing.io));
    try std.testing.expectEqual(@as(usize, 8), session.calls);
    try std.testing.expect(submitted);

    submitted = false;
    session = .{ .failures = &conflicts };
    try std.testing.expectError(error.MetadataMutationNotApplied, retryAtPrefix(&session, request, Fake.submit, .{ request, &command }, std.testing.io));
    try std.testing.expectEqual(@as(usize, 8), session.calls);
    try std.testing.expect(!submitted);

    session = .{ .failures = &conflicts };
    var cancel = request;
    cancel.cancellation = .{ .ptr = &session, .is_cancelled_fn = Fake.cancelledAfterConflict };
    try std.testing.expectError(error.Canceled, retryAtPrefix(&session, cancel, Fake.submit, .{ cancel, &command }, std.testing.io));
    try std.testing.expectEqual(@as(usize, 4), session.calls);
    try std.testing.expect(!submitted);

    conflicts[4] = error.MetadataMutationOutcomeUnknown;
    session = .{ .failures = &conflicts };
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, retryAtPrefix(&session, request, Fake.submit, .{ request, &command }, std.testing.io));
    try std.testing.expectEqual(@as(usize, 5), session.calls);
    try std.testing.expect(submitted);
}

const native_route_requests = [_]antfly.metadata.quepaxa_catalog_http.TestDriver.catalogCall{
    .{ .native_primary_point_route = .{ .table = "unpublished", .key_hex = "61" } },
    .{ .native_primary_drop_target = "unpublished" },
    .{ .native_primary_backup_plan = "unpublished" },
    .{ .native_primary_backup_route = .{ .table = "unpublished", .expected = .{
        .authority = .{ .metadata_group_id = 41, .metadata_incarnation = @splat('4') },
        .publication = .{ .table_id = 42, .transition_generation = 1, .reservation = @splat(1), .mount_plan = @splat(2) },
        .group_id = 2,
        .range_id = 3,
        .plan = @splat(4),
    } } },
    .{ .native_primary_retirement_route = 2 },
    .{ .native_primary_canceled_restore_range = 2 },
    .{ .native_primary_canceled_restore_mount = 2 },
    .{ .native_primary_preparation_cut = 2 },
    .{ .native_primary_writer_cut = 2 },
    .{ .native_primary_writer_resume_cut = 2 },
    .{ .native_primary_reclaim_cut = .{ .data_group = 2, .target = .{ .node_id = 4, .store_id = 4, .root_incarnation = 1 } } },
    .{ .native_primary_canceled_restore_reclaim_cut = .{ .data_group = 2, .target = .{ .node_id = 4, .store_id = 4, .root_incarnation = 1 } } },
};

// A plausible but stale publication or proof must never authorize cleanup.
const stale_retirement_requests = [_]antfly.metadata.quepaxa_catalog_http.TestDriver.catalogCall{
    .{ .native_primary_drain_scope = .{
        .publication = .{ .table_id = 42, .transition_generation = 1, .reservation = @splat(1), .mount_plan = @splat(2) },
        .target = .{ .node_id = 4, .store_id = 4, .root_incarnation = 1 },
        .nonce = @splat(3),
    } },
    .{ .verify_native_primary_retirement_support = .{
        .data_group = 2,
        .plan = @splat(1),
        .binding = .{ .intent = @splat(2), .mount = .{ .nonce = @splat(3), .position = .{ .leader_id = 4, .term = 1, .index = 1 } } },
        .receipts = &.{.{ .node_id = 4, .pq_key_id = @splat(4), .ed25519 = @splat(5), .mldsa87 = @splat('A') }},
    } },
};

const native_restore_requests = [_]antfly.metadata.quepaxa_catalog_http.TestDriver.catalogCall{
    .{ .native_primary_restore_route = .{ .table_id = 42, .ordinal = 0, .source = .{ .table_id = 7, .manifest_sha256 = @splat(3) } } },
    .{ .observe_native_restore_publication = .{ .name = "unpublished", .source = .{ .table_id = 7, .manifest_sha256 = @splat(3) }, .destination_policy_id = @splat(1) } },
};

const managed_read_requests = [_]antfly.metadata.quepaxa_catalog_http.TestDriver.catalogCall{
    .{ .managed_table_point_route = .{ .target = .{ .table = "unpublished" }, .key_hex = "61", .include_grant_authority = true } },
    .{ .managed_table_range_plan = .{ .target = .{ .table = "unpublished" }, .sql_principal = .{ .kind = .user, .instance = @splat(4) } } },
    .{ .managed_table_enrollment_status = .{ .target = .{ .table = "unpublished" }, .policy_id = @splat(1) } },
    .{ .managed_table_readiness = .{ .table_id = 42, .policy_id = @splat(1) } },
};

test "QuePaxa HTTP store reports yield to catalog admission and recheck their original cut" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const adapter = antfly.metadata.quepaxa_catalog_http;
    const Group = catalog.Group(fixture.Group);
    var cluster: Cluster = undefined;
    try cluster.initScoped(41, catalog.application_id, true, fixture.members, null, null, @splat('4'));
    defer cluster.deinit();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/report-admission", .{cluster.dir.sub_path});
    defer a.free(path);
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var mounted = try Group.open(&cluster.peers[0], &store, .enroll);
    try mounted.activate();

    const stale = try mounted.readCut();
    _ = try mounted.claimWork(0);
    const current = try mounted.readCut();
    try std.testing.expect(current.index > stale.index);
    // Admission must finish before the prefix check. No report bytes
    // should be encoded or proposed at this unavailable position.
    const update: antfly.metadata.TransitionCommand = .{ .apply_store_report_update = "" };
    const io = mounted.peer.io;
    {
        try mounted.catalog_mutation_mutex.lock(io);
        defer mounted.catalog_mutation_mutex.unlock(io);
        const request: antfly.public_api.operation.RequestContext = .{
            .deadline_ns = antfly.platform_time.monotonicNs() + 100 * std.time.ns_per_ms,
        };
        try std.testing.expectError(error.DeadlineExceeded, adapter.runCatalogRequest(catalog.ReadCut, &mounted, request, Group.commitStoreReportAfter, .{ &mounted, stale, update }));
    }
    {
        // Other reports can still proceed concurrently, but a waiter
        // cannot relabel its old report with the new catalog position.
        try mounted.catalog_mutation_mutex.lockShared(io);
        defer mounted.catalog_mutation_mutex.unlockShared(io);
        const request: antfly.public_api.operation.RequestContext = .{
            .deadline_ns = antfly.platform_time.monotonicNs() + 2 * std.time.ns_per_s,
        };
        try std.testing.expectError(error.PrefixChanged, adapter.runCatalogRequest(catalog.ReadCut, &mounted, request, Group.commitStoreReportAfter, .{ &mounted, stale, update }));
    }
    try std.testing.expectEqualDeep(current, try mounted.readCut());
}

test "QuePaxa HTTP managed publication requires an authorized cut and every voter decoder" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const adapter = antfly.metadata.quepaxa_catalog_http;
    const group = 41;
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, @splat('4'));
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/managed-publication", .{cluster.dir.sub_path});
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var first = try catalog.Group(fixture.Group).open(&cluster.peers[0], &store, .enroll);
    try first.activate();
    const source = adapter.adminSource(&first);
    const call = source.vtable.system_catalog.?;
    const admin: antfly.public_api.operation.RequestContext = .{ .setting_admin = true };
    const Call = adapter.TestDriver.catalogCall;
    const protocol = antfly.metadata.topology_protocol;
    const seal: Call = .{ .seal_managed_table = .{ .table_id = 42, .policy_id = @splat(1), .installation = @splat(2), .evidence = @splat(3), .catalog_epoch = 1, .ranges = 1, .copies = 1 } };
    const grant: Call = .{ .advance_managed_table_grants = .{ .table_id = 42, .policy_id = @splat(1), .installation = @splat(2), .expected_revision = 1 } };
    const publish: Call = .{ .publish_managed_table = .{ .table_id = 42, .policy_id = @splat(1), .installation = @splat(2) } };
    const reserve: Call = .{ .reserve_managed_table = .{
        .namespace_id = 700001,
        .logical_name = "reports",
        .issuer = "operator",
        .policy_id = @splat(3),
        .primary_policy = @splat(4),
        .schema_json =
        \\{"storage_mode":"protected_document","managed_encryption":{"field":"patient.notes","read_role":"reader","write_role":"author","decrypt_role":"clinical"}}
        ,
    } };
    const policy = catalog.lifecycle_activation;
    inline for (.{ protocol.managed_table_range_reservation_version, protocol.managed_sql_reservation_version, protocol.managed_field_roles_version, protocol.managed_table_file_cipher_version, protocol.managed_initial_wrapping_keys_version }) |wire| {
        try std.testing.expectEqual(protocol.managed_document_confirmation_version, policy.required(.reserve_managed_table, wire));
        try std.testing.expectEqual(wire, policy.required(.apply_managed_replica_cohort, wire));
    }
    try std.testing.expectEqual(protocol.current_version, policy.required(.reserve_managed_table, protocol.current_version));
    for ([_]Call{ reserve, seal, grant, publish }) |operation| {
        try std.testing.expectError(error.Forbidden, call(source.ptr, tmp, .{}, operation));
    }
    try std.testing.expectError(error.WrongCatalogCut, first.propose(1234, .{ .seal_managed_table = seal.seal_managed_table }));
    try std.testing.expectError(error.ApplicationDecoderUnavailable, first.proposeAfter(try first.readCut(), 1234, .{ .seal_managed_table = seal.seal_managed_table }));
    for (&cluster.peers, 0..) |*peer, index| {
        if (index == 2) {
            try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, call(source.ptr, tmp, admin, seal));
            try std.testing.expectEqual(null, try store.topologyActivation(group));
        }
        peer.mutex.lockUncancelable(peer.io);
        defer peer.mutex.unlock(peer.io);
        peer.config.decoder_version = if (index == 2) protocol.managed_sql_grant_cut_version else protocol.current_version;
    }
    try std.testing.expectError(error.CatalogGenerationChanged, call(source.ptr, tmp, admin, seal));
    try std.testing.expectError(error.CatalogGenerationChanged, call(source.ptr, tmp, admin, grant));
    // The lagging decoder can read a reservation but could strand the
    // operation after sealing. Refuse it before creating any work.
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, call(source.ptr, tmp, admin, reserve));
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, call(source.ptr, tmp, admin, publish));
    try std.testing.expectEqualDeep(first.topologyActivation(protocol.managed_table_grant_revision_version), (try store.topologyActivation(group)).?);
    {
        const peer = &cluster.peers[2];
        peer.mutex.lockUncancelable(peer.io);
        defer peer.mutex.unlock(peer.io);
        peer.config.decoder_version = protocol.current_version;
    }
    // This namespace is absent. Reaching name validation proves admission
    // first committed the floor needed by a surviving enrollment worker.
    try std.testing.expectError(error.CatalogGenerationChanged, call(source.ptr, tmp, admin, reserve));
    try std.testing.expectEqualDeep(first.topologyActivation(protocol.managed_document_confirmation_version), (try store.topologyActivation(group)).?);
    try std.testing.expectError(error.CatalogOccupancyNotReady, call(source.ptr, tmp, admin, publish));
    try std.testing.expectError(error.CatalogGenerationChanged, call(source.ptr, tmp, admin, seal));
    try std.testing.expectEqualDeep(first.topologyActivation(protocol.managed_document_confirmation_version), (try store.topologyActivation(group)).?);

    // Start both projections from the same sealed installation. Exercise the
    // real grant command through the second voter after losing the first reply.
    const second_path = try std.fmt.allocPrint(tmp, "{s}-second", .{path});
    var second_store = try MetadataStore.init(a, .{ .root_dir = second_path });
    defer second_store.deinit();
    var second = try catalog.Group(fixture.Group).open(&cluster.peers[1], &second_store, .enroll);
    try second.activate();
    _ = try second.readCut();
    const publication = seal.seal_managed_table.publication();
    for ([_]*MetadataStore{ &store, &second_store }) |projection| {
        var txn = try projection.store.beginWriteTxn();
        errdefer txn.abort();
        var key: [128]u8 = undefined;
        try txn.put(try @TypeOf(publication).key(&key, group, publication.table_id), try std.json.Stringify.valueAlloc(tmp, publication, .{}));
        try txn.commit();
    }
    _ = try call(source.ptr, tmp, admin, grant);
    const retry = adapter.adminSource(&second);
    try std.testing.expectEqualStrings("{\"grant_revision\":2}", try call(retry.ptr, tmp, admin, grant));
    _ = try first.readCut();
    for ([_]*MetadataStore{ &store, &second_store }) |projection| {
        try projection.managedTableGrantControl(group, grant.advance_managed_table_grants, true);
    }

    // A metadata decoder activation alone conveys no data voter authority.
    const start: Call = .{ .start_managed_checkpoint_policy = .{ .metadata_incarnation = @splat('4'), .data_group = 2, .nonce = @splat(1) } };
    const begin: Call = .{ .activate_managed_checkpoint_policy = .{ .begin = .{
        .metadata_incarnation = @splat('4'),
        .data_group = 2,
        .catalog_revision = 1,
        .leader_term = 1,
        .leader = 1,
        .cohort = @splat(2),
        .nonce = @splat(1),
    } } };
    for ([_]Call{ start, begin }) |operation| {
        try std.testing.expectError(error.Forbidden, call(source.ptr, tmp, .{}, operation));
        try std.testing.expectError(error.CheckpointActivationChanged, call(source.ptr, tmp, admin, operation));
    }
    try std.testing.expectEqualDeep(first.topologyActivation(protocol.managed_document_confirmation_version), (try store.topologyActivation(group)).?);

    const mounts: Call = .{ .prepare_native_primary_mounts = 42 };
    const routes: Call = .{ .publish_native_primary_routes = 42 };
    for ([_]Call{ mounts, routes }) |operation|
        try std.testing.expectError(error.Forbidden, call(source.ptr, tmp, .{}, operation));
    try std.testing.expectError(error.InvalidNativePrimaryReadiness, call(source.ptr, tmp, admin, mounts));
    try std.testing.expectError(error.CatalogGenerationChanged, call(source.ptr, tmp, admin, routes));

    // A worker returning to its original node cannot reuse its first grant.
    const original = try first.claimWork(0);
    const transferred = try second.claimWork(original.generation);
    const returned = try first.claimWork(transferred.generation);
    var worker = admin;
    worker.metadata_work = original;
    var next = grant;
    next.advance_managed_table_grants.expected_revision = 2;
    const before = try first.readCut();
    try std.testing.expectError(error.NotLeader, call(source.ptr, tmp, worker, next));
    try std.testing.expectEqualDeep(before, try first.readCut());
    var sweep: adapter.TestDriver.enrollmentSweep = .{};
    sweep.assign(original);
    sweep.after_table = 42;
    sweep.assign(returned);
    try std.testing.expectEqual(null, sweep.after_table);
    try std.testing.expectError(error.NotLeader, adapter.maintenanceHost(&first, null).execute(.managed_enrollment, &sweep, original));
    worker.metadata_work = returned;
    try std.testing.expectEqualStrings("{\"grant_revision\":3}", try call(source.ptr, tmp, worker, next));
    _ = try second.readCut();
    try second_store.managedTableGrantControl(group, next.advance_managed_table_grants, true);

    // The successor protocol is newer than ordinary checkpoint approval.
    // A decoding quorum cannot activate it for a lagging third catalog voter.
    const inspect: Call = .{ .change_managed_checkpoint = try std.json.Stringify.valueAlloc(tmp, .{
        .inspect = .{ .ref = .{ .data_group = @as(u64, 2), .operation = @as([32]u8, @splat(8)) } },
    }, .{}) };
    try std.testing.expectError(error.Forbidden, call(source.ptr, tmp, .{}, inspect));
    const lagging = &cluster.peers[2];
    lagging.mutex.lockUncancelable(lagging.io);
    lagging.config.decoder_version = protocol.managed_checkpoint_successor_version - 1;
    lagging.mutex.unlock(lagging.io);
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, call(source.ptr, tmp, admin, inspect));
    try std.testing.expectEqualDeep(first.topologyActivation(protocol.managed_document_confirmation_version), (try store.topologyActivation(group)).?);
    lagging.mutex.lockUncancelable(lagging.io);
    lagging.config.decoder_version = protocol.current_version;
    lagging.mutex.unlock(lagging.io);
    // Decoder support still cannot supply missing data owner authority. An
    // older approval request on another proposer must preserve the new floor.
    try std.testing.expectError(error.CheckpointActivationChanged, call(source.ptr, tmp, admin, inspect));
    try std.testing.expectError(error.CheckpointActivationChanged, call(retry.ptr, tmp, admin, begin));
    const successor = first.topologyActivation(protocol.managed_checkpoint_successor_version);
    try std.testing.expectEqualDeep(successor, (try store.topologyActivation(group)).?);
    try std.testing.expectEqualDeep(successor, (try second_store.topologyActivation(group)).?);
}

test "QuePaxa HTTP graph journal readiness certifies the current voter set and requires a live quorum" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const version = antfly.metadata.topology_protocol.graph_publication_journal_version;
    const group = 41;
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, @splat('4'));
    defer cluster.deinit();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/graph-journal", .{cluster.dir.sub_path});
    defer a.free(path);
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var first = try catalog.Group(fixture.Group).open(&cluster.peers[0], &store, .enroll);
    try first.activate();
    const source = antfly.metadata.quepaxa_catalog_http.adminSource(&first);
    for (&cluster.peers, 0..) |*peer, index| {
        peer.mutex.lockUncancelable(peer.io);
        defer peer.mutex.unlock(peer.io);
        peer.config.decoder_version = if (index == 2) version - 1 else version;
    }
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, source.ensureGraphPublicationJournalReadiness(.{}));
    try std.testing.expectEqual(null, try store.topologyActivation(group));
    {
        const last = &cluster.peers[2];
        last.mutex.lockUncancelable(last.io);
        defer last.mutex.unlock(last.io);
        last.config.decoder_version = version;
    }
    // A majority can still read, but activation needs a fresh answer from
    // every member. Losing one route proves neither a version mismatch nor
    // an ambiguous submission. No lower floor may be installed.
    {
        const endpoint = cluster.peers[0].config.endpoints[2];
        cluster.peers[0].config.endpoints[2] = "";
        defer cluster.peers[0].config.endpoints[2] = endpoint;
        const before = try first.readCut();
        try std.testing.expectError(error.MetadataMutationNotApplied, source.ensureGraphPublicationJournalReadiness(.{}));
        try std.testing.expectEqual(null, try store.topologyActivation(group));
        try std.testing.expectEqual(before.index, (try first.readCut()).index);
    }
    const ready = try source.ensureGraphPublicationJournalReadiness(.{});
    try std.testing.expectEqual(version, ready.activated_version);
    try std.testing.expectEqual(group, ready.metadata_group_id);
    try std.testing.expectEqualDeep(first.topologyActivation(version), (try store.topologyActivation(group)).?);
    try std.testing.expectEqualDeep(first.topologyActivation(version).incarnation, ready.metadata_incarnation);
    const activated = try first.readCut();
    try std.testing.expectEqualDeep(ready, try source.ensureGraphPublicationJournalReadiness(.{}));
    try std.testing.expectEqual(activated.index, (try first.readCut()).index);
    cluster.stop(1);
    cluster.stop(2);
    first.max_rounds = 2;
    try std.testing.expectError(error.MetadataSnapshotUnavailable, source.ensureGraphPublicationJournalReadiness(.{}));
}

test "QuePaxa HTTP store readiness can report a committed floor during an outage but cannot enroll one" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const wire = antfly.metadata.topology_protocol;
    const group = 41;
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, @splat('4'));
    defer cluster.deinit();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/store-readiness", .{cluster.dir.sub_path});
    defer a.free(path);
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var first = try catalog.Group(fixture.Group).open(&cluster.peers[0], &store, .enroll);
    try first.activate();
    const source = antfly.metadata.quepaxa_catalog_http.adminSource(&first);
    for (&cluster.peers, 0..) |*peer, i| {
        peer.mutex.lockUncancelable(peer.io);
        defer peer.mutex.unlock(peer.io);
        peer.config.decoder_version = if (i == 2) catalog.restore_activation_decoder_version - 1 else wire.split_vector_bootstrap_version;
    }
    const route = &cluster.peers[0].config.endpoints[2];
    const endpoint = route.*;
    route.* = "";
    try std.testing.expectError(error.MetadataMutationNotApplied, source.ensureStoreRootReadiness(.{}));
    try std.testing.expectEqual(null, try store.topologyActivation(group));
    route.* = endpoint;
    const lower = try source.ensureStoreRootReadiness(.{});
    try std.testing.expectEqual(wire.privacy_version, lower.activated_version);
    const cut = try first.readCut();
    route.* = "";
    try std.testing.expectEqualDeep(lower, try source.ensureStoreRootReadiness(.{}));
    try std.testing.expectEqual(cut.index, (try first.readCut()).index);
    try std.testing.expectEqualDeep(first.topologyActivation(wire.privacy_version), (try store.topologyActivation(group)).?);
    {
        const last = &cluster.peers[2];
        last.mutex.lockUncancelable(last.io);
        defer last.mutex.unlock(last.io);
        last.config.decoder_version = wire.split_vector_bootstrap_version;
    }
    route.* = endpoint;
    const upgraded = try source.ensureStoreRootReadiness(.{});
    try std.testing.expectEqual(wire.split_vector_bootstrap_version, upgraded.activated_version);
    cluster.stop(1);
    cluster.stop(2);
    first.max_rounds = 2;
    try std.testing.expectError(error.MetadataSnapshotUnavailable, source.ensureStoreRootReadiness(.{}));
}

test "QuePaxa HTTP managed routing and enrollment reads require admin and a live quorum" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const adapter = antfly.metadata.quepaxa_catalog_http;
    const group = 41;
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, @splat('4'));
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/managed-reads", .{cluster.dir.sub_path});
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var first = try catalog.Group(fixture.Group).open(&cluster.peers[0], &store, .enroll);
    try first.activate();
    const source = adapter.adminSource(&first);
    const compact = source.vtable.compact_snapshot orelse return error.MissingCompactSnapshot;
    try std.testing.expectError(error.DeadlineExceeded, compact(source.ptr, .{ .deadline_ns = 0 }, .peers));
    const call = source.vtable.system_catalog.?;
    const admin: antfly.public_api.operation.RequestContext = .{ .setting_admin = true };
    const Call = adapter.TestDriver.catalogCall;
    const Ticket = @FieldType(Call, "managed_file_provision_ticket");
    const Work = @FieldType(Call, "managed_file_work_page");
    const seed: [32]u8 = @splat(7);
    const public_key = (try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed)).public_key.toBytes();
    const ticket: Ticket = .{
        .identity = .{ .metadata_incarnation = @splat('4'), .node_id = 4, .store_id = 4, .root_incarnation = 1, .public_key = public_key },
        .metadata_group = group,
        .range_group = 2,
        .reporter = 1,
    };
    const work: Work = .{ .identity = ticket.identity, .metadata_group = group, .reporter = 1 };
    const Root = @typeInfo(@TypeOf(Ticket.sign)).@"fn".param_types[1].?;
    const root: Root = .{ .seed = seed, .root_incarnation = 1, .public_key = public_key };
    const bootstrap = try ticket.sign(root, .bootstrap);
    const checkpoint: Call = .{ .managed_checkpoint_authority = .{ .ticket = bootstrap, .peer = 4, .cohort = @splat(1) } };
    try std.testing.expectError(error.Forbidden, call(source.ptr, tmp, .{}, checkpoint));
    // A signed bootstrap ticket cannot authorize a different purpose.
    try std.testing.expectError(error.Forbidden, call(source.ptr, tmp, admin, .{ .managed_file_provision_ticket = bootstrap }));
    try std.testing.expectError(error.Forbidden, call(source.ptr, tmp, admin, .{ .managed_file_work_page = work }));
    const signed_reads = [_]Call{
        .{ .managed_file_offer_assignment = try ticket.sign(root, .offer_file) },
        .{ .managed_file_provision_ticket = try ticket.sign(root, .provision) },
        .{ .managed_raft_bootstrap_ticket = bootstrap },
        .{ .managed_file_work_page = try work.sign(root) },
        checkpoint,
    };
    for (&signed_reads) |*query| {
        try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, call(source.ptr, tmp, admin, query.*));
    }
    const attestation: Call = .{ .managed_cohort_attestation_scope = try ticket.sign(root, .attest_cohort) };
    try std.testing.expectError(error.StoreRootEnrollmentChanged, call(source.ptr, tmp, admin, attestation));
    for (&managed_read_requests) |*query| {
        try std.testing.expectError(error.Forbidden, call(source.ptr, tmp, .{}, query.*));
        try std.testing.expectEqualStrings("null", try call(source.ptr, tmp, admin, query.*));
    }
    for (&native_route_requests) |*query| {
        try std.testing.expectEqualStrings("null", try call(source.ptr, tmp, .{}, query.*));
    }
    for (&stale_retirement_requests) |*query| {
        try std.testing.expectError(error.CatalogGenerationChanged, call(source.ptr, tmp, .{}, query.*));
    }
    for (&native_restore_requests) |*query| {
        try std.testing.expectError(error.Forbidden, call(source.ptr, tmp, .{}, query.*));
        try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, call(source.ptr, tmp, admin, query.*));
    }
    var watch: antfly.metadata.CatalogRoutingWatch = undefined;
    try watch.attach(group, &store);
    first.routing_watch = &watch;
    defer {
        first.routing_watch = null;
        watch.detach(&store);
    }
    const observed = try source.vtable.linearizable_routing_token.?(source.ptr, .{});
    try std.testing.expectEqual(@as(u64, 0), first.system_catalog_proposals.snapshot().committed);
    cluster.stop(1);
    cluster.stop(2);
    first.max_rounds = 2;
    // An applied cursor can serve an observational probe. It cannot
    // confirm that a table is absent on the surviving majority.
    try std.testing.expectEqual(.unchanged, (try source.waitForRoutingChange(observed, antfly.platform_time.monotonicNs() + 5 * std.time.ns_per_ms, false)).disposition.?);
    if (source.waitForRoutingChange(observed, antfly.platform_time.monotonicNs() + 100 * std.time.ns_per_ms, true)) |_| return error.UnconfirmedRoutingAbsence else |err| switch (err) {
        error.MetadataSnapshotUnavailable, error.CatalogRoutingSnapshotTimeout => {},
        else => return err,
    }
    try std.testing.expectError(error.MetadataSnapshotUnavailable, compact(source.ptr, .{}, .peers));
    try std.testing.expectError(error.MetadataSnapshotUnavailable, compact(source.ptr, .{}, .planning));
    try std.testing.expectError(error.Forbidden, call(source.ptr, tmp, .{}, checkpoint));
    try std.testing.expectError(error.MetadataSnapshotUnavailable, call(source.ptr, tmp, admin, attestation));
    for (&signed_reads) |*query| {
        try std.testing.expectError(error.MetadataSnapshotUnavailable, call(source.ptr, tmp, admin, query.*));
    }
    var invalid = native_route_requests[3];
    invalid.native_primary_backup_route.expected.range_id = 0;
    try std.testing.expectError(error.InvalidNativePrimaryReadiness, call(source.ptr, tmp, .{}, invalid));
    for (&native_route_requests) |*query| {
        try std.testing.expectError(error.MetadataSnapshotUnavailable, call(source.ptr, tmp, .{}, query.*));
    }
    for (&stale_retirement_requests) |*query| {
        try std.testing.expectError(error.MetadataSnapshotUnavailable, call(source.ptr, tmp, .{}, query.*));
    }
    for (&native_restore_requests) |*query| {
        try std.testing.expectError(error.Forbidden, call(source.ptr, tmp, .{}, query.*));
        try std.testing.expectError(error.MetadataSnapshotUnavailable, call(source.ptr, tmp, admin, query.*));
    }
    for (&managed_read_requests) |*query| {
        try std.testing.expectError(error.Forbidden, call(source.ptr, tmp, .{}, query.*));
        try std.testing.expectError(error.MetadataSnapshotUnavailable, call(source.ptr, tmp, admin, query.*));
    }
}

test "QuePaxa HTTP session compare marks only the matching proposal and preserves read failure evidence" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const adapter = antfly.metadata.quepaxa_catalog_http;
    const Driver = adapter.TestDriver;
    const group = 41;
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, @splat('4'));
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/sessions", .{cluster.dir.sub_path});
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var first = try catalog.Group(fixture.Group).open(&cluster.peers[0], &store, .enroll);
    try first.activate();
    const source = adapter.adminSource(&first);
    const call = source.vtable.system_catalog.?;
    const bytes = try Driver.sessionRecord.encode(tmp, .{ .changes = &.{.{ .key = "session", .expected = null, .value = "new" }} });
    const compare: Driver.catalogCall = .{ .transaction_session_compare = .{
        .identity = .{ .group = group, .incarnation = @splat('4') },
        .frame = try Driver.sessionWire.encodeBytes(tmp, bytes),
    } };
    var submitted = false;
    const request: antfly.public_api.operation.RequestContext = .{ .setting_admin = true, .sql_completion_submission = &submitted };
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, call(source.ptr, tmp, request, compare));
    try std.testing.expect(!submitted);
    for (&cluster.peers) |*peer| {
        peer.mutex.lockUncancelable(peer.io);
        defer peer.mutex.unlock(peer.io);
        peer.config.decoder_version = antfly.metadata.topology_protocol.transaction_sessions_version;
    }
    try std.testing.expectEqualStrings("true", try call(source.ptr, tmp, request, compare));
    try std.testing.expect(submitted);
    submitted = false;
    try std.testing.expectEqualStrings("false", try call(source.ptr, tmp, request, compare));
    try std.testing.expect(!submitted);

    // The next write wins its slot, but the owner cannot project it before
    // replying. The ingress must retain ambiguity and avoid a second proposal.
    const before = try first.readCut();
    const next = try Driver.sessionRecord.encode(tmp, .{ .changes = &.{.{ .key = "session", .expected = "new", .value = "updated" }} });
    var update = compare;
    update.transaction_session_compare.frame = try Driver.sessionWire.encodeBytes(tmp, next);
    const budget = first.max_entries;
    first.max_entries = 0;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, call(source.ptr, tmp, request, update));
    try std.testing.expect(submitted);
    first.max_entries = budget;
    var matched = false;
    const recovered = try first.captureSessionCompare(tmp, .{ .changes = &.{.{ .key = "session", .expected = "updated", .value = null }} }, &matched);
    try std.testing.expect(matched);
    try std.testing.expectEqual(before.index + 1, recovered.index);

    submitted = false;
    cluster.stop(1);
    cluster.stop(2);
    first.max_rounds = 2;
    try std.testing.expectError(error.MetadataSnapshotUnavailable, call(source.ptr, tmp, request, compare));
    try std.testing.expect(!submitted);
}

test "QuePaxa HTTP a fresh catalog mutation does not enter an occupied preferred slot" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const Driver = antfly.metadata.quepaxa_catalog_http.TestDriver;
    const group = 41;
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, @splat('4'));
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/preferred", .{cluster.dir.sub_path});
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var first = try Catalog.open(&cluster.peers[0], &store, .enroll);
    try first.activate();
    const cut = try first.readCut();
    const earlier: antfly.metadata.TransitionCommand = .{ .upsert_table = .{ .table_id = 7, .name = "earlier", .schema_json = relational_row_schema } };
    const next: antfly.metadata.TransitionCommand = .{ .upsert_table = .{ .table_id = 8, .name = "next", .schema_json = relational_row_schema } };

    // Even a request which acquired a read cut in time can expire
    // during encoding or while waiting for the mutation lock. Neither
    // form may retain a payload or clear an earlier submission witness.
    const before = first.peer.log.payloads.count();
    for ([_]bool{ false, true }) |prior| {
        var expired = prior;
        try std.testing.expectError(error.ProposalNotStarted, first.proposeFreshAfterObserved(null, cut, 92, next, &expired, 0));
        try std.testing.expectEqual(prior, expired);
        try std.testing.expectError(error.ProposalNotStarted, first.proposeJournaledAfterUntil(cut, next, &expired, 0));
        try std.testing.expectEqual(prior, expired);
        try std.testing.expectEqual(before, first.peer.log.payloads.count());
        try std.testing.expectEqual(cut.index, first.peer.log.committed);
    }

    // Stop after binding, before any recorder receives a vote. A later
    // caller may help this slot, but can never replace the first choice.
    const bytes = try antfly.metadata.encodeTransitionCommand(tmp, earlier);
    const pending = try first.peer.start(91, bytes);
    try std.testing.expectEqual(cut.index + 1, pending.proposal.slot.index);
    const value = fixture.Log.digest(91, bytes);
    const different = fixture.Log.digest(92, bytes);
    // A binding, or even a vote, is not a durable decision.
    try std.testing.expectError(error.Canceled, first.peer.resolveInterruptedFreshDecision(cut.index + 1, different, error.Canceled));
    const count = first.peer.log.payloads.count();
    const rounds = first.max_rounds;
    first.max_rounds = 0;
    var submitted = false;
    const context: antfly.public_api.operation.RequestContext = .{ .setting_admin = true, .sql_completion_submission = &submitted };
    for ([_]bool{ false, true }) |prior| {
        submitted = prior;
        try std.testing.expectError(error.MetadataMutationNotApplied, Driver.transitionAt(&first, context, cut, next));
        try std.testing.expectEqual(prior, submitted);
        try std.testing.expectError(error.MetadataMutationNotApplied, Driver.journaledAt(&first, context, cut, next));
        try std.testing.expectEqual(prior, submitted);
        try std.testing.expectEqual(count, first.peer.log.payloads.count());
        try std.testing.expectEqual(cut.index, first.peer.log.committed);
    }
    // Resume the original command, then admit the new one only on a
    // recaptured cut. Helping the other request grants no new authority.
    submitted = false;
    first.max_rounds = rounds;
    try std.testing.expectError(error.MetadataMutationNotApplied, Driver.transitionAt(&first, context, cut, next));
    try std.testing.expect(!submitted);
    try std.testing.expectEqual(count, first.peer.log.payloads.count());
    const current = try first.readCut();
    try std.testing.expectEqual(cut.index + 1, current.index);
    // Once a decision is durable, distinguish a lost response from a
    // competing command in that exact slot. Never wait for a busy driver.
    {
        try first.peer.mutex.lock(first.peer.io);
        defer first.peer.mutex.unlock(first.peer.io);
        try std.testing.expectError(error.QuorumUnavailable, first.peer.resolveInterruptedFreshDecision(current.index, different, error.QuorumUnavailable));
    }
    for ([_]anyerror{ error.Canceled, error.QuorumUnavailable, error.PayloadUnavailable, error.ProposalBudgetExhausted }) |failure| {
        try std.testing.expectEqual(current.index, try first.peer.resolveInterruptedFreshDecision(current.index, value, failure));
        try std.testing.expectError(error.PrefixChanged, first.peer.resolveInterruptedFreshDecision(current.index, different, failure));
        try std.testing.expectError(failure, first.peer.resolveInterruptedFreshDecision(current.index + 1, value, failure));
    }
    try std.testing.expectError(error.RecoveryRequired, first.peer.resolveInterruptedFreshDecision(current.index, value, error.RecoveryRequired));
    try std.testing.expect((try store.getTable(tmp, group, 7)) != null);
    try std.testing.expect((try store.getTable(tmp, group, 8)) == null);

    // Once this request can actually enter its own slot, interruption
    // remains ambiguous until its original decision is known.
    first.max_rounds = 0;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, Driver.transitionAt(&first, context, current, next));
    try std.testing.expect(submitted);
    first.max_rounds = rounds;
    const third: antfly.metadata.TransitionCommand = .{ .upsert_table = .{ .table_id = 9, .name = "third", .schema_json = relational_row_schema } };
    try std.testing.expectError(error.MetadataMutationNotApplied, Driver.transitionAt(&first, context, current, third));
    try std.testing.expect(submitted);
    const recovered = try first.readCut();
    try std.testing.expectEqual(current.index + 1, recovered.index);
    try std.testing.expect((try store.getTable(tmp, group, 8)) != null);
    try std.testing.expect((try store.getTable(tmp, group, 9)) == null);

    // A journaled operation also has a fresh nonce. Once it enters its
    // own slot it must retain the original slot-bound identity on recovery.
    first.max_rounds = 0;
    submitted = false;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, Driver.journaledAt(&first, context, recovered, third));
    try std.testing.expect(submitted);
    first.max_rounds = rounds;
    submitted = false;
    try std.testing.expectError(error.MetadataMutationNotApplied, Driver.journaledAt(&first, context, recovered, earlier));
    try std.testing.expect(!submitted);
    const last = try first.readCut();
    try std.testing.expectEqual(recovered.index + 1, last.index);
    try std.testing.expect((try store.getTable(tmp, group, 9)) != null);
}

test "QuePaxa HTTP named-type retry uses its catalog journal after voter recovery" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const adapter = antfly.metadata.quepaxa_catalog_http;
    const Call = adapter.TestDriver.catalogCall;
    const group = 41;
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, @splat('4'));
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const first_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/first", .{cluster.dir.sub_path});
    const second_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/second", .{cluster.dir.sub_path});
    var first_store = try MetadataStore.init(a, .{ .root_dir = first_path });
    defer first_store.deinit();
    var second_store = try MetadataStore.init(a, .{ .root_dir = second_path });
    defer second_store.deinit();
    var first = try Catalog.open(&cluster.peers[0], &first_store, .enroll);
    var second = try Catalog.open(&cluster.peers[1], &second_store, .enroll);
    try first.activate();

    const source = adapter.adminSource(&first);
    const call = source.vtable.system_catalog.?;
    var submitted = false;
    const context: antfly.public_api.operation.RequestContext = .{ .setting_admin = true, .sql_completion_submission = &submitted };
    const target: @FieldType(@FieldType(Call, "sql_type_mutate"), "target") = .{ .table = "journaled_enum" };
    const snapshot = try call(source.ptr, tmp, context, .{ .sql_type_snapshot = .{ .targets = &.{target} } });
    const Cut = struct { head: u64, incarnation: [16]u8, scopes: []const struct { namespace_id: u64 } };
    const cut = try std.json.parseFromSliceLeaky(Cut, tmp, snapshot, .{ .ignore_unknown_fields = true });
    const mutation: Call = .{ .sql_type_mutate = .{
        .admission = .{ .nonce = @splat(1), .head = cut.head },
        .target = target,
        .namespace_id = cut.scopes[0].namespace_id,
        .incarnation = cut.incarnation,
        .operation = .{ .create_enum = .{ .labels = &.{ "queued", "done" }, .owner = .auth_disabled } },
    } };
    const created = try call(source.ptr, tmp, context, mutation);
    try std.testing.expect(submitted);
    try std.testing.expectEqual(@as(u64, 1), first.system_catalog_proposals.snapshot().committed);
    const created_outcome = try std.json.parseFromSliceLeaky(struct { success: struct { identity: struct { id: u64 } } }, tmp, created, .{ .ignore_unknown_fields = true });
    try std.testing.expect(created_outcome.success.identity.id > 0);
    const index = try first.appliedIndex(group);
    const log = &cluster.logs[0];
    const position = try log.committedPosition(index);
    const payload = try log.fetch(tmp, position.value);
    defer payload.deinit(tmp);
    try std.testing.expectEqual(index, @as(u64, @intCast(payload.request >> 64)));
    try std.testing.expectEqual(position.value, fixture.Log.slotBoundDigest(payload.request, payload.bytes()));
    try std.testing.expectEqual(null, try log.committedRequest(payload.request));

    _ = try second.readCut();
    cluster.stop(0);
    cluster.stop(1);
    try cluster.recover(1);
    second = try Catalog.open(&cluster.peers[1], &second_store, .recover);
    const survivor = adapter.adminSource(&second);
    const before_retry = try second.readCut();
    submitted = false;
    try std.testing.expectEqualStrings(created, try survivor.vtable.system_catalog.?(survivor.ptr, tmp, context, mutation));
    try std.testing.expect(!submitted);
    try std.testing.expectEqual(before_retry.index, (try second.readCut()).index);
    try std.testing.expectEqual(null, try cluster.logs[1].committedRequest(payload.request));

    const command: antfly.metadata.TransitionCommand = .{ .upsert_table = .{ .table_id = 7, .name = "after_enum", .schema_json = relational_row_schema } };
    const later = try second.proposeAfter(before_retry, 2, command);
    _ = try second.waitForApplied(later);
    try std.testing.expect((try second_store.getTable(tmp, group, command.upsert_table.table_id)) != null);
    // Another local writer won while our preflight waited for the catalog
    // gate. This invocation has never reached consensus.
    submitted = false;
    try std.testing.expectError(error.MetadataMutationNotApplied, adapter.TestDriver.journaledAt(&second, context, before_retry, command));
    try std.testing.expect(!submitted);
    try std.testing.expectEqual(later.index, cluster.logs[1].committed);
    try std.testing.expectEqual(@as(u64, 1), second.other_journaled_proposals.snapshot().superseded);
    // Simulate missing the opportunistic preflight lock. A reserved command
    // would fail encoding if the mandatory check let a stale cut through.
    const reserved: antfly.metadata.TransitionCommand = .{ .initialize_metadata_incarnation = before_retry.incarnation };
    try std.testing.expectError(error.PrefixChanged, second.proposeJournaledAfter(before_retry, reserved));
    const current = try second.readCut();
    try std.testing.expectError(error.ReservedCatalogActivation, second.proposeJournaledAfterObserved(current, reserved, &submitted));
    try std.testing.expect(!submitted);
    try std.testing.expectError(error.ReservedCatalogActivation, second.proposeAfterObserved(null, current, 3, reserved, &submitted));
    try std.testing.expect(!submitted);
    var corrupt = current;
    corrupt.prefix[0] ^= 1;
    try std.testing.expectError(error.WrongCatalogCut, second.proposeJournaledAfter(corrupt, command));
    try second.applyStoreReportThrough(before_retry);
    var foreign = before_retry;
    foreign.incarnation[0] ^= 1;
    try std.testing.expect(!second.journaledCutSuperseded(foreign));
    try std.testing.expectError(error.WrongCatalogCut, second.proposeJournaledAfter(foreign, command));
    try std.testing.expect(!second.journaledCutSuperseded(try second.readCut()));
    {
        try second.peer.mutex.lock(second.peer.io);
        defer second.peer.mutex.unlock(second.peer.io);
        try std.testing.expect(!second.journaledCutSuperseded(before_retry));
    }
    const snapshot_bytes = try second.exportSnapshot(tmp);
    const path = try std.fmt.allocPrintSentinel(tmp, ".zig-cache/tmp/{s}/compact", .{cluster.dir.sub_path}, 0);
    var journal = try antfly.wal.WAL.open(path.ptr, .{ .backend = .lsm });
    defer journal.close();
    const staged = try second.stageCompactedWal(&journal, snapshot_bytes);
    var compacted = try fixture.Log.recoverCompactedVoter(tmp, &journal, cluster.configs[1], staged.cut, staged.compaction);
    defer compacted.deinit();
    try std.testing.expectError(error.SnapshotRequired, compacted.fetch(tmp, position.value));
    try std.testing.expect(try compacted.matchesCommittedSlotBound(index, position.value));
    try std.testing.expect(!try compacted.matchesCommittedSlotBound(later.index, later.value));
    try std.testing.expectEqual(null, try compacted.committedRequest(payload.request));
    try std.testing.expectEqual(later.index, (try compacted.committedRequest(2)).?.index);

    // Compact payloads while retaining the prefix and identified receipt.
    // An old cut cannot authorize fresh work, but replaying the exact
    // identified transition must still recover the original result.
    var peer: fixture.Group = .{
        .io = std.testing.io,
        .alloc = a,
        .log = &compacted,
        .config = cluster.peers[1].config,
        .transport = cluster.peers[1].transport,
    };
    var resumed = try Catalog.open(&peer, &second_store, .recover);
    try std.testing.expectError(error.PrefixChanged, resumed.proposeAfter(before_retry, 3, command));
    try std.testing.expectError(error.PrefixChanged, resumed.proposeJournaledAfter(before_retry, command));
    const replay = try resumed.proposeAfter(before_retry, 2, command);
    try std.testing.expectEqualDeep(later, replay);
    // A receipt alone cannot certify application on a recovering voter.
    try std.testing.expectError(error.SnapshotRequired, resumed.waitForApplied(replay));
    const applied = try resumed.appliedIndex(group);
    try compacted.confirmCompactedApplication(.{ .index = applied, .hash = try compacted.prefixHash(applied) });
    try std.testing.expectEqual(later.index, (try resumed.waitForApplied(replay)).applied_index);
    try std.testing.expectEqual(later.index, compacted.committed);
    try std.testing.expectEqual(null, try compacted.committedRequest(3));
}

test "QuePaxa HTTP security labels activate on a fresh catalog before the journal proposal" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const adapter = antfly.metadata.quepaxa_catalog_http;
    const Call = adapter.TestDriver.catalogCall;
    const group = 41;
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, @splat('e'));
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/labels", .{cluster.dir.sub_path});
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var first = try Catalog.open(&cluster.peers[0], &store, .enroll);
    try first.activate();
    const source = adapter.adminSource(&first);
    const call = source.vtable.system_catalog.?;
    var submitted = false;
    const context: antfly.public_api.operation.RequestContext = .{ .setting_admin = true, .sql_completion_submission = &submitted };
    const prepare: Call = .{ .sql_catalog_prepare = .{
        .nonce = @splat(31),
        .request = .{ .mutation = .{ .kind = .namespace, .action = .alter, .database = "default", .namespace = "public", .name = "public" } },
        .security_label = .{
            .target = .{ .database = "default", .namespace = "public", .table = "public" },
            .class = .namespace,
            .provider = "antfly",
            .label = "internal",
            .actor = .{ .session_user = .bootstrap, .credential = "" },
            .native_administrator = true,
        },
    } };
    try std.testing.expectError(error.Forbidden, call(source.ptr, tmp, .{}, prepare));
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, call(source.ptr, tmp, context, prepare));
    try std.testing.expect(!submitted);
    try std.testing.expectEqual(@as(u64, 0), first.system_catalog_proposals.snapshot().committed);
    for (&cluster.peers) |*peer| {
        peer.mutex.lockUncancelable(peer.io);
        defer peer.mutex.unlock(peer.io);
        peer.config.decoder_version = catalog.restore_activation_decoder_version;
    }

    const prepared = try call(source.ptr, tmp, context, prepare);
    const mutation: Call = .{ .sql_catalog_mutate = try std.json.parseFromSliceLeaky(@FieldType(Call, "sql_catalog_mutate"), tmp, prepared, .{}) };
    try std.testing.expectError(error.Forbidden, call(source.ptr, tmp, .{}, mutation));
    const created = try call(source.ptr, tmp, context, mutation);
    try std.testing.expect(submitted);
    const active = (try store.topologyActivation(group)).?;
    try std.testing.expect(active.satisfies(first.topologyActivation(antfly.metadata.topology_protocol.sql_security_labels_version)));
    const result = try std.json.parseFromSliceLeaky(adapter.TestDriver.catalogJournal.Outcome, tmp, created, .{});
    const identity = (try result.result()).identity orelse return error.MissingSecurityLabelIdentity;
    try std.testing.expectEqual(mutation.sql_catalog_mutate.sql_security_label.?.object.id, identity.id);
    submitted = false;
    const cut = try first.readCut();
    try std.testing.expectEqualStrings(created, try call(source.ptr, tmp, context, mutation));
    try std.testing.expect(!submitted);
    try std.testing.expectEqualDeep(cut, try first.readCut());
    try std.testing.expectEqual(@as(u64, 1), first.system_catalog_proposals.snapshot().committed);

    // Trust is installed by the deployment. Decoder activation must guard
    // the read even when no signing authority has been configured.
    var kernel = prepare;
    kernel.sql_catalog_prepare.nonce = @splat(32);
    kernel.sql_catalog_prepare.security_label.?.provider = "selinux";
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, call(source.ptr, tmp, context, kernel));
    const approval = antfly.metadata.topology_protocol.sql_selinux_approval_version;
    for (&cluster.peers) |*peer| {
        peer.mutex.lockUncancelable(peer.io);
        defer peer.mutex.unlock(peer.io);
        peer.config.decoder_version = approval;
    }
    try std.testing.expectError(error.SecurityLabelProviderNotLoaded, call(source.ptr, tmp, context, kernel));
    try std.testing.expect((try store.topologyActivation(group)).?.satisfies(first.topologyActivation(approval)));
    try std.testing.expect(!submitted);
    try std.testing.expectEqual(@as(u64, 1), first.system_catalog_proposals.snapshot().committed);
}

test "QuePaxa HTTP catalog recovers logical replication DDL and slot outcomes" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const adapter = antfly.metadata.quepaxa_catalog_http;
    const test_driver = adapter.TestDriver;
    const Call = test_driver.catalogCall;
    const group = 41;
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, @splat('8'));
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const first_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/first", .{cluster.dir.sub_path});
    const second_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/second", .{cluster.dir.sub_path});
    var first_store = try MetadataStore.init(a, .{ .root_dir = first_path });
    defer first_store.deinit();
    var second_store = try MetadataStore.init(a, .{ .root_dir = second_path });
    var second_store_open = true;
    defer if (second_store_open) second_store.deinit();
    var first = try Catalog.open(&cluster.peers[0], &first_store, .enroll);
    var second = try Catalog.open(&cluster.peers[1], &second_store, .enroll);
    try first.activate();
    const source = adapter.adminSource(&first);
    const call = source.vtable.system_catalog.?;
    const context: antfly.public_api.operation.RequestContext = .{ .setting_admin = true };
    const query: Call = .{ .sql_publication_capture_work = .{ .ddl = .{ .database = "default", .name = "docs_pub" } } };
    const DdlView = test_driver.publicationInstallation.DdlView;
    const cut = try std.json.parseFromSliceLeaky(DdlView, tmp, try call(source.ptr, tmp, context, query), .{});
    try std.testing.expect(cut.definition == null);
    const create: Call = .{ .sql_catalog_mutate = test_driver.catalogJournal.publicationCommand(cut.revision, .{
        .admission = .{ .head = cut.head, .nonce = @splat(7) },
        .incarnation = cut.incarnation,
        .database = query.sql_publication_capture_work.ddl.?.database,
        .database_id = cut.database_id,
        .name = query.sql_publication_capture_work.ddl.?.name,
        .operation = .{ .create_publication = .{ .owner = .auth_disabled, .all_tables = true, .tables = &.{}, .options = .{} } },
    }) };
    try std.testing.expectError(error.Forbidden, call(source.ptr, tmp, .{}, create));
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, call(source.ptr, tmp, context, create));
    for (&cluster.peers) |*peer| {
        peer.mutex.lockUncancelable(peer.io);
        defer peer.mutex.unlock(peer.io);
        peer.config.decoder_version = catalog.restore_activation_decoder_version;
    }
    const created = try call(source.ptr, tmp, context, create);
    const outcome = try std.json.parseFromSliceLeaky(test_driver.catalogJournal.Outcome, tmp, created, .{});
    try std.testing.expect(outcome.pending.identity.id > 0);

    const intent = try std.json.Stringify.valueAlloc(tmp, test_driver.logicalReplication.SubscriptionCreateIntent{
        .owner = .auth_disabled,
        .execution_actor = .{ .session_user = .bootstrap, .credential = "" },
        .connection = "host=localhost dbname=default",
        .publications = &.{"docs_pub"},
        .options = .{ .connect = false, .create_slot = false, .enabled = false, .copy_data = false, .slot_name = .none },
    }, .{});
    const prepare: Call = .{ .sql_catalog_prepare = .{
        .request = .{ .mutation = .{ .kind = .subscription, .action = .create, .name = "docs_sub", .source_json = intent } },
        .nonce = @splat(8),
    } };
    const prepared = try call(source.ptr, tmp, context, prepare);
    const subscribe: Call = .{ .sql_catalog_mutate = try std.json.parseFromSliceLeaky(@FieldType(Call, "sql_catalog_mutate"), tmp, prepared, .{}) };
    const subscribed = try call(source.ptr, tmp, context, subscribe);
    const subscription = try std.json.parseFromSliceLeaky(test_driver.catalogJournal.Outcome, tmp, subscribed, .{});
    try std.testing.expect((try subscription.result()).identity.?.id > 0);

    const slot: Call = .{ .sql_publication_slot_control = .{
        .realm = .{ .group_id = group, .incarnation = std.fmt.bytesToHex(cut.incarnation, .lower), .database_id = cut.database_id },
        .nonce = @splat(9),
        .observed_head = 0,
        .action = .{ .create_slot = .{ .database_id = cut.database_id, .name = "docs_slot", .snapshot = .nothing, .connection = @splat(2), .nonce = @splat(10) } },
    } };
    try std.testing.expectError(error.Forbidden, call(source.ptr, tmp, .{}, slot));
    const slotted = try call(source.ptr, tmp, context, slot);
    const slot_result = try std.json.parseFromSliceLeaky(test_driver.publicationJournal.ControlResult, tmp, slotted, .{});
    try std.testing.expectEqualStrings("docs_slot", slot_result.slot.reference.name);

    const old_owner = try first.claimWork(0);
    var scoped_read = context;
    scoped_read.metadata_work = old_owner;
    const revision: Call = .write_validation_revision;
    _ = try call(source.ptr, tmp, scoped_read, revision);
    const old_worker = adapter.catalogStatusSource(&first);
    const work_bytes = try old_worker.systemCatalog(tmp, scoped_read, .{ .sql_publication_capture_work = .{} });
    const work = try std.json.parseFromSliceLeaky(test_driver.publicationInstallation.Work, tmp, work_bytes, .{});
    const advance: Call = .{ .sql_publication_advance = .{
        .address = work.address,
        .incarnation = cut.incarnation,
        .expected_revision = work.revision,
        .action = .{ .bind = &.{} },
    } };
    _ = try second.readCut();
    cluster.stop(0);
    cluster.stop(1);
    second_store.deinit();
    second_store_open = false;
    try cluster.recover(1);
    second_store = try MetadataStore.init(a, .{ .root_dir = second_path });
    second_store_open = true;
    second = try Catalog.open(&cluster.peers[1], &second_store, .recover);
    const survivor = adapter.adminSource(&second);
    const recovered_call = survivor.vtable.system_catalog.?;
    const before_retry = try second.readCut();
    try std.testing.expectEqualStrings(created, try recovered_call(survivor.ptr, tmp, context, create));
    try std.testing.expectEqualStrings(subscribed, try recovered_call(survivor.ptr, tmp, context, subscribe));
    try std.testing.expectEqualStrings(slotted, try recovered_call(survivor.ptr, tmp, context, slot));
    try std.testing.expectEqual(before_retry.index, (try second.readCut()).index);
    const Worker = test_driver.publicationWorker;
    const NoOwners = struct {
        fn execute(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: Worker.Capture.Request, _: antfly.public_api.operation.RequestContext) !Worker.Receipt {
            return error.UnexpectedPublicationOwner;
        }
    };
    const driver: Worker.Driver = .{ .ptr = &second, .methods = .{ .execute = NoOwners.execute } };
    const next_owner = try second.claimWork(old_owner.generation);
    const before_stale = try second.readCut();
    try std.testing.expectError(error.Forbidden, recovered_call(survivor.ptr, tmp, context, advance));
    try std.testing.expectError(error.NotLeader, recovered_call(survivor.ptr, tmp, scoped_read, revision));
    scoped_read.metadata_work = next_owner;
    const active_revision = try recovered_call(survivor.ptr, tmp, scoped_read, revision);
    try std.testing.expectEqualStrings(active_revision, try recovered_call(survivor.ptr, tmp, context, revision));
    const worker_source = adapter.catalogStatusSource(&second);
    var paused = scoped_read;
    paused.metadata_work = old_owner;
    try std.testing.expectError(error.NotLeader, worker_source.systemCatalog(tmp, paused, advance));
    try std.testing.expectEqualDeep(before_stale, try second.readCut());
    var cursor: ?test_driver.publicationInstallation.Address = null;
    try Worker.step(tmp, worker_source, driver, &cursor, scoped_read);
    try std.testing.expectEqual(outcome.pending.identity.id, cursor.?.owner.id());
    cursor = null;
    try Worker.step(tmp, worker_source, driver, &cursor, scoped_read);
    const published = try recovered_call(survivor.ptr, tmp, context, create);
    const terminal = try std.json.parseFromSliceLeaky(test_driver.catalogJournal.Outcome, tmp, published, .{});
    try std.testing.expectEqual(outcome.pending.identity.id, (try terminal.result()).identity.?.id);
    const recovered = try std.json.parseFromSliceLeaky(DdlView, tmp, try recovered_call(survivor.ptr, tmp, context, query), .{});
    try std.testing.expect(recovered.definition.?.active);
    try std.testing.expectEqual(outcome.pending.identity.id, recovered.definition.?.id);
}

test "QuePaxa HTTP catalog recovers guarded relation changes and index publication decisions" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const adapter = antfly.metadata.quepaxa_catalog_http;
    const Call = adapter.TestDriver.catalogCall;
    const publication = adapter.TestDriver.indexPublication;
    const group = 41;
    const table: antfly.metadata.TableRecord = .{ .table_id = 7, .name = "docs", .schema_json = "{}", .requires_statement_timeline = true };
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, "11111111111111111111111111111111".*);
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const first_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/first", .{cluster.dir.sub_path});
    const second_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/second", .{cluster.dir.sub_path});
    var first_store = try MetadataStore.init(a, .{ .root_dir = first_path });
    defer first_store.deinit();
    var second_store = try MetadataStore.init(a, .{ .root_dir = second_path });
    defer second_store.deinit();
    var first = try Catalog.open(&cluster.peers[0], &first_store, .enroll);
    var second = try Catalog.open(&cluster.peers[1], &second_store, .enroll);
    try first.activate();
    const cut = try first.readCut();
    try std.testing.expectError(error.WrongCatalogCut, first.propose(3, .{ .complete_relational_index_source = "{}" }));
    try std.testing.expectError(error.ApplicationDecoderUnavailable, first.proposeAfter(cut, 3, .{ .complete_relational_index_source = "{}" }));
    const create: antfly.metadata.TransitionCommand = .{ .apply_table_topology = .{ .create = .{
        .expected_transition_generation = 0,
        .table = table,
        .ranges = &.{.{ .group_id = 302, .range_id = 302, .table_id = table.table_id, .start_key = "" }},
    } } };
    // A committed command without the requirement advances the prefix but
    // cannot install a table or any of its ranges.
    var unmarked = create;
    unmarked.apply_table_topology.create.table.requires_statement_timeline = false;
    const declined = try first.proposeAfter(cut, 4, unmarked);
    _ = try first.waitForApplied(declined);
    try std.testing.expectEqual(null, try first_store.getTable(tmp, group, table.table_id));
    try std.testing.expectEqual(null, try first_store.getRange(tmp, group, 302));
    advertiseStatementDecoder(&cluster);
    try std.testing.expectError(error.PrefixChanged, first.proposeAfter(try first.readCut(), 1, create));
    const created = try first.proposeAfter(try first.readCut(), 1, create);
    _ = try first.waitForApplied(created);
    var schema_digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(table.schema_json, &schema_digest, .{});
    const describe: Call = .{ .relation_description_mutate = .{
        .guard = .{
            .target = .{ .name = table.name },
            .logical_table = table.name,
            .owner = .{ .table_id = table.table_id, .schema_version = 0, .schema_digest = schema_digest, .kind = .table },
            .incarnation = @splat(0),
            .qualified_table = true,
        },
        .description = "Committed table comment",
    } };
    const source = adapter.adminSource(&first);
    const call = source.vtable.system_catalog.?;
    try std.testing.expectError(error.Forbidden, call(source.ptr, tmp, .{}, describe));

    {
        const completion_authority: antfly.public_api.operation.RequestContext = .{ .fk_generation_publication_authority = true };
        const completion: Call = .{ .sql_completion_reference_mutate = .{
            .managed = true,
            .reference_id = @splat(8),
            .owner = .{ .table_id = table.table_id, .schema_version = 1, .kind = .fk_generation, .publication_id = @splat(9) },
            .action = .prepare,
        } };
        const read_reference: Call = .{ .sql_completion_reference = completion.sql_completion_reference_mutate.reference_id };
        try std.testing.expectError(error.Forbidden, call(source.ptr, tmp, .{}, completion));
        try std.testing.expectEqualStrings("true", try call(source.ptr, tmp, completion_authority, .sql_completion_ready));
        try std.testing.expectEqualStrings("true", try call(source.ptr, tmp, completion_authority, completion));

        const follower = adapter.adminSource(&second);
        const read_on_follower = follower.vtable.system_catalog.?;
        const prepared = try read_on_follower(follower.ptr, tmp, completion_authority, read_reference);
        const Completion = struct { record: ?struct { complete: bool } };
        const prepared_state = try std.json.parseFromSliceLeaky(Completion, tmp, prepared, .{ .ignore_unknown_fields = true });
        try std.testing.expect(!prepared_state.record.?.complete);

        var terminal = completion;
        terminal.sql_completion_reference_mutate.action = .complete;
        _ = try call(source.ptr, tmp, completion_authority, terminal);
        const completed = try read_on_follower(follower.ptr, tmp, completion_authority, read_reference);
        const completed_state = try std.json.parseFromSliceLeaky(Completion, tmp, completed, .{ .ignore_unknown_fields = true });
        try std.testing.expect(completed_state.record.?.complete);

        terminal.sql_completion_reference_mutate.action = .acknowledge;
        _ = try call(source.ptr, tmp, completion_authority, terminal);
        try std.testing.expectEqualStrings("{\"record\":null,\"physical_name\":null}", try read_on_follower(follower.ptr, tmp, completion_authority, read_reference));
    }

    const context: antfly.public_api.operation.RequestContext = .{ .setting_admin = true };
    const Result = struct { schema_version: u32, stamp: ?antfly.metadata.api.CatalogMutationStamp };
    // This is the first guarded replacement. A lagging voter must block
    // activation, and the same request can proceed once it catches up.
    const naming = antfly.metadata.topology_protocol.constraint_occupancy_decoder_version;
    {
        const last = &cluster.peers[2];
        CatalogProbe.decoder(last, naming - 1);
        defer CatalogProbe.decoder(last, antfly.metadata.topology_protocol.statement_version);
        try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, call(source.ptr, tmp, context, describe));
        if (try first_store.topologyActivation(group)) |active| try std.testing.expect(active.version < naming);
    }
    const description_json = try call(source.ptr, tmp, context, describe);
    try std.testing.expect((try first_store.topologyActivation(group)).?.version >= naming);
    const described = try std.json.parseFromSliceLeaky(Result, tmp, description_json, .{});
    try std.testing.expectEqual(@as(u32, 0), described.schema_version);
    try std.testing.expectEqual((try first_store.latestCheckpoint(group)).?.commit_index, described.stamp.?.index);

    const change: Call = .{ .relation_schema_mutate = .{
        .guard = describe.relation_description_mutate.guard,
        .schema_json = "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\"}}}}",
    } };
    const changed_json = try call(source.ptr, tmp, context, change);
    const changed = try std.json.parseFromSliceLeaky(Result, tmp, changed_json, .{});
    try std.testing.expectEqual(@as(u32, 1), changed.schema_version);
    try std.testing.expect(changed.stamp.?.index > described.stamp.?.index);
    try std.testing.expectError(error.CatalogGenerationChanged, call(source.ptr, tmp, context, change));

    var index_plan = try publication.testing.plan(tmp);
    index_plan.before.name = "items";
    index_plan.after.name = "items";
    const indexed = try first.proposeAfter(try first.readCut(), 2, .{ .apply_table_topology = .{ .create = .{
        .expected_transition_generation = 0,
        .table = index_plan.before,
        .ranges = &.{index_plan.owners[0].range},
    } } });
    _ = try first.waitForApplied(indexed);

    const original_worker = try first.claimWork(0);
    const receipt_count = first.peer.log.indexedRequestCount();
    var prefer_gc = false;
    for (0..32) |_| {
        const result = first.reconcileRelations(&prefer_gc, antfly.platform_time.monotonicNs(), .{ .metadata_work = original_worker }) catch |err| switch (err) {
            error.CatalogPublicationProofPending, error.ResourceTemporarilyUnavailable => continue,
            else => return err,
        };
        if (result == .idle) break;
    } else return error.TestRelationCatalogDidNotSettle;
    try std.testing.expect(first.peer.log.committed > indexed.index);
    try std.testing.expectEqual(receipt_count, first.peer.log.indexedRequestCount());
    try std.testing.expectEqual(indexed.index, (try first.waitForApplied(indexed)).applied_index);
    const owners = try first_store.resolveSystemCatalogIdentities(tmp, group, .{ .relations = &.{.{ .name = table.name }} });
    const bound = owners.relations[0] orelse return error.TestMissingRelation;
    const prepare: Call = .{ .constraint_name_prepare = .{
        .guard = .{
            .target = .{ .name = table.name },
            .logical_table = bound.logical_table,
            .owner = bound.owner,
            .incarnation = owners.relation_epoch.?.incarnation,
        },
        .fragment_json = "{\"checks\":[{\"name\":\"anonymous\",\"expression\":{\"op\":\"literal\",\"value\":true}}]}",
        .generated_name = "anonymous",
    } };
    try std.testing.expectError(error.Forbidden, call(source.ptr, tmp, .{}, prepare));
    const names_bytes = try call(source.ptr, tmp, context, prepare);
    const Names = struct {
        admission: struct { namespace_id: u64, names: []const struct { name: []const u8, kind: []const u8 } },
    };
    const names = try std.json.parseFromSliceLeaky(Names, tmp, names_bytes, .{ .ignore_unknown_fields = true });
    try std.testing.expectEqual(@as(usize, 1), names.admission.names.len);
    try std.testing.expectEqualStrings("check", names.admission.names[0].kind);
    const occupied = try std.fmt.allocPrint(tmp, "{{\"checks\":[{{\"name\":\"{s}\",\"expression\":{{\"op\":\"literal\",\"value\":true}}}}]}}", .{names.admission.names[0].name});
    var named_guard = prepare.constraint_name_prepare.guard;
    named_guard.constraint_name_admission = .{
        .namespace_id = names.admission.namespace_id,
        .names = &.{.{ .name = names.admission.names[0].name, .kind = .check }},
    };
    const check: Call = .{ .constraint_name_check = .{ .guard = named_guard, .schema_json = occupied } };
    try std.testing.expectEqualStrings("true", try call(source.ptr, tmp, context, check));
    const index_owners = try first_store.resolveSystemCatalogIdentities(tmp, group, .{ .relations = &.{.{ .name = "items" }} });
    index_plan.table_guard.owner = (index_owners.relations[0] orelse return error.TestMissingRelation).owner;
    index_plan.table_guard.incarnation = index_owners.relation_epoch.?.incarnation;
    const prepare_index: Call = .{ .relational_index_prepare = .{ .guard = index_plan.table_guard, .index_name = index_plan.index_name } };
    try std.testing.expectError(error.Forbidden, call(source.ptr, tmp, context, prepare_index));
    const index_context: antfly.public_api.operation.RequestContext = .{ .setting_admin = true, .index_publication_authority = true };
    const prepared_bytes = try call(source.ptr, tmp, index_context, prepare_index);
    const prepared = try std.json.parseFromSliceLeaky(publication.PrepareCut, tmp, prepared_bytes, .{});
    try prepared.requireRequest(tmp, prepare_index.relational_index_prepare);
    try std.testing.expectEqual(.raft, prepared.authority);
    const begin: Call = .{ .relational_index_begin = .{
        .metadata_incarnation = prepared.metadata_incarnation,
        .begin = .{ .plan = index_plan, .expected_head = prepared.expected_head },
    } };
    var prepared_plan = try index_plan.prepare(tmp);
    defer prepared_plan.deinit();
    const admission = try begin.relational_index_begin.observation(&prepared_plan);
    const began_bytes = try call(source.ptr, tmp, index_context, begin);
    const began = try std.json.parseFromSliceLeaky(publication.AdmissionStatus, tmp, began_bytes, .{});
    try std.testing.expect(try began.isAdmitted(admission));
    const credentials: adapter.TestDriver.indexAuth = .{ .secret = "index-worker-fixture-secret-012345", .issuer = "index-worker-fixture" };

    var coordinator: adapter.TestDriver.publicationScheduler = .{};
    defer coordinator.deinit(first.peer.io);
    try std.testing.expect(try adapter.reconcilePublication(&first, original_worker, &coordinator, credentials, null, .none));
    try std.testing.expectEqual(original_worker.generation, coordinator.indices.authority.?.writer_generation);
    var discovered = false;
    for (coordinator.indices.jobs) |job| discovered = discovered or job != null;
    try std.testing.expect(discovered);
    const final_cut = try first.readCut();

    cluster.stop(0);
    const recovered = recovered: {
        for (0..32) |_| {
            break :recovered second.readCut() catch |err| switch (err) {
                error.CatalogPublicationProofPending, error.ResourceTemporarilyUnavailable => continue,
                else => return err,
            };
        }
        return error.TestRelationCatalogDidNotSettle;
    };
    try std.testing.expectEqualDeep(final_cut, recovered);
    const survivor = adapter.adminSource(&second);
    const survivor_call = survivor.vtable.system_catalog.?;
    const seen = try survivor_call(survivor.ptr, tmp, index_context, .{ .relational_index_admission_status = admission });
    const persisted = try std.json.parseFromSliceLeaky(publication.AdmissionStatus, tmp, seen, .{});
    try std.testing.expect(try persisted.isAdmitted(admission));
    const cancel: publication.CancelDecision = .{
        .table_id = admission.table_id,
        .id = admission.id,
        .expected_revision = persisted.head.?.revision,
        .failure = .requested,
        .expected = .{ .metadata_incarnation = admission.metadata_incarnation, .plan_digest = admission.plan_digest },
    };
    const successor_worker = try second.claimWork(original_worker.generation);
    var stale_worker = adapter.TestDriver.indexWorker(&second, original_worker, credentials, index_context);
    try std.testing.expectError(error.NotLeader, stale_worker.systemCatalog(tmp, index_context, .{ .relational_index_cancel = cancel }));
    var worker = adapter.TestDriver.indexWorker(&second, successor_worker, credentials, index_context);
    const canceled_bytes = try worker.systemCatalog(tmp, index_context, .{ .relational_index_cancel = cancel });
    const canceled = try std.json.parseFromSliceLeaky(publication.CancellationStatus, tmp, canceled_bytes, .{});
    try std.testing.expect(try canceled.isCanceled(cancel));
    const canceled_status = try survivor_call(survivor.ptr, tmp, index_context, .{ .relational_index_cancel_status = cancel });
    try std.testing.expectEqualStrings(canceled_bytes, canceled_status);
    const stored = (try second_store.getTable(tmp, group, table.table_id)).?;
    try std.testing.expectEqualStrings(describe.relation_description_mutate.description, stored.description);
    try std.testing.expect(std.mem.indexOf(u8, stored.schema_json, "\"document_schemas\"") != null);
}

test "QuePaxa HTTP catalog fences SQL notification reclamation after an owner handoff" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const adapter = antfly.metadata.quepaxa_catalog_http;
    const Driver = adapter.TestDriver;
    const journal = Driver.notifications;
    const locks = Driver.sqlLocks;
    const group = 41;
    const incarnation = "11111111111111111111111111111111".*;
    const scope: journal.Scope = .{ .group = group, .incarnation = @splat(0x11), .database = 1 };
    const request: antfly.public_api.operation.RequestContext = .{ .setting_admin = true };
    const actor: locks.prepared.Actor = .{ .session_user = .bootstrap, .credential = "" };
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, incarnation);
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const first_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/notifications-first", .{cluster.dir.sub_path});
    const second_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/notifications-second", .{cluster.dir.sub_path});
    var first_store = try MetadataStore.init(a, .{ .root_dir = first_path });
    defer first_store.deinit();
    var second_store = try MetadataStore.init(a, .{ .root_dir = second_path });
    defer second_store.deinit();
    var first = try Catalog.open(&cluster.peers[0], &first_store, .enroll);
    var second = try Catalog.open(&cluster.peers[1], &second_store, .enroll);
    try first.activate();
    const activation = try std.json.Stringify.valueAlloc(tmp, first.topologyActivation(catalog.table_topology_version), .{});
    const enabled = try first.propose(1, .{ .activate_topology_protocol = activation });
    _ = try first.waitForApplied(enabled);
    _ = try second.waitForApplied(enabled);

    // Seed the same ready notification checkpoint in both mounted stores.
    // With no listener retaining the block, the shared work scan can reclaim it.
    const plan: journal.types.Plan = .{
        .connection = @splat('a'),
        .generation = 1,
        .sender_pid = 42,
        .commands = &.{.{ .notify = .{ .channel = "events", .payload = "ready" } }},
    };
    for ([_]*MetadataStore{ &first_store, &second_store }) |store| {
        var txn = try store.store.beginWriteTxn();
        errdefer txn.abort();
        try journal.reserve(tmp, &txn, scope, @splat(1), @splat(2), plan);
        try journal.commit(tmp, &txn, scope, @splat(1), @splat(2), plan);
        try journal.ready(tmp, &txn, scope, @splat(1), @splat(2), plan);
        try txn.commit();
    }

    const original = try first.claimWork(0);
    var source = Driver.workerSource(&first, original, request);
    const CatalogCall = @typeInfo(@TypeOf(antfly.metadata.http_client.MetadataHttpClient.readSystemCatalog)).@"fn".param_types[2].?;
    const probe: CatalogCall = .{ .sql_lock_read = .{
        .incarnation = scope.incarnation,
        .standalone = false,
        .actor = actor,
        .database = 0,
        .notification_work = .{},
    } };
    const observed = try source.systemCatalog(tmp, request, probe);
    const cut = try std.json.parseFromSliceLeaky(locks.Snapshot, tmp, observed, .{});
    try std.testing.expect(cut.notification_capable);
    try std.testing.expectEqualDeep(scope, cut.notification_work.?.scope.?);
    const command: locks.Request = .{
        .admission = .{ .head = cut.head, .nonce = @splat(3) },
        .incarnation = scope.incarnation,
        .standalone = false,
        .actor = actor,
        .database = scope.database,
        .backend = .{ .incarnation = scope.incarnation, .id = @splat(1), .fence = 1 },
        .operation = .{ .notification_gc = .{ .scope = scope, .steps = 4 } },
    };
    const owner = try second.claimWork(original.generation);
    const before = try second.readCut();
    const admin = adapter.adminSource(&second);
    try std.testing.expectError(error.NotLeader, admin.vtable.system_catalog.?(admin.ptr, tmp, request, .{ .sql_lock_mutate = command }));
    try std.testing.expectError(error.NotLeader, source.systemCatalog(tmp, request, .{ .sql_lock_mutate = command }));
    try std.testing.expectEqualDeep(before, try second.readCut());

    // Resume the paused command on its original voter with the journal
    // untouched. Neither node equality nor a reused numeric generation
    // from another incarnation is sufficient to authorize reclamation.
    const returned = try first.claimWork(owner.generation);
    const unchanged = try first.readWorkCut(returned);
    var submitted = false;
    var controlled = request;
    controlled.sql_completion_submission = &submitted;
    try std.testing.expectError(error.NotLeader, source.systemCatalog(tmp, controlled, .{ .sql_lock_mutate = command }));
    var foreign = returned;
    foreign.incarnation[0] ^= 1;
    var stale = Driver.workerSource(&first, foreign, controlled);
    var active = Driver.workerSource(&first, returned, controlled);
    try std.testing.expectError(error.NotLeader, source.systemCatalog(tmp, request, probe));
    try std.testing.expectError(error.NotLeader, stale.systemCatalog(tmp, request, probe));
    _ = try active.systemCatalog(tmp, request, probe);
    try std.testing.expect(try active.currentAuthority() != null);
    try std.testing.expect(try source.currentAuthority() == null);
    try std.testing.expect(try stale.currentAuthority() == null);
    try std.testing.expectError(error.NotLeader, stale.systemCatalog(tmp, controlled, .{ .sql_lock_mutate = command }));
    try std.testing.expect(!submitted);
    try std.testing.expectEqualDeep(unchanged, try first.readWorkCut(returned));
    {
        var txn = try first_store.store.beginReadTxn();
        defer txn.abort();
        try std.testing.expect((try journal.head(tmp, &txn, scope)).used > 0);
    }
    const fresh = try second.claimWork(returned.generation);
    var sql: Driver.SqlState = .{};
    try adapter.maintenanceHost(&second, null).execute(.sql_notifications, &sql, fresh);
    const reclaimed = try second.readCut();
    try std.testing.expectEqual(fresh.generation + 1, reclaimed.index);
    try std.testing.expectEqual(reclaimed.index, try first.readBarrier());
    for ([_]*MetadataStore{ &first_store, &second_store }) |store| {
        var txn = try store.store.beginReadTxn();
        defer txn.abort();
        const state = try journal.head(tmp, &txn, scope);
        try std.testing.expectEqual(0, state.used);
        try std.testing.expectEqual(state.next, state.oldest);
        try std.testing.expectEqualDeep(journal.Work{}, try journal.readWork(tmp, &txn, group, scope.incarnation, null));
    }
}

test "QuePaxa HTTP fences privacy publication when ownership returns to the original worker" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const group = 41;
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, @splat('7'));
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const first_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/privacy-first", .{cluster.dir.sub_path});
    const second_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/privacy-second", .{cluster.dir.sub_path});
    var first_store = try MetadataStore.init(a, .{ .root_dir = first_path });
    defer first_store.deinit();
    var second_store = try MetadataStore.init(a, .{ .root_dir = second_path });
    defer second_store.deinit();
    var first = try Catalog.open(&cluster.peers[0], &first_store, .enroll);
    var second = try Catalog.open(&cluster.peers[1], &second_store, .enroll);
    try first.activate();
    const owner = try first.claimWork(0);
    const source = antfly.metadata.quepaxa_catalog_http.catalogStatusSource(&first).forHostedSessions(false);
    const features = antfly.metadata_api.catalog_capabilities;
    const hosted = antfly.metadata.quepaxa_catalog_http.catalogStatusSource(&first);
    try std.testing.expectEqual(features.hosted(true), features.advertised(hosted));
    try std.testing.expectEqual(features.hosted(false), features.advertised(source));
    // Both hosted profiles use the ordinary catalog dispatcher for join
    // finalizer hints. Shared handlers are exercised against real voters.
    try std.testing.expect(try hosted.upsertJoinShuffleLease(.{ .job_id = 17, .owner_group_id = 29, .expires_at_ms = std.math.maxInt(u64) }));
    const hint = (try source.getJoinShuffleLease(17)).?;
    try std.testing.expectEqual(@as(u64, 29), hint.owner_group_id);
    try std.testing.expect(try source.removeJoinShuffleLease(17));
    try std.testing.expectEqual(null, try hosted.getJoinShuffleLease(17));
    const paused = (try source.privacyAuthority()).?;
    try std.testing.expectEqualDeep(owner, paused.replicated);
    const successor = try second.claimWork(paused.generation());
    try std.testing.expectEqual(null, try source.privacyAuthority());
    const resumed = try first.claimWork(successor.generation);
    try std.testing.expectEqualDeep(resumed, (try source.privacyAuthority()).?.replicated);
    const cut = try first.readWorkCut(resumed);
    const table: antfly.metadata.TableRecord = .{ .table_id = 7, .name = "docs" };
    try std.testing.expectError(error.NotLeader, source.replacePrivacyDefinition(paused, table, table));
    var restored = resumed;
    restored.incarnation[0] ^= 1;
    // Authorization must happen before decoding the checkpoint, including
    // after an ABA handoff or when the numeric group id is reused.
    for ([_]@TypeOf(resumed){ paused.replicated, restored }) |stale| {
        var submitted = false;
        try std.testing.expectError(error.NotLeader, hosted.compareAndSetBackupCohort(
            tmp,
            .{ .job_id = 1, .expected_revision = 3, .value = "{}" },
            .{ .setting_admin = true, .metadata_work = stale, .sql_completion_submission = &submitted },
        ));
        try std.testing.expect(!submitted);
    }
    try std.testing.expectError(error.NotLeader, source.replacePrivacyDefinition(.{ .replicated = restored }, table, table));
    const binding = antfly.metadata.quepaxa_restore_jobs.Store(Catalog).persistence(&first);
    const checkpoints = (try binding.workAuthority()).?;
    try std.testing.expectError(error.NotLeader, binding.job_state.compareExchange("privacy/g", null, "cursor", resumed.generation));
    try std.testing.expectError(error.NotLeader, checkpoints.publishPrivacyCheckpoint(paused.replicated, "privacy/g", null, "cursor"));
    try std.testing.expectError(error.NotLeader, checkpoints.publishPrivacyCheckpoint(restored, "privacy/g", null, "cursor"));
    try std.testing.expectEqualDeep(cut, try first.readWorkCut(resumed));
    try std.testing.expect(try checkpoints.publishPrivacyCheckpoint(resumed, "privacy/g", null, "cursor"));
}

test "QuePaxa HTTP fences agent job publication after a catalog owner handoff" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const group = 41;
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, @splat('7'));
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const first_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/agent-first", .{cluster.dir.sub_path});
    const second_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/agent-second", .{cluster.dir.sub_path});
    var first_store = try MetadataStore.init(a, .{ .root_dir = first_path });
    defer first_store.deinit();
    var second_store = try MetadataStore.init(a, .{ .root_dir = second_path });
    defer second_store.deinit();
    var first = try Catalog.open(&cluster.peers[0], &first_store, .enroll);
    var second = try Catalog.open(&cluster.peers[1], &second_store, .enroll);
    try first.activate();
    const before_claim = try first.readCut();
    const owner = try first.claimWork(0);
    const key = "documents/agents:research:rsj_0123456789abcdef0123456789abcdef";
    const value = "{\"owner\":\"alice\",\"state\":\"queued\"}";
    const command: antfly.metadata.TransitionCommand = .{ .compare_and_set_job_state = .{ .key = key, .expected_hash = "", .value = value } };
    try std.testing.expectError(error.NotLeader, first.propose(6, command));
    try std.testing.expectError(error.ApplicationDecoderUnavailable, first.publishWork(owner, 7, command));
    for (&cluster.peers) |*peer| {
        try peer.mutex.lock(peer.io);
        defer peer.mutex.unlock(peer.io);
        peer.config.decoder_version = antfly.metadata.topology_protocol.job_state_delete_version;
    }
    try std.testing.expectError(error.PrefixChanged, first.ensureJobStateReadyAt(before_claim));
    try std.testing.expect(try first.ensureJobStateReadyAt(try first.readWorkCut(owner)));
    const paused = try first.readWorkCut(owner);
    const successor = try second.claimWork(owner.generation);
    const live_cut = try second.readWorkCut(successor);
    const Jobs = antfly.metadata.quepaxa_restore_jobs.Store(Catalog);
    const old_worker = (try Jobs.persistence(&first).workAuthority()).?;
    const new_worker = (try Jobs.persistence(&second).workAuthority()).?;
    try std.testing.expectError(error.NotLeader, first.publishWorkAfter(owner, paused, 7, command));
    try std.testing.expectError(error.NotLeader, old_worker.publish(owner, key, null, value));
    try std.testing.expectEqualDeep(live_cut, try second.readWorkCut(successor));
    try std.testing.expectEqual(null, try second_store.getJobState(tmp, group, key));
    try std.testing.expect(try new_worker.publish(successor, key, null, value));
    const published = try second.readWorkCut(successor);
    try std.testing.expect(!try new_worker.publish(successor, key, null, value));
    try std.testing.expectEqualDeep(published, try second.readWorkCut(successor));
    _ = try first.readBarrier();
    try std.testing.expectEqualStrings(value, (try first_store.getJobState(tmp, group, key)).?);
    try std.testing.expectEqualStrings(value, (try second_store.getJobState(tmp, group, key)).?);

    // Returning authority to the same node must not revive an old token
    // even if the caller pairs it with a fresh, otherwise valid read cut.
    const returned = try first.claimWork(successor.generation);
    first.peer.config.batch_read_probes = true;
    const current = try first.readWorkCut(returned);
    const rounds = first.peer.read_probes.rounds;
    var submitted = false;
    var next = command;
    const next_key = "documents/agents:research:rsj_0123456789abcdef0123456789abcdee";
    next.compare_and_set_job_state.key = next_key;
    try std.testing.expectError(error.NotLeader, first.proposeAfterObserved(owner, current, 81, next, &submitted));
    // A logical compare may follow unrelated slots, never a worker
    // handoff. Reject the assignment or cut before decoding the payload.
    try std.testing.expectError(error.NotLeader, first.proposeComparedAtApply(owner, current, 81, .{ .checkpoint_publication = "" }, &submitted));
    var forged = current;
    forged.prefix[0] ^= 1;
    try std.testing.expectError(error.WrongCatalogCut, first.proposeAfterObserved(returned, forged, 81, next, &submitted));
    try std.testing.expectError(error.WrongCatalogCut, first.proposeComparedAtApply(null, forged, 81, .{ .checkpoint_publication = "" }, &submitted));
    var foreign = current;
    foreign.incarnation[0] ^= 1;
    try std.testing.expectError(error.WrongCatalogCut, first.proposeComparedAtApply(null, foreign, 81, .{ .checkpoint_publication = "" }, &submitted));
    const Command = antfly.metadata.quepaxa_catalog_http.TestDriver.CheckpointCommand;
    const probe: Command = .{ .inspect = .{ .ref = .{ .data_group = 2, .operation = @splat(1) } } };
    const inspection = try std.json.Stringify.valueAlloc(tmp, probe, .{});
    try std.testing.expectError(error.CheckpointActivationChanged, first.proposeComparedAtApply(null, current, 81, .{ .checkpoint_publication = inspection }, &submitted));
    // This group has no checkpoint decoder activation. Admission must
    // validate the historic prefix before reaching that decoder check.
    // No decision contents are authoritative before activation.
    var publish = std.mem.zeroes(@FieldType(Command, "publish"));
    publish.ref = probe.inspect.ref;
    const unactivated = try std.json.Stringify.valueAlloc(tmp, Command{ .publish = publish }, .{});
    try std.testing.expectError(error.ApplicationDecoderUnavailable, first.proposeComparedAtApply(null, paused, 81, .{ .checkpoint_publication = unactivated }, &submitted));
    try std.testing.expect(!submitted);
    try std.testing.expectEqual(null, try first_store.getJobState(tmp, group, next_key));
    const receipt = try first.proposeAfterObserved(returned, current, 81, next, &submitted);
    try std.testing.expect(submitted);
    try std.testing.expectEqual(current.index + 1, receipt.index);
    // The conditional successor still requires a write quorum. No second
    // read quorum is needed between the original work read and submission.
    try std.testing.expectEqual(rounds, first.peer.read_probes.rounds);
    _ = try first.waitForApplied(receipt);
    try std.testing.expectEqualStrings(value, (try first_store.getJobState(tmp, group, next_key)).?);
}

test "QuePaxa HTTP fences abandoned temporary namespace retirement after a catalog owner handoff" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const adapter = antfly.metadata.quepaxa_catalog_http;
    const Driver = adapter.TestDriver;
    const group = 41;
    const incarnation = "11111111111111111111111111111111".*;
    const context: antfly.public_api.operation.RequestContext = .{};
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, incarnation);
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const first_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/temporary-first", .{cluster.dir.sub_path});
    const second_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/temporary-second", .{cluster.dir.sub_path});
    var first_store = try MetadataStore.init(a, .{ .root_dir = first_path });
    defer first_store.deinit();
    var second_store = try MetadataStore.init(a, .{ .root_dir = second_path });
    defer second_store.deinit();
    var first = try Catalog.open(&cluster.peers[0], &first_store, .enroll);
    var second = try Catalog.open(&cluster.peers[1], &second_store, .enroll);
    try first.activate();
    _ = try second.readBarrier();
    for ([_]*MetadataStore{ &first_store, &second_store }) |store| {
        const resources = try Driver.temporaryNamespace.install(store, tmp, group);
        try Driver.temporaryNamespace.endOwner(store, tmp, group, resources[0]);
    }
    const query: Driver.catalogCall = .{ .sql_relation_boot_read = .{ .temporary_abandonment = .{} } };
    const admin = adapter.adminSource(&first);
    const call = admin.vtable.system_catalog.?;
    try std.testing.expectError(error.Forbidden, call(admin.ptr, tmp, context, query));
    try std.testing.expectEqual(null, try first_store.topologyActivation(group));
    const page = try call(admin.ptr, tmp, .{ .setting_admin = true }, query);
    try std.testing.expectEqual(antfly.metadata.topology_protocol.sql_relation_persistence_version, (try first_store.topologyActivation(group)).?.version);
    const next = try std.json.parseFromSliceLeaky(struct { next: u64 }, tmp, page, .{ .ignore_unknown_fields = true });
    try std.testing.expectEqual(901, next.next);

    const first_token = try first.claimWork(0);
    const source = Driver.workerSource(&first, first_token, context);
    const HandoffBeforeSubmit = struct {
        inner: @TypeOf(source),
        original: *Catalog,
        successor: *Catalog,
        previous_generation: u64,
        token: ?@TypeOf(first_token) = null,

        pub fn systemCatalog(self: *@This(), scratch: std.mem.Allocator, request: antfly.public_api.operation.RequestContext, input: Driver.catalogCall) ![]u8 {
            if (input == .scope_retirement_submit) {
                // Keep the original request, manifest and nonce alive through
                // both handoffs. Neither stale submission may install a lease.
                const moved = try self.successor.claimWork(self.previous_generation);
                try std.testing.expectError(error.NotLeader, self.inner.systemCatalog(scratch, request, input));
                try std.testing.expectEqual(moved.generation, (try self.successor.readCut()).index);
                self.token = try self.original.claimWork(moved.generation);
            }
            return self.inner.systemCatalog(scratch, request, input);
        }
    };
    var paused: HandoffBeforeSubmit = .{ .inner = source, .original = &first, .successor = &second, .previous_generation = first_token.generation };
    var old_cursor: u64 = 0;
    try std.testing.expectError(error.NotLeader, Driver.abandonedNamespaceStep(tmp, &paused, group, &old_cursor, context));
    const returned = paused.token orelse return error.MissingCatalogOwner;
    try std.testing.expectEqual(first_token.node, returned.node);
    try std.testing.expectEqual(returned.generation, (try first.readCut()).index);
    {
        var txn = try first_store.store.beginReadTxn();
        defer txn.abort();
        try std.testing.expect(try Driver.scopeRetirement.member(&txn, group, .namespace, 901) == null);
    }
    const successor = try second.claimWork(returned.generation);
    const before = try second.readCut();
    try std.testing.expectEqual(successor.generation, before.index);

    var sql: Driver.SqlState = .{};
    try adapter.maintenanceHost(&second, null).execute(.abandoned_namespace, &sql, successor);
    try std.testing.expectEqual(901, sql.temporary_after);
    const reserved = try second.readCut();
    try std.testing.expectEqual(before.index + 1, reserved.index);
    try std.testing.expectEqual(reserved.index, try first.readBarrier());
    for ([_]*MetadataStore{ &first_store, &second_store }) |store| {
        var txn = try store.store.beginReadTxn();
        defer txn.abort();
        const member = (try Driver.scopeRetirement.member(&txn, group, .namespace, 901)) orelse return error.MissingRetirementReservation;
        const head = (try Driver.scopeRetirement.head(&txn, member.lookup)) orelse return error.MissingRetirementReservation;
        try std.testing.expect(head.temporary_abandonment != null);
        try std.testing.expect(head.temporary_owner.?.eql(Driver.temporaryNamespace.owner));
        try std.testing.expectEqual(null, try Driver.scopeRetirement.member(&txn, group, .namespace, 902));
    }
    sql.temporary_after = 0;
    try adapter.maintenanceHost(&second, null).execute(.abandoned_namespace, &sql, successor);
    try std.testing.expectEqualDeep(reserved, try second.readCut());
}

test "QuePaxa HTTP metadata recovers the table and range lifecycle on a surviving quorum" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const group = 41;
    const incarnation: antfly.metadata.MetadataClusterIncarnation = "11111111111111111111111111111111".*;
    const table: antfly.metadata.TableRecord = .{ .table_id = 7, .name = "docs", .min_ranges = 1, .requires_statement_timeline = true };
    const range_id = 301;
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, incarnation);
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const source_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/catalog-source", .{cluster.dir.sub_path});
    const path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/catalog", .{cluster.dir.sub_path});

    const create: antfly.metadata.TransitionCommand = .{ .apply_table_topology = .{ .create = .{
        .expected_transition_generation = 0,
        .table = table,
        .ranges = &.{.{ .group_id = range_id, .range_id = range_id, .table_id = table.table_id, .start_key = "" }},
    } } };
    // A valid object CREATE exercises proposals without a cut. Document
    // creation also requires enrollment of the current decoder cohort.
    const object_create: antfly.metadata.TransitionCommand = .{ .apply_table_topology = .{ .create = .{
        .expected_transition_generation = 0,
        .table = .{ .table_id = 8, .name = "lake", .storage = .{ .engine = .object }, .min_ranges = 0, .desired_replica_count = 0 },
        .ranges = &.{},
    } } };
    const created_at = blk: {
        var store = try MetadataStore.init(a, .{ .root_dir = source_path });
        defer store.deinit();
        const proposer = &cluster.peers[0];
        try std.testing.expectError(error.MissingMetadataCheckpoint, Catalog.open(proposer, &store, .recover));
        var mounted = try Catalog.open(proposer, &store, .enroll);
        try std.testing.expectError(error.CatalogGenerationChanged, mounted.propose(1, object_create));
        try mounted.activate();
        try mounted.activate();
        try std.testing.expectError(error.ReservedCatalogActivation, mounted.propose(0, object_create));
        try std.testing.expectError(error.ApplicationDecoderUnavailable, mounted.propose(1, create));
        advertiseStatementDecoder(&cluster);
        const before = try mounted.readCut();
        try std.testing.expectError(error.PrefixChanged, mounted.proposeAfter(before, 1, create));
        const cut = try mounted.readCut();
        try std.testing.expectEqual(before.index + 1, cut.index);
        const receipt = try mounted.proposeAfter(cut, 1, create);
        try std.testing.expectEqual(3, receipt.index);
        try std.testing.expectEqual(null, try store.getTable(tmp, group, table.table_id));
        break :blk .{ .cut = cut, .receipt = receipt };
    };
    cluster.stop(0);

    const peer = &cluster.peers[1];
    try std.testing.expect(peer.log.committed < created_at.receipt.index);
    var drop: antfly.metadata.TransitionCommand = undefined;
    const drop_receipt = blk: {
        var store = try MetadataStore.init(a, .{ .root_dir = path });
        defer store.deinit();
        var mounted = try Catalog.open(peer, &store, .enroll);
        try std.testing.expectEqual(created_at.receipt.index, (try mounted.waitForApplied(created_at.receipt)).applied_index);
        const cut = try mounted.readCut();
        try std.testing.expectEqual(created_at.receipt.index, cut.index);
        try std.testing.expectEqualDeep(incarnation, (try store.getMetadataIncarnation(group)).?);
        const created = (try store.getTable(tmp, group, table.table_id)) orelse return error.MissingTable;
        try std.testing.expectEqualStrings(table.name, created.name);
        try std.testing.expect(created.awaitingStatementTimeline());

        // The surviving quorum serves lake ownership and cleanup reads. A
        // denied or stale write must leave the cut usable for the DROP below.
        const source = antfly.metadata.quepaxa_catalog_http.adminSource(&mounted);
        const compact = source.vtable.compact_snapshot orelse return error.MissingCompactSnapshot;
        var peers = try compact(source.ptr, .{}, .peers);
        defer source.freeAdminSnapshot(&peers);
        try std.testing.expect(peers.peer_view and !peers.planning_view);
        try std.testing.expectEqualDeep(incarnation, peers.status.metadata_incarnation.?);
        try std.testing.expectEqual(cut.index, peers.status.metadata_epoch);
        try std.testing.expect(!std.mem.allEqual(u8, &peers.peer_view_revision, 0));
        try std.testing.expect(peers.tables.len == 0 and peers.ranges.len == 0);
        var plan = try compact(source.ptr, .{}, .planning);
        defer source.freeAdminSnapshot(&plan);
        try std.testing.expect(!plan.peer_view and plan.planning_view);
        try std.testing.expectEqual(cut.index, plan.status.metadata_epoch);
        try std.testing.expect(plan.stores.len == 0 and plan.placement_intents.len == 0);
        try std.testing.expectEqual(1, plan.tables.len);
        try std.testing.expectEqualStrings(table.name, plan.tables[0].name);
        try std.testing.expectEqualStrings("", plan.tables[0].schema_json);
        try std.testing.expectEqual(1, plan.ranges.len);
        try std.testing.expectEqual(range_id, plan.ranges[0].range_id);

        // Definition admission needs the physical table and owner records,
        // never the range list or the derived administrative projections.
        const driver = antfly.metadata.quepaxa_catalog_http.TestDriver;
        var definition_cut: catalog.ReadCut = undefined;
        var definition = try driver.definitionAt(&mounted, table.name, &definition_cut);
        defer source.freeAdminSnapshot(&definition);
        try std.testing.expectEqualDeep(cut, definition_cut);
        try std.testing.expectEqualDeep(incarnation, definition.status.metadata_incarnation.?);
        try std.testing.expectEqual(1, definition.tables.len);
        try std.testing.expectEqualDeep(created, definition.tables[0]);
        try std.testing.expectEqual(0, definition.ranges.len);
        try std.testing.expectError(error.TableNotFound, driver.definitionAt(&mounted, "absent", &definition_cut));

        var watch: antfly.metadata.CatalogRoutingWatch = undefined;
        try watch.attach(group, &store);
        mounted.routing_watch = &watch;
        defer {
            mounted.routing_watch = null;
            watch.detach(&store);
        }
        const observed = try source.vtable.linearizable_routing_token.?(source.ptr, .{});
        var retirement: antfly.metadata.api.CatalogGroupRetirementContract = .{
            .metadata_group_id = group,
            .metadata_incarnation = incarnation,
            .table_name = table.name,
            .group_ids = &.{range_id},
        };
        const live = try source.validateGroupRetirement(retirement);
        try std.testing.expect(!live.group_ids_unowned and !live.table_name_absent);
        const call = source.vtable.system_catalog.?;
        try std.testing.expectEqualStrings(try store.getLakeSourceOwner(tmp, group, table.table_id), try call(source.ptr, tmp, .{}, .{ .lake_source_owner_read = table.table_id }));
        try std.testing.expectEqualStrings(try store.getLakeIndexLifecycle(tmp, group, table.table_id), try call(source.ptr, tmp, .{}, .{ .lake_index_lifecycle_read = table.table_id }));
        try std.testing.expectEqualStrings(try store.lakeIndexLifecycleWork(tmp, group, null), try call(source.ptr, tmp, .{}, .{ .lake_index_lifecycle_work = null }));
        const CatalogCall = @typeInfo(@TypeOf(antfly.metadata.http_client.MetadataHttpClient.readSystemCatalog)).@"fn".param_types[2].?;
        const stale: CatalogCall = .{ .lake_index_lifecycle_mutate = .{
            .table_id = table.table_id,
            .expected_revision = std.math.maxInt(u64),
            .mutation = .{ .release = @splat(9) },
        } };
        try std.testing.expectError(error.Forbidden, call(source.ptr, tmp, .{}, stale));
        try std.testing.expectError(error.CatalogGenerationChanged, call(source.ptr, tmp, .{ .setting_admin = true }, stale));

        const range = (try store.getRange(tmp, group, range_id)) orelse return error.MissingRange;
        try std.testing.expectEqual(table.table_id, range.table_id);
        const fence = try store.getTableTransitionFence(group, table.table_id);
        drop = .{ .apply_table_topology = .{ .drop = .{
            .table_id = table.table_id,
            .expected_name = table.name,
            .expected_transition_generation = fence.generation,
            .range_contract = .{ .membership = fence.membership(table.table_id) },
        } } };
        try std.testing.expectError(error.PrefixChanged, mounted.proposeAfter(created_at.cut, 2, drop));
        var crossed_cut = cut;
        crossed_cut.prefix[0] ^= 1;
        try std.testing.expectError(error.WrongCatalogCut, mounted.proposeAfter(crossed_cut, 2, drop));
        const receipt = try mounted.proposeAfter(cut, 2, drop);
        try std.testing.expectEqual(4, (try mounted.waitForApplied(receipt)).applied_index);
        const change = try source.waitForRoutingChange(observed, antfly.platform_time.monotonicNs() + std.time.ns_per_s, false);
        try std.testing.expectEqual(.advanced, change.disposition.?);
        try std.testing.expect(change.changed and change.token.revision > observed.revision);
        const retired = try source.validateGroupRetirement(retirement);
        try std.testing.expect(retired.group_ids_unowned and retired.table_name_absent);
        retirement.metadata_incarnation = @splat('2');
        const crossed = try source.validateGroupRetirement(retirement);
        try std.testing.expect(!crossed.group_ids_unowned and !crossed.table_name_absent);
        break :blk receipt;
    };
    cluster.stop(1);
    try cluster.recover(1);
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var mounted = try Catalog.open(peer, &store, .recover);
    try std.testing.expectEqualDeep(drop_receipt, try mounted.propose(2, drop));
    try std.testing.expectEqual(drop_receipt.index, (try mounted.waitForApplied(drop_receipt)).applied_index);
    try std.testing.expectError(error.RequestConflict, mounted.propose(2, object_create));
    var crossed = drop_receipt;
    crossed.prefix[0] ^= 1;
    try std.testing.expectError(error.WrongCatalogReceipt, mounted.waitForApplied(crossed));
    crossed = drop_receipt;
    crossed.incarnation[0] = '2';
    try std.testing.expectError(error.WrongCatalogReceipt, mounted.waitForApplied(crossed));
    try std.testing.expectEqual(drop_receipt.index, (try store.latestCheckpoint(group)).?.commit_index);
    try std.testing.expectEqual(null, try store.getTable(tmp, group, table.table_id));
    try std.testing.expectEqual(null, try store.getRange(tmp, group, range_id));
}

fn waitForReaders(io: std.Io, registered: *const std.atomic.Value(u64), target: u64) !void {
    const start = std.Io.Clock.now(.awake, io);
    while (registered.load(.seq_cst) < target) {
        if (start.durationTo(std.Io.Clock.now(.awake, io)).toMilliseconds() > 5000) return error.ReadNotQueued;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
}

const CatalogProbe = struct {
    const fixture = @import("http_cluster.zig");
    const Http = antfly.raft.transport.http_common;

    inner: Http.RequestExecutor,
    key: [32]u8,
    refuse: bool = false,
    only: ?u64 = null,

    fn exchange(ptr: *anyopaque, alloc: std.mem.Allocator, req: Http.HttpRequest) !Http.HttpResponse {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const frame = try fixture.Log.PeerProtocol.decode(&self.key, 1 << 20, req.body);
        if (frame.message == .decoder_probe and (self.only == null or self.only.? == frame.to)) {
            if (self.refuse) return error.ConnectionRefused;
            return .{ .status = 503 };
        }
        return self.inner.execute(alloc, req);
    }

    fn decoder(voter: anytype, value: u16) void {
        voter.mutex.lockUncancelable(voter.io);
        defer voter.mutex.unlock(voter.io);
        voter.config.decoder_version = value;
    }
};

test "QuePaxa HTTP timeline enrollment needs every voter and a retry needs a live decoder quorum" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const version = antfly.metadata.topology_protocol.statement_version;
    const group = 41;
    const incarnation: antfly.metadata.MetadataClusterIncarnation = @splat('a');
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, incarnation);
    defer cluster.deinit();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/catalog", .{cluster.dir.sub_path});
    defer a.free(path);
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    const peer = &cluster.peers[0];
    var mounted = try catalog.Group(fixture.Group).open(peer, &store, .enroll);
    try mounted.activate();
    for (&cluster.peers) |*voter| CatalogProbe.decoder(voter, version);
    const create: antfly.metadata.TransitionCommand = .{ .apply_table_topology = .{ .create = .{
        .expected_transition_generation = 0,
        .table = .{ .table_id = 7, .name = "events", .min_ranges = 1, .requires_statement_timeline = true },
        .ranges = &.{.{ .table_id = 7, .range_id = 301, .group_id = 301, .start_key = "" }},
    } } };
    const before = try mounted.readCut();
    var submitted = false;
    CatalogProbe.decoder(&cluster.peers[2], version - 1);
    try std.testing.expectError(error.ApplicationDecoderUnavailable, mounted.proposeJournaledAfterObserved(before, create, &submitted));
    CatalogProbe.decoder(&cluster.peers[2], version);
    var fault: CatalogProbe = .{ .inner = peer.transport, .key = peer.log.config.peerKey(peer.config.key), .only = fixture.members[2] };
    const broken: @TypeOf(peer.transport) = .{ .ptr = &fault, .vtable = &.{ .execute = CatalogProbe.exchange } };
    defer peer.transport = fault.inner;
    peer.transport = broken;
    for ([_]bool{ false, true }) |refuse| {
        fault.refuse = refuse;
        try std.testing.expectError(error.MetadataMutationNotApplied, mounted.proposeJournaledAfterObserved(before, create, &submitted));
        try std.testing.expect(!submitted);
    }
    peer.transport = fault.inner;
    try std.testing.expectEqualDeep(before, try mounted.readCut());
    try std.testing.expectError(error.PrefixChanged, mounted.proposeJournaledAfterObserved(before, create, &submitted));
    try std.testing.expect(!submitted);
    const enrolled = try mounted.readCut();
    try std.testing.expectEqual(before.index + 1, enrolled.index);

    // Missing replies cannot count toward a quorum. A confirmed majority
    // can proceed after enrollment even with the third voter unreachable.
    fault.only = null;
    peer.transport = broken;
    try std.testing.expectError(error.MetadataMutationNotApplied, mounted.proposeJournaledAfterObserved(enrolled, create, &submitted));
    try std.testing.expect(!submitted);
    try std.testing.expectEqualDeep(enrolled, try mounted.readCut());
    fault.only = fixture.members[2];
    const receipt = try mounted.proposeJournaledAfterObserved(enrolled, create, &submitted);
    try std.testing.expect(submitted);
    _ = try mounted.waitForApplied(receipt);
    try std.testing.expectEqual(enrolled.index + 1, receipt.index);
    var after: u64 = 0;
    try std.testing.expectEqual(@as(?u64, 7), try store.nextFreshStatement(group, &after, .{}));
    try std.testing.expect(try store.nextFreshStatement(group, &after, .{}) == null);
}

test "QuePaxa HTTP root enrollment distinguishes missing probes from an older voter before submission" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const adapter = antfly.metadata.quepaxa_catalog_http;
    const proofs = antfly.metadata.consensus_proof_fixture;
    const version = antfly.metadata.topology_protocol.sql_binding_pq_version;
    const group = 41;
    const incarnation: antfly.metadata.MetadataClusterIncarnation = @splat('4');
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, incarnation);
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/catalog", .{cluster.dir.sub_path});
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    const peer = &cluster.peers[0];
    var mounted = try catalog.Group(fixture.Group).open(peer, &store, .enroll);
    try mounted.activate();

    const Probe = CatalogProbe;
    for (&cluster.peers) |*voter| Probe.decoder(voter, version);
    Probe.decoder(&cluster.peers[2], version - 1);
    const seed: [32]u8 = @splat(42);
    const key = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
    const proof = try proofs.enrollment(tmp, incarnation, 4, 4, .{ .seed = seed, .root_incarnation = 1, .public_key = key.public_key.toBytes() }, true);
    const Call = adapter.TestDriver.catalogCall;
    const enroll: Call = .{ .store_root_enroll = try std.json.parseFromSliceLeaky(@FieldType(Call, "store_root_enroll"), tmp, proof, .{}) };
    const source = adapter.adminSource(&mounted);
    const call = source.vtable.system_catalog.?;
    var submitted = false;
    const admin: antfly.public_api.operation.RequestContext = .{ .setting_admin = true, .sql_completion_submission = &submitted };
    const before = try mounted.readCut();
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, call(source.ptr, tmp, admin, enroll));
    try std.testing.expect(!submitted);
    Probe.decoder(&cluster.peers[2], version);

    // Keep normal reads healthy. Lose only fresh decoder probes, through
    // every bounded admission attempt, then let all voters answer again.
    {
        var fault: Probe = .{ .inner = peer.transport, .key = peer.log.config.peerKey(peer.config.key) };
        peer.transport = .{ .ptr = &fault, .vtable = &.{ .execute = Probe.exchange } };
        defer peer.transport = fault.inner;
        for ([_]bool{ false, true }) |refuse| {
            fault.refuse = refuse;
            try std.testing.expectError(error.ApplicationDecoderUnavailable, peer.requireDecoderVersion(version));
            try std.testing.expectError(error.MetadataMutationNotApplied, call(source.ptr, tmp, admin, enroll));
            try std.testing.expect(!submitted);
        }
    }
    try std.testing.expectEqualDeep(before, try mounted.readCut());
    try std.testing.expectEqual(null, try store.topologyActivation(group));
    const activation = mounted.topologyActivation(version);
    const bytes = try std.json.Stringify.valueAlloc(tmp, activation, .{});
    _ = try mounted.waitForApplied(try mounted.proposeAfter(before, 1, .{ .activate_topology_protocol = bytes }));
    try std.testing.expectEqualDeep(activation, (try store.topologyActivation(group)).?);
}

test "QuePaxa HTTP restore audience activation requires every catalog voter" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const topology = antfly.metadata.topology_protocol;
    const group = 41;
    const incarnation: antfly.metadata.MetadataClusterIncarnation = @splat('1');
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, incarnation);
    defer cluster.deinit();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/catalog", .{cluster.dir.sub_path});
    defer a.free(path);
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();

    const setVersion = struct {
        fn run(peer: *fixture.Group, version: u16) void {
            peer.mutex.lockUncancelable(peer.io);
            defer peer.mutex.unlock(peer.io);
            peer.config.decoder_version = version;
        }
    }.run;
    for (cluster.peers[0..2]) |*peer| setVersion(peer, topology.restore_single_audience_binding_version);
    setVersion(&cluster.peers[2], 281);

    var mounted = try catalog.Group(fixture.Group).open(&cluster.peers[0], &store, .enroll);
    try mounted.activate();
    try antfly.metadata.quepaxa_catalog_http.ensureRestoreAdmissionReady(&mounted);
    const baseline = mounted.topologyActivation(catalog.restore_topology_version);
    try std.testing.expectEqualDeep(baseline, (try store.topologyActivation(group)).?);

    const audience = mounted.topologyActivation(topology.restore_audience_bindings_version);
    const activation = try std.json.Stringify.valueAlloc(a, audience, .{});
    defer a.free(activation);
    const command: antfly.metadata.TransitionCommand = .{ .activate_topology_protocol = activation };
    try std.testing.expectError(error.ApplicationDecoderUnavailable, mounted.proposeAfter(try mounted.readCut(), 1, command));
    try std.testing.expectEqualDeep(baseline, (try store.topologyActivation(group)).?);

    setVersion(&cluster.peers[2], topology.restore_single_audience_binding_version);
    _ = try mounted.waitForApplied(try mounted.proposeAfter(try mounted.readCut(), 1, command));
    try std.testing.expectEqualDeep(audience, (try store.topologyActivation(group)).?);
    try antfly.metadata.quepaxa_catalog_http.ensureRestoreAdmissionReady(&mounted);
}

test "QuePaxa HTTP native restore admission fences the worker and pins signed manifest policy across retries" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const topology = antfly.metadata.topology_protocol;
    const group = 41;
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, @splat('4'));
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/native-restore-jobs", .{cluster.dir.sub_path});
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var mounted = try catalog.Group(fixture.Group).open(&cluster.peers[0], &store, .enroll);
    try mounted.activate();
    const owner = try mounted.claimWork(0);
    const jobs = antfly.metadata.quepaxa_restore_jobs.Store(@TypeOf(mounted)).persistence(&mounted);
    const encode = struct {
        fn job(alloc: std.mem.Allocator, id: u64, generation: u64) ![]u8 {
            const restore = antfly.public_api.restore_jobs;
            const binding = restore.NativeBackupBinding{
                .source = .{ .table_id = 12, .manifest_sha256 = @splat(2) },
                .destination_policy_id = @splat(3),
                .manifest_policy = .{
                    .repository_id = @splat(4),
                    .generation = generation,
                    .mldsa_key_sha256 = @splat(5),
                    .slhdsa_key_sha256 = @splat(6),
                },
            };
            return std.json.Stringify.valueAlloc(alloc, .{
                .format_version = restore.native_backup_restore_job_format_version,
                .job_id = id,
                .scope = "table",
                .table_name = "target",
                .source_kind = "native_encrypted_table",
                .phase = "queued",
                .native_backup = binding,
            }, .{});
        }
    }.job;
    const key = "\x00\x00__api_restore_jobs__:0000000000000001";
    const next = "\x00\x00__api_restore_jobs__:0000000000000002";
    const fresh = "\x00\x00__api_restore_jobs__:0000000000000003";
    const first_job = try encode(tmp, 1, 1);
    const signed_job = try encode(tmp, 2, 2);
    try std.testing.expectError(error.NotLeader, mounted.proposeAfter(try mounted.readCut(), 19, .{ .create_restore_job = .{ .key = key, .value = first_job } }));
    try std.testing.expectError(error.NotLeader, jobs.create(tmp, key, first_job, owner.generation + 1));
    for (&cluster.peers, 0..) |*peer, i| {
        peer.mutex.lockUncancelable(peer.io);
        defer peer.mutex.unlock(peer.io);
        peer.config.decoder_version = if (i == 2) topology.signed_native_backup_restore_version else topology.current_version;
    }
    // The first job already needs the manifest floor on every voter.
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, jobs.create(tmp, key, first_job, owner.generation));
    try std.testing.expectEqual(null, try jobs.get(tmp, key));
    try std.testing.expect(!try store.nativeRestoreManifestRequired(group));
    {
        const last = &cluster.peers[2];
        last.mutex.lockUncancelable(last.io);
        defer last.mutex.unlock(last.io);
        last.config.decoder_version = topology.current_version;
    }
    const invalid = try encode(tmp, 3, 0);
    try std.testing.expectError(error.RestoreJobCommitNotApplied, jobs.create(tmp, fresh, invalid, owner.generation));
    try std.testing.expectEqual(null, try jobs.get(tmp, fresh));
    try std.testing.expect(!try store.nativeRestoreManifestRequired(group));
    try std.testing.expectEqualStrings(first_job, try jobs.create(tmp, key, first_job, owner.generation));
    try std.testing.expect(try store.nativeRestoreManifestRequired(group));
    try std.testing.expectEqualStrings(signed_job, try jobs.create(tmp, next, signed_job, owner.generation));
    // A replay of an old key cannot replace its original policy pin.
    try std.testing.expectEqualStrings(first_job, try jobs.create(tmp, key, try encode(tmp, 1, 2), owner.generation));
    try std.testing.expectError(error.RestoreJobCommitNotApplied, jobs.create(tmp, fresh, invalid, owner.generation));
    try std.testing.expectEqual(null, try jobs.get(tmp, fresh));
}

test "QuePaxa HTTP catalog retries only fresh observations and preserves capability requirements" {
    const read = antfly.metadata.quepaxa_catalog_http.TestDriver.readQuorum;
    const Group = struct {
        peer: struct { io: std.Io = std.testing.io } = .{},
        reads: usize = 0,
        failures: []const anyerror,

        pub fn readBarrierWithCapabilities(self: *@This(), required: u64) !u64 {
            try std.testing.expectEqual(@as(u64, 91), required);
            defer self.reads += 1;
            if (self.reads < self.failures.len) return self.failures[self.reads];
            return 71;
        }
    };
    var group: Group = .{ .failures = &.{ error.ReadSlotUnavailable, error.PayloadUnavailable } };
    try std.testing.expectError(error.DeadlineExceeded, read(&group, .{ .deadline_ns = 0 }, 91));
    try std.testing.expectEqual(@as(usize, 0), group.reads);
    try std.testing.expectEqual(@as(u64, 71), try read(&group, .{}, 91));
    try std.testing.expectEqual(@as(usize, 3), group.reads);

    group = .{ .failures = &.{ error.QuorumUnavailable, error.QuorumUnavailable, error.QuorumUnavailable } };
    try std.testing.expectError(error.MetadataSnapshotUnavailable, read(&group, .{}, 91));
    try std.testing.expectEqual(@as(usize, 3), group.reads);
    for ([_]anyerror{ error.NoSpaceLeft, error.DiskQuota, error.ConfigurationSealed, error.RecoveryRequired, error.CatalogGenerationChanged }) |failure| {
        group = .{ .failures = &.{failure} };
        try std.testing.expectError(error.MetadataSnapshotUnavailable, read(&group, .{}, 91));
        try std.testing.expectEqual(@as(usize, 1), group.reads);
    }
    group = .{ .failures = &.{error.ReadCapabilityUnavailable} };
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, read(&group, .{}, 91));
    try std.testing.expectEqual(@as(usize, 1), group.reads);
    for ([_]anyerror{ error.Canceled, error.NotLeader, error.DeadlineExceeded, error.MetadataMutationOutcomeUnknown }) |failure| {
        group = .{ .failures = &.{failure} };
        try std.testing.expectError(failure, read(&group, .{}, 91));
        try std.testing.expectEqual(@as(usize, 1), group.reads);
    }
}

test "QuePaxa HTTP catalog snapshot reads require fresh capability evidence from every voter" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    var cluster: Cluster = undefined;
    try cluster.initScoped(49, catalog.application_id, true, fixture.members, null, null, @splat('5'));
    defer cluster.deinit();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/catalog", .{cluster.dir.sub_path});
    defer a.free(path);
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var mounted = try Catalog.open(&cluster.peers[0], &store, .enroll);
    try mounted.activate();
    const Set = struct {
        fn capability(peer: *fixture.Group, features: u64) void {
            peer.mutex.lockUncancelable(peer.io);
            defer peer.mutex.unlock(peer.io);
            peer.config.read_capabilities = features;
        }
    };
    const required = catalog.sql_cast_and_routine_reads;
    for (&cluster.peers) |*peer| Set.capability(peer, required);
    const reader = &cluster.peers[0];
    reader.config.batch_read_probes = true;
    const cut = try mounted.readBarrierWithCapabilities(required);
    const io = reader.io;
    const batch = &reader.capability_probes;
    // Queue both callers before the nonce is issued, independent of the
    // order in which the mutex wakes them.
    const unsupported = required << 1;
    Set.capability(reader, required | unsupported);
    for ([_][2]u64{ .{ required, required }, .{ required, unsupported }, .{ unsupported, unsupported } }) |masks| {
        const target = batch.registered.load(.seq_cst) + 2;
        const before = batch.rounds;
        batch.mutex.lockUncancelable(io);
        var locked = true;
        defer if (locked) batch.mutex.unlock(io);
        var first = try io.concurrent(Catalog.readBarrierWithCapabilities, .{ &mounted, masks[0] });
        defer _ = first.cancel(io) catch {};
        var second = try io.concurrent(Catalog.readBarrierWithCapabilities, .{ &mounted, masks[1] });
        defer _ = second.cancel(io) catch {};
        try waitForReaders(io, &batch.registered, target);
        batch.mutex.unlock(io);
        locked = false;
        for (masks, [_]@TypeOf(&first){ &first, &second }) |mask, future| {
            if (mask == required) {
                try std.testing.expectEqual(cut, try future.await(io));
            } else {
                try std.testing.expectError(error.ReadCapabilityUnavailable, future.await(io));
            }
        }
        try std.testing.expectEqual(before + 1 + @as(u64, @intFromBool(masks[0] != masks[1])), batch.rounds);
    }
    Set.capability(reader, required);
    for (&cluster.peers) |*peer| {
        Set.capability(peer, required << 1);
        try std.testing.expectError(error.ReadCapabilityUnavailable, mounted.readBarrierWithCapabilities(required));
        try std.testing.expectEqual(cut, try mounted.readBarrier());
        Set.capability(peer, required);
        try std.testing.expectEqual(cut, try mounted.readBarrierWithCapabilities(required));
    }
    cluster.stop(2);
    try std.testing.expectError(error.ReadCapabilityUnavailable, mounted.readBarrierWithCapabilities(required));
    try std.testing.expectEqual(cut, try mounted.readBarrier());
}

test "QuePaxa HTTP ranked SQL activation binds the generation, guards the key and survives one loss" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    var cluster: Cluster = undefined;
    try cluster.initScoped(50, catalog.application_id, true, fixture.members, null, null, @splat('6'));
    defer cluster.deinit();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/catalog", .{cluster.dir.sub_path});
    defer a.free(path);
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var mounted = try Catalog.open(&cluster.peers[0], &store, .enroll);
    try mounted.activate();
    const gate = try a.create(catalog.RankedGate);
    defer a.destroy(gate);
    gate.* = .{};
    mounted.enableRankedProtocol(gate);
    try std.testing.expectError(error.ReservedCatalogOwner, mounted.propose(1, .{ .compare_and_set_job_state = .{
        .key = "quepaxa/catalog-ranked-sql-v1",
        .expected_hash = "",
        .value = "fake",
    } }));
    const Set = struct {
        fn capability(peer: *fixture.Group, features: u64) void {
            peer.mutex.lockUncancelable(peer.io);
            defer peer.mutex.unlock(peer.io);
            peer.config.read_capabilities = features;
        }
    };
    const mask = cluster.peers[0].config.read_capabilities;
    Set.capability(&cluster.peers[1], mask);
    Set.capability(&cluster.peers[2], catalog.sql_cast_and_routine_reads);
    try std.testing.expectError(error.ReadCapabilityUnavailable, mounted.rankedControl(.activate, 0));
    try std.testing.expectError(error.ReadCapabilityUnavailable, gate.barrier(&mounted));
    Set.capability(&cluster.peers[2], mask);
    const activation = try mounted.rankedControl(.activate, 0);
    try std.testing.expect(activation.active and activation.epoch == 1);
    const index = try gate.barrier(&mounted);
    try std.testing.expectEqual(index, try gate.barrier(&mounted));
    const source = antfly.metadata.quepaxa_catalog_http.adminSource(&mounted);
    const read = source.vtable.system_catalog.?;
    const Call = @typeInfo(@TypeOf(antfly.metadata.http_client.MetadataHttpClient.readSystemCatalog)).@"fn".param_types[2].?;
    const request: Call = .{ .sql_cast_snapshot = .{
        .database = "default",
        .pair = .{ .source = .{ .scalar = .text }, .target = .{ .scalar = .jsonb } },
    } };
    const first = try read(source.ptr, a, .{ .setting_admin = true }, request);
    defer a.free(first);
    var retained: usize = 0;
    for (&gate.slots) |*slot| {
        if (slot.index == index) retained += 1;
    }
    try std.testing.expectEqual(1, retained);
    const second = try read(source.ptr, a, .{ .setting_admin = true }, request);
    defer a.free(second);
    try std.testing.expectEqualSlices(u8, first, second);
    try std.testing.expectError(error.Forbidden, read(source.ptr, a, .{}, request));
    var stale = request;
    stale.sql_cast_snapshot.expected_revision = std.math.maxInt(u64);
    try std.testing.expectError(error.CatalogGenerationChanged, read(source.ptr, a, .{ .setting_admin = true }, stale));
    // A prior generation cannot donate authority with an imported checkpoint.
    gate.* = .{ .generation = @splat('a') };
    try std.testing.expect(!(try mounted.rankedControl(.status, null)).active);
    try std.testing.expectError(error.ReadCapabilityUnavailable, gate.barrier(&mounted));
    try std.testing.expect((try mounted.rankedControl(.activate, 1)).active);
    cluster.stop(2);
    _ = try gate.barrier(&mounted);
    // A live predecessor cannot stand in for a compatible majority.
    Set.capability(&cluster.peers[1], catalog.sql_cast_and_routine_reads);
    try std.testing.expectError(error.ReadCapabilityUnavailable, gate.barrier(&mounted));
    Set.capability(&cluster.peers[1], mask);
    const off = try mounted.rankedControl(.deactivate, 2);
    try std.testing.expect(!off.active and off.epoch == 3);
    try std.testing.expectError(error.PrefixChanged, mounted.rankedControl(.drain, 2));
    try std.testing.expect(!(try mounted.rankedControl(.drain, 3)).active);
    try std.testing.expectError(error.ReadCapabilityUnavailable, gate.barrier(&mounted));
}

test "QuePaxa HTTP ranked barriers do not admit late arrivals or cache failed rounds" {
    const Gate = antfly.metadata.quepaxa_catalog.RankedGate;
    const Fixture = struct {
        peer: struct { io: std.Io } = .{ .io = std.testing.io },
        calls: u64 = 0,
        fail: bool = false,
        pub fn activatedRankedBarrier(self: *@This(), _: u64) !u64 {
            self.calls += 1;
            if (self.fail) return error.ReadCapabilityUnavailable;
            return self.calls;
        }
        fn read(g: *Gate, f: *@This()) anyerror!u64 {
            return g.barrier(f);
        }
    };
    var fixture: Fixture = .{};
    const gate = try a.create(Gate);
    defer a.destroy(gate);
    gate.* = .{};
    const io = std.testing.io;
    {
        try gate.batch.lock(io);
        var locked = true;
        defer if (locked) gate.batch.unlock(io);
        var one = try io.concurrent(Fixture.read, .{ gate, &fixture });
        defer _ = one.cancel(io) catch {};
        var two = try io.concurrent(Fixture.read, .{ gate, &fixture });
        defer _ = two.cancel(io) catch {};
        try waitForReaders(io, &gate.tickets, 2);
        gate.batch.unlock(io);
        locked = false;
        try std.testing.expectEqual(1, try one.await(io));
        try std.testing.expectEqual(1, try two.await(io));
    }
    fixture.fail = true;
    try std.testing.expectError(error.ReadCapabilityUnavailable, gate.barrier(&fixture));
    fixture.fail = false;
    try std.testing.expectEqual(3, try gate.barrier(&fixture));

    gate.tickets.store(std.math.maxInt(u64) - 1, .seq_cst);
    try std.testing.expectEqual(4, try gate.barrier(&fixture));
    fixture.fail = true;
    try std.testing.expectError(error.ReadCapabilityUnavailable, gate.barrier(&fixture));
    fixture.fail = false;
    try std.testing.expectEqual(6, try gate.barrier(&fixture));
}

test "QuePaxa HTTP private placement requires every catalog voter to decode it" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const group = 49;
    const shard = 701;
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, @splat('5'));
    defer cluster.deinit();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/catalog", .{cluster.dir.sub_path});
    defer a.free(path);
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var mounted = try Catalog.open(&cluster.peers[0], &store, .enroll);
    try mounted.activate();
    const assignment = try mounted.claimWork(0);
    const cut = try mounted.readWorkCut(assignment);
    const placements = try a.alloc(antfly.raft.reconciler.PlacementIntent, fixture.members.len);
    defer a.free(placements);
    for (fixture.members, placements, 1..) |node, *item, replica| {
        item.* = .{
            .record = .{ .group_id = shard, .replica_id = @intCast(replica), .local_node_id = node, .bootstrap_mode = .quepaxa_genesis },
            .peer_node_ids = &fixture.members,
            .store_id = node,
        };
    }
    const bytes = try std.json.Stringify.valueAlloc(a, .{
        .table_id = @as(u64, 17),
        .group_id = @as(u64, shard),
        .placements = placements,
        .fk_reservation = .{
            .plan_id = @as([16]u8, @splat(6)),
            .plan_digest = @as([32]u8, @splat(7)),
            .child_table_id = @as(u64, 17),
            .range_id = @as(u64, shard),
        },
    }, .{});
    defer a.free(bytes);
    const command: antfly.metadata.TransitionCommand = .{ .apply_initial_placements = bytes };
    try std.testing.expectError(error.NotLeader, mounted.propose(1, command));
    try std.testing.expectError(error.NotLeader, mounted.proposeAfter(cut, 1, command));
    var submitted = false;
    try std.testing.expectError(error.NotLeader, mounted.proposeJournaledAfterObserved(cut, command, &submitted));
    try std.testing.expectError(error.NotLeader, mounted.proposeJournaledAfterObserved(cut, .{ .apply_relation_reconciliation = "" }, &submitted));
    try std.testing.expect(!submitted);
    try std.testing.expectEqualDeep(cut, try mounted.readCut());
    const Set = struct {
        fn decoder(peer: *fixture.Group, version: u16) void {
            peer.mutex.lockUncancelable(peer.io);
            defer peer.mutex.unlock(peer.io);
            peer.config.decoder_version = version;
        }
    };
    for (cluster.peers[0..2]) |*peer| Set.decoder(peer, catalog.hidden_placement_decoder_version);
    try std.testing.expectError(error.ApplicationDecoderUnavailable, mounted.publishWorkAfter(assignment, cut, 1, command));
    try std.testing.expectEqualDeep(cut, try mounted.readCut());

    Set.decoder(&cluster.peers[2], catalog.hidden_placement_decoder_version);
    const receipt = try mounted.publishWorkAfter(assignment, cut, 1, command);
    _ = try mounted.waitForApplied(receipt);
    // A decoder quorum grants no placement authority by itself.
    try std.testing.expect((try store.quepaxaPlacementGenesis(a, group, shard)) == null);

    for (placements) |*placement| placement.record.bootstrap_mode = .empty;
    const raft_restore = try std.json.Stringify.valueAlloc(a, .{
        .table_id = @as(u64, 17),
        .group_id = @as(u64, shard),
        .placements = placements,
        .restore_reservation = .{ .plan_id = @as([16]u8, @splat(6)), .plan_digest = @as([32]u8, @splat(7)) },
    }, .{});
    defer a.free(raft_restore);
    const restore_command: antfly.metadata.TransitionCommand = .{ .apply_initial_placements = raft_restore };
    const decoder = antfly.metadata.topology_protocol.quepaxa_raft_restore_placement_version;
    for (cluster.peers[0..2]) |*peer| Set.decoder(peer, decoder);
    const before_enrollment = try mounted.readCut();
    try std.testing.expectError(error.ApplicationDecoderUnavailable, mounted.enrollRaftRestorePlacementAt(before_enrollment));
    try std.testing.expectError(error.ApplicationDecoderUnavailable, mounted.publishWorkAfter(assignment, before_enrollment, 2, restore_command));

    Set.decoder(&cluster.peers[2], decoder);
    try std.testing.expect(try mounted.enrollRaftRestorePlacementAt(before_enrollment));
    cluster.stop(2);
    // A different, unenrolled capability still needs every voter. The
    // disconnected third voter already advertised a compatible decoder.
    mounted.initial_placement_backend = .quepaxa;
    const missing_voter = try mounted.readCut();
    try std.testing.expectError(error.QuorumUnavailable, mounted.ensureHiddenFkPlacementReady());
    try std.testing.expectEqualDeep(missing_voter, try mounted.readCut());
    const applied = try mounted.publishWorkAfter(assignment, try mounted.readCut(), 2, restore_command);
    _ = try mounted.waitForApplied(applied);
    const intents = try store.listShardPlacementIntents(a, group, shard);
    defer store.freePlacementIntents(a, intents);
    try std.testing.expectEqual(@as(usize, 0), intents.len);
}

test "QuePaxa HTTP restore progress shares validation, application and removal with the catalog service" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const adapter = antfly.metadata.quepaxa_catalog_http;
    const group = 67;
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, @splat('4'));
    defer cluster.deinit();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/catalog", .{cluster.dir.sub_path});
    defer a.free(path);
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var mounted = try Catalog.open(&cluster.peers[0], &store, .enroll);
    try mounted.activate();
    const admin = adapter.adminSource(&mounted);
    try std.testing.expect(admin.vtable.restore_table_with_context != null);
    const first: antfly.metadata.RestoreProgressRecord = .{
        .table_id = 7,
        .node_id = 2,
        .group_id = 71,
        .backup_id = "original",
        .artifact_backup_id = "attempt-1",
        .location = "file:///backups",
        .phase = "mounted",
    };
    var second = first;
    second.node_id = 3;
    advertiseStatementDecoder(&cluster);
    const table: antfly.metadata.TableRecord = .{ .table_id = 7, .name = "restoring", .requires_statement_timeline = true };
    var unmarked = table;
    unmarked.requires_statement_timeline = false;
    const rejected = try mounted.proposeAfter(try mounted.readCut(), 39, .{ .upsert_table = unmarked });
    _ = try mounted.waitForApplied(rejected);
    try std.testing.expectEqual(null, try store.getTable(a, group, table.table_id));
    _ = try mounted.waitForApplied(try proposeFirstDocumentUpsert(&mounted, 40, table));
    _ = try mounted.waitForApplied(try mounted.propose(41, .{ .upsert_range = .{
        .table_id = 7,
        .group_id = 71,
        .range_id = 71,
        .start_key = "",
        .restore_backup_id = first.backup_id,
        .restore_location = first.location,
        .restore_artifact_backup_id = first.artifact_backup_id,
    } }));
    const before = try mounted.readCut();
    try std.testing.expectError(error.InvalidRestoreProgressRequest, admin.syncRestoreProgress(a, .{}, .{ .upserts = &.{ first, first } }));
    try std.testing.expectError(error.InvalidRestoreProgressRequest, admin.syncRestoreProgress(a, .{}, .{ .upserts = &.{first}, .removals = &.{first.identity()} }));
    try std.testing.expectError(error.DeadlineExceeded, admin.syncRestoreProgress(a, .{ .deadline_ns = 0 }, .{ .upserts = &.{first} }));
    try std.testing.expectEqualDeep(before, try mounted.readCut());

    try admin.syncRestoreProgress(a, .{}, .{ .upserts = &.{first} });
    try admin.syncRestoreProgress(a, .{}, .{ .upserts = &.{second}, .removals = &.{first.identity()} });
    var stale = second;
    stale.artifact_backup_id = "attempt-0";
    try admin.syncRestoreProgress(a, .{}, .{ .upserts = &.{stale} });
    const rows = try store.listRestoreProgress(a, group);
    defer store.freeRestoreProgress(a, rows);
    // A cleanup without an artifact incarnation must not remove live
    // progress. Nor can a delayed observation replace the new artifact.
    try std.testing.expectEqual(@as(usize, 2), rows.len);
    try std.testing.expectEqualDeep(first, rows[0]);
    try std.testing.expectEqualDeep(second, rows[1]);
    _ = try mounted.waitForApplied(try mounted.propose(42, .{ .upsert_range = .{
        .table_id = 7,
        .group_id = 71,
        .range_id = 71,
        .start_key = "",
    } }));
    try admin.syncRestoreProgress(a, .{}, .{ .removals = &.{first.identity()} });
    try admin.syncRestoreProgress(a, .{}, .{ .removals = &.{second.identity()} });
    const after = try store.listRestoreProgress(a, group);
    defer store.freeRestoreProgress(a, after);
    try std.testing.expectEqual(@as(usize, 0), after.len);

    // Finishing the restore leaves the document table waiting for its first
    // cut. Reject a fresh split both at planning and on replay of a stale plan.
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const split: antfly.metadata.SplitTransitionRecord = .{
        .transition_id = 101,
        .attempt_epoch = 1,
        .source_group_id = first.group_id,
        .destination_group_id = 72,
        .split_key = "doc:m",
        .table_contract = .{
            .table_id = table.table_id,
            .table_name = table.name,
            .schema_json = table.schema_json,
            .indexes_json = table.indexes_json,
            .source_identity = .{ .shard_id = first.group_id, .range_id = first.group_id },
            .target_identity = .{ .shard_id = first.group_id, .range_id = first.group_id },
        },
    };
    try std.testing.expectError(error.InvalidTableTransitionFence, mounted.planSplitReservation(tmp, split, 0, .{}));
    const stale_split = try mounted.proposeAfter(try mounted.readCut(), 43, .{ .admit_split_transition = .{ .expected_source_epoch = 0, .record = split } });
    _ = try mounted.waitForApplied(stale_split);
    try std.testing.expectEqual(null, try store.nextActiveSplitTransition(tmp, group, 0));
    const restored = (try store.getRange(tmp, group, first.group_id)) orelse return error.MissingRange;
    try std.testing.expectEqual(0, restored.split_attempt_epoch);
    var cursor: u64 = 0;
    try std.testing.expectEqual(@as(?u64, table.table_id), try store.nextFreshStatement(group, &cursor, .{}));
}

test "QuePaxa HTTP retirement retry fences delayed failures and requires every decoder" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const adapter = antfly.metadata.quepaxa_catalog_http;
    const version = antfly.metadata.topology_protocol.relational_retirement_retry_version;
    const group = 56;
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, @splat('4'));
    defer cluster.deinit();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/catalog", .{cluster.dir.sub_path});
    defer a.free(path);
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var mounted = try Catalog.open(&cluster.peers[0], &store, .enroll);
    try mounted.activate();

    const Set = struct {
        fn decoder(peer: *fixture.Group, value: u16) void {
            peer.mutex.lockUncancelable(peer.io);
            defer peer.mutex.unlock(peer.io);
            peer.config.decoder_version = value;
        }
    };
    for (cluster.peers[0..2]) |*peer| Set.decoder(peer, version);
    Set.decoder(&cluster.peers[2], version - 1);

    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const lifecycle = adapter.TestDriver.retirement;
    const table: antfly.metadata.TableRecord = .{ .table_id = 7, .name = "parents", .schema_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    };
    const target =
        \\{"version":2,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    _ = try mounted.waitForApplied(try mounted.propose(40, .{ .upsert_table = table }));
    _ = try mounted.waitForApplied(try mounted.propose(41, .{ .upsert_range = .{ .table_id = 7, .group_id = 71, .range_id = 71, .start_key = "" } }));
    var job: lifecycle.Job = .{ .id = @splat(1), .source_schema_digest = lifecycle.digest(table.schema_json), .target_schema_digest = lifecycle.digest(target), .generation_set = @splat(3), .generations = &.{@splat(4)}, .target_schema_json = target, .owners = &.{.{ .group_id = 71, .range_id = 71, .start = "", .end = "" }} };
    const admin = adapter.adminSource(&mounted);
    const replace = admin.vtable.replace_table_definition_stamped_with_context.?;
    _ = try mounted.waitForApplied(try mounted.propose(43, .{ .register_node = .{ .node_id = 7, .role = "data", .lifecycle = antfly.metadata.table_manager.node_lifecycle_active } }));
    _ = try mounted.waitForApplied(try mounted.propose(44, .{ .upsert_replica_intent = .{
        .expected_metadata_version = null,
        .expected_version_fence = 0,
        .expected_target_drain_requested = false,
        .replacement = .{ .record = .{ .group_id = 71, .replica_id = 1, .local_node_id = 7 }, .store_id = 0, .peer_node_ids = &.{7} },
    } }));
    const original = (try store.getTable(tmp, group, table.table_id)).?;
    var started = original;
    started.relational_retirement_json = try std.json.Stringify.valueAlloc(tmp, job, .{});
    _ = try replace(admin.ptr, .{}, original, started);
    var failed = started;
    job.failure = "TransactionTooLarge";
    failed.relational_retirement_json = try std.json.Stringify.valueAlloc(tmp, job, .{});
    _ = try replace(admin.ptr, .{}, started, failed);
    job.failure = "";
    job.retry_generation = 1;
    var resumed = started;
    resumed.relational_retirement_json = try std.json.Stringify.valueAlloc(tmp, job, .{});
    const before = try mounted.readCut();
    // A pre-upgrade gateway can still send the old failure-clear payload.
    // Reject it before append even when the new decoder cannot activate yet.
    try std.testing.expectError(error.InvalidTableDefinitionReplacement, replace(admin.ptr, .{}, failed, started));
    try std.testing.expectError(error.InvalidTableDefinitionReplacement, mounted.proposeAfter(before, 46, .{ .compare_and_replace_table = .{ .expected = failed, .replacement = started } }));
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, replace(admin.ptr, .{}, failed, resumed));
    try std.testing.expectEqualDeep(before, try mounted.readCut());
    Set.decoder(&cluster.peers[2], version);
    _ = try replace(admin.ptr, .{}, failed, resumed);
    try std.testing.expectEqualDeep(mounted.topologyActivation(version), (try store.topologyActivation(group)).?);
    const after = try mounted.readCut();
    const restored_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/retirement-recovery", .{cluster.dir.sub_path});
    {
        const image = try store.snapshotBuilder().buildSnapshot(tmp, group);
        var restored = try MetadataStore.init(a, .{ .root_dir = restored_path });
        defer restored.deinit();
        try std.testing.expect(try restored.snapshotBuilder().installSnapshot(tmp, group, after.index, image));
    }
    {
        var reopened = try MetadataStore.init(a, .{ .root_dir = restored_path });
        defer reopened.deinit();
        try std.testing.expectEqualDeep(mounted.topologyActivation(version), (try reopened.topologyActivation(group)).?);
        try std.testing.expectEqualStrings(resumed.relational_retirement_json, (try reopened.getTable(tmp, group, table.table_id)).?.relational_retirement_json);
    }
    try std.testing.expectError(error.TableGenerationChanged, replace(admin.ptr, .{}, started, failed));
    try std.testing.expectEqualDeep(after, try mounted.readCut());
    // Even a delayed command that passed preflight before the retry must
    // compare against the new generation inside the shared apply store.
    _ = try mounted.waitForApplied(try mounted.proposeAfter(after, 42, .{ .compare_and_replace_table = .{ .expected = started, .replacement = failed } }));
    try std.testing.expectEqualStrings(resumed.relational_retirement_json, (try store.getTable(tmp, group, table.table_id)).?.relational_retirement_json);
    job.phase = .foreign_keys;
    var progressed = resumed;
    progressed.relational_retirement_json = try std.json.Stringify.valueAlloc(tmp, job, .{});
    _ = try replace(admin.ptr, .{}, resumed, progressed);
    for ([_]lifecycle.Phase{ .unique, .ready, .published }) |phase| {
        job.phase = phase;
        var next = progressed;
        if (phase == .published) {
            next.schema_json = target;
            next.read_schema_json = table.schema_json;
        }
        next.relational_retirement_json = try std.json.Stringify.valueAlloc(tmp, job, .{});
        _ = try replace(admin.ptr, .{}, progressed, next);
        progressed = next;
    }
    const owner = try mounted.claimWork(0);
    const awaiting_progress = try mounted.readCut();
    try mounted.finalizeOneSchemaMigration(owner);
    try std.testing.expectEqualDeep(awaiting_progress, try mounted.readCut());
    _ = try mounted.waitForApplied(try mounted.propose(45, .{ .upsert_schema_progress = .{ .table_id = 7, .node_id = 7, .schema_version = 2 } }));
    const successor = try mounted.claimWork(owner.generation);
    try std.testing.expectError(error.NotLeader, mounted.finalizeOneSchemaMigration(owner));
    const maintenance = antfly.metadata.quepaxa_catalog_http;
    var certification: maintenance.TestDriver.CertificationState = .{};
    var stopping = std.atomic.Value(bool).init(true);
    const worker = maintenance.maintenanceHost(&mounted, &stopping);
    const prepared = try mounted.readCut();
    try std.testing.expectError(error.Canceled, worker.execute(.schema_migration, &certification, successor));
    stopping.store(false, .release);
    try std.testing.expectError(error.NotLeader, worker.execute(.schema_migration, &certification, owner));
    try std.testing.expectError(error.NotLeader, mounted.finalizeOneSchemaMigrationWithContext(successor, .{ .metadata_work = owner }));
    try std.testing.expectEqualDeep(prepared, try mounted.readCut());
    try worker.execute(.schema_migration, &certification, successor);
    const migrated = (try store.getTable(tmp, group, table.table_id)).?;
    try std.testing.expectEqualStrings("", migrated.read_schema_json);
    try std.testing.expectEqualStrings(progressed.relational_retirement_json, migrated.relational_retirement_json);
    var completed = migrated;
    completed.relational_retirement_json = "";
    _ = try replace(admin.ptr, .{}, migrated, completed);
    try std.testing.expectEqualStrings("", (try store.getTable(tmp, group, table.table_id)).?.relational_retirement_json);
}

test "QuePaxa HTTP native statement work enrolls once and recovers with a quorum" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const version = antfly.metadata.topology_protocol.statement_version;
    const group = 55;
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, @splat('4'));
    defer cluster.deinit();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/catalog", .{cluster.dir.sub_path});
    defer a.free(path);
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var mounted = try Catalog.open(&cluster.peers[0], &store, .enroll);
    try mounted.activate();
    const owner = try mounted.claimWork(0);
    for (cluster.peers[0..2]) |*peer| CatalogProbe.decoder(peer, version);
    CatalogProbe.decoder(&cluster.peers[2], version - 1);
    const before = try mounted.readCut();
    try std.testing.expectError(error.ApplicationDecoderUnavailable, mounted.ensureStatementReady(owner));
    try std.testing.expectEqualDeep(before, try mounted.readCut());
    CatalogProbe.decoder(&cluster.peers[2], version);
    try mounted.ensureStatementReady(owner);
    const enrolled = try mounted.readCut();
    try std.testing.expectEqual(before.index + 1, enrolled.index);
    try mounted.ensureStatementReady(owner);
    try std.testing.expectEqualDeep(enrolled, try mounted.readCut());
    cluster.stop(2);
    try mounted.ensureStatementReady(owner);
    try std.testing.expectEqualDeep(enrolled, try mounted.readCut());
}

test "QuePaxa HTTP fenced FK decoder activation uses all voters and survives a voter outage" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const adapter = antfly.metadata.quepaxa_catalog_http;
    const version = antfly.metadata.topology_protocol.fenced_fk_generation_version;
    const group = 55;
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, @splat('4'));
    defer cluster.deinit();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/catalog", .{cluster.dir.sub_path});
    defer a.free(path);
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var mounted = try Catalog.open(&cluster.peers[0], &store, .enroll);
    try mounted.activate();
    const owner = try mounted.claimWork(0);
    const Set = struct {
        fn decoder(peer: *fixture.Group, value: u16) void {
            peer.mutex.lockUncancelable(peer.io);
            defer peer.mutex.unlock(peer.io);
            peer.config.decoder_version = value;
        }
    };
    for (cluster.peers[0..2]) |*peer| Set.decoder(peer, version);
    Set.decoder(&cluster.peers[2], version - 1);

    const before = try mounted.readCut();
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, adapter.activateFencedFkGeneration(&mounted, owner, .{}));
    try std.testing.expectEqualDeep(before, try mounted.readCut());
    try std.testing.expectEqual(null, try store.topologyActivation(group));

    Set.decoder(&cluster.peers[2], version);
    try adapter.activateFencedFkGeneration(&mounted, owner, .{});
    const activation = (try store.topologyActivation(group)).?;
    try std.testing.expectEqualDeep(mounted.topologyActivation(version), activation);
    const committed_fk = try mounted.readCut();
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, adapter.activateNativeSchemaMigration(&mounted, owner, .{}));
    try std.testing.expectEqualDeep(committed_fk, try mounted.readCut());
    const native_version = antfly.metadata.topology_protocol.native_schema_migration_version;
    for (&cluster.peers) |*peer| Set.decoder(peer, native_version);
    try adapter.activateNativeSchemaMigration(&mounted, owner, .{});
    try std.testing.expectEqualDeep(mounted.topologyActivation(native_version), (try store.topologyActivation(group)).?);
    const committed_native = try mounted.readCut();
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, adapter.activateSchemaPublicationDecoders(&mounted, owner, .{}));
    try std.testing.expectEqualDeep(committed_native, try mounted.readCut());
    const loss_version = antfly.metadata.topology_protocol.native_fk_loss_version;
    for (&cluster.peers) |*peer| Set.decoder(peer, loss_version);
    try adapter.activateSchemaPublicationDecoders(&mounted, owner, .{});
    try std.testing.expectEqualDeep(mounted.topologyActivation(loss_version), (try store.topologyActivation(group)).?);
    const committed = try mounted.readCut();
    cluster.stop(2);
    try adapter.activateSchemaPublicationDecoders(&mounted, owner, .{});
    try std.testing.expectEqualDeep(committed, try mounted.readCut());
}

test "QuePaxa HTTP catalog cancellation retires reserved Raft placements after snapshot restore" {
    const group = (@as(u64, 1) << 63) | 1;
    const shard = 701;
    const table_id = 17;
    const node = 100;
    const id: [16]u8 = @splat(8);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/raft-placement", .{tmp.sub_path});
    defer a.free(path);
    const reopened_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/reopened", .{tmp.sub_path});
    defer a.free(reopened_path);
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    try store.applyStandaloneCommand(group, .{ .register_node = .{ .node_id = node, .role = "data" } });
    try store.applyStandaloneCommand(group, .{ .register_store = .{
        .store_id = node,
        .node_id = node,
        .role = "data",
        .live = true,
        .raft_url = "http://127.0.0.1:10000",
        .api_url = "http://127.0.0.1:10001",
    } });
    const Driver = struct {
        fn restore(target: *MetadataStore, metadata_group: u64, command: anytype) !void {
            const bytes = try std.json.Stringify.valueAlloc(a, command, .{});
            defer a.free(bytes);
            try target.applyStandaloneCommand(metadata_group, .{ .apply_restore_staging = bytes });
        }
    };
    try Driver.restore(&store, group, .{ .id = id, .action = "reserve", .plan = .{
        .id = id,
        .cohort_digest = @as([32]u8, @splat(9)),
        .targets = .{.{
            .source_table_id = @as(u64, 1),
            .table = antfly.metadata.TableRecord{ .table_id = table_id, .name = "raft_restore_cancel", .schema_json = "{}", .desired_replica_count = 1 },
            .ranges = &[_]antfly.metadata.RangeRecord{.{
                .group_id = shard,
                .table_id = table_id,
                .range_id = shard,
                .doc_identity_shard_id = shard,
                .doc_identity_range_id = shard,
                .start_key = "",
            }},
        }},
    } });
    try Driver.restore(&store, group, .{ .id = id, .action = "begin_cancel", .expected_revision = @as(u64, 1) });
    var job = (try store.loadRestoreStaging(a, group, id)) orelse return error.RestoreAuthorityFixtureNotAdmitted;
    defer job.deinit();
    const bytes = try std.json.Stringify.valueAlloc(a, .{
        .group_id = @as(u64, shard),
        .table_id = @as(u64, table_id),
        .canceling_restore = true,
        .restore_reservation = .{ .plan_id = id, .plan_digest = job.value.plan_digest },
        .placements = &[_]antfly.raft.reconciler.PlacementIntent{.{
            .record = .{ .group_id = shard, .replica_id = 1, .local_node_id = node, .bootstrap_mode = .empty },
            .store_id = node,
            .peer_node_ids = &.{node},
        }},
    }, .{});
    defer a.free(bytes);
    try store.applyStandaloneCommand(group, .{ .apply_initial_placements = bytes });
    const image = try store.snapshotBuilder().buildSnapshot(a, group);
    defer a.free(image);
    var reopened = try MetadataStore.init(a, .{ .root_dir = reopened_path });
    defer reopened.deinit();
    try std.testing.expect(try reopened.snapshotBuilder().installSnapshot(a, group, 1, image));
    const initial = try reopened.listShardPlacementIntents(a, group, shard);
    defer reopened.freePlacementIntents(a, initial);
    try std.testing.expectEqual(@as(usize, 1), initial.len);
    try std.testing.expectEqual(.empty, initial[0].record.bootstrap_mode);

    try Driver.restore(&reopened, group, .{ .id = id, .action = "canceled", .expected_revision = @as(u64, 2), .receipt = .{
        .group_id = @as(u64, shard),
        .range_id = @as(u64, shard),
        .plan_digest = job.value.plan_digest,
        .completion_digest = @as([32]u8, @splat(5)),
    } });
    try Driver.restore(&reopened, group, .{ .id = id, .action = "finish_cancel", .expected_revision = @as(u64, 2) });
    try reopened.applyStandaloneCommand(group, .{ .apply_initial_placements = bytes });
    const remaining = try reopened.listShardPlacementIntents(a, group, shard);
    defer reopened.freePlacementIntents(a, remaining);
    try std.testing.expectEqual(@as(usize, 0), remaining.len);
}

test "QuePaxa HTTP catalog reserves hidden split voters and revokes them after rollback" {
    const fixture = @import("http_cluster.zig");
    const metadata = antfly.metadata;
    const catalog = metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const group = 41;
    const source = 701;
    const request: metadata.http_server.SplitRequest = .{ .split_key = "doc:m" };
    const table_id = 8;
    const incarnation: metadata.MetadataClusterIncarnation = "11111111111111111111111111111111".*;
    const data_voters = [_]u64{ 11, 12, 13 };
    const decoder = metadata.topology_protocol.quepaxa_split_placement_version;
    const Fixture = struct {
        fn apply(host: *Catalog, command: metadata.TransitionCommand) !void {
            const cut = try host.readCut();
            const receipt = try host.proposeAfter(cut, @as(u128, cut.index) + 1, command);
            _ = try host.waitForApplied(receipt);
        }

        fn advertise(peer: *fixture.Group, version: u16) void {
            peer.mutex.lockUncancelable(peer.io);
            defer peer.mutex.unlock(peer.io);
            peer.config.decoder_version = version;
        }
    };

    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, incarnation);
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const temp = arena.allocator();
    const first_path = try std.fmt.allocPrint(temp, ".zig-cache/tmp/{s}/split-catalog", .{cluster.dir.sub_path});
    const second_path = try std.fmt.allocPrint(temp, ".zig-cache/tmp/{s}/split-catalog-recovered", .{cluster.dir.sub_path});
    var record: metadata.SplitTransitionRecord = undefined;
    var destination: u64 = undefined;
    var placement_generation: u64 = 0;
    {
        var store = try MetadataStore.init(a, .{ .root_dir = first_path });
        defer store.deinit();
        var mounted = try Catalog.open(&cluster.peers[0], &store, .enroll);
        mounted.initial_placement_backend = .quepaxa;
        try mounted.activate();
        try Fixture.apply(&mounted, .{ .upsert_table = .{ .table_id = table_id, .name = "docs", .schema_json = relational_row_schema, .desired_replica_count = 3 } });
        try Fixture.apply(&mounted, .{ .upsert_range = .{ .group_id = source, .table_id = table_id, .start_key = "" } });
        var reports = [_]metadata.table_manager.GroupStatusReport{.{ .group_id = source, .raft_term = 1 }};
        for (data_voters) |node| {
            const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(@intCast(node)));
            try Fixture.apply(&mounted, .{ .register_node = .{ .node_id = node, .role = "data" } });
            try Fixture.apply(&mounted, .{ .register_store = .{
                .node_id = node,
                .store_id = node + 100,
                .reporter_incarnation = node,
                .replica_root_incarnation = node + 200,
                .replica_root_public_key = pair.public_key.toBytes(),
                .api_url = "http://data.local:10001",
                .raft_url = "http://data.local:10000",
                .group_statuses = &reports,
                .role = "data",
                .live = true,
            } });
        }
        const assignment = try mounted.claimWork(0);
        placement_generation = assignment.generation;
        try std.testing.expectEqual(null, try mounted.reconcileInitialPlacements(null, .quepaxa, .{ .metadata_work = assignment }));
        const parent = (try store.quepaxaPlacementGenesis(temp, group, source)) orelse return error.MissingSplitSourcePlacement;
        for (&cluster.peers) |*peer| Fixture.advertise(peer, metadata.topology_protocol.consensus_proof_version);
        try Fixture.apply(&mounted, .{ .activate_topology_protocol = try std.json.Stringify.valueAlloc(temp, mounted.topologyActivation(metadata.topology_protocol.sql_binding_pq_version), .{}) });
        // Decoder activation schedules the FK directory backfill ahead of
        // placement. Finish its single table before testing which voter
        // versions can authorize the hidden destination.
        if ((try store.relationReconciliationWork(group)).foreign_key_backfill != null) {
            try std.testing.expectEqual(null, try mounted.reconcileInitialPlacements(null, .quepaxa, .{ .metadata_work = assignment }));
            try std.testing.expect((try store.relationReconciliationWork(group)).foreign_key_backfill == null);
        }
        // Zero or one pin cannot authorize a three-voter split. Neither
        // rejection consumes a transition attempt or reserves a destination.
        for (parent.value.members[0..2]) |member| {
            const prior = try mounted.readCut();
            try std.testing.expectError(error.SplitQuorumEnrollmentRequired, metadata.quepaxa_catalog_http.adminSource(&mounted).requestSplit(a, "docs", request));
            try std.testing.expectEqualDeep(prior, try mounted.readCut());
            try std.testing.expect((try store.nextActiveSplitTransition(temp, group, 0)) == null);
            const signer: metadata.consensus_proof_fixture.State = .{
                .root_incarnation = member.root_incarnation,
                .public_key = member.root_public_key,
                .seed = @splat(@intCast(member.node_id)),
            };
            for ([_]bool{ false, true }) |hybrid| {
                const enrollment = try metadata.consensus_proof_fixture.enrollment(temp, incarnation, member.node_id, member.store_id, signer, hybrid);
                try Fixture.apply(&mounted, .{ .apply_store_root_enrollment = enrollment });
            }
            try std.testing.expect(try store.consensusMemberPin(group, incarnation, member) != null);
        }
        try std.testing.expect(try store.consensusQuorumEnrolled(group, incarnation, parent.value.members));
        try metadata.quepaxa_catalog_http.adminSource(&mounted).requestSplit(a, "docs", request);
        record = (try store.nextActiveSplitTransition(temp, group, 0)).?;
        try std.testing.expectEqual(@as(u64, 1), record.attempt_epoch);
        destination = record.destination_group_id;
        const proof = .{ .transition_id = record.transition_id, .attempt_epoch = record.attempt_epoch, .source_group_id = record.source_group_id };
        var destination_intents: [3]antfly.raft.reconciler.PlacementIntent = undefined;
        for (data_voters, &destination_intents, 1..) |node, *intent, replica| intent.* = .{
            .record = .{ .group_id = destination, .replica_id = @intCast(replica), .local_node_id = node, .bootstrap_mode = .quepaxa_genesis },
            .store_id = node + 100,
            .peer_node_ids = &data_voters,
        };
        const bytes = try std.json.Stringify.valueAlloc(temp, .{
            .table_id = @as(u64, table_id),
            .group_id = @as(u64, destination),
            .placements = destination_intents,
            .split_reservation = proof,
        }, .{});
        record.phase = .bootstrap_peer;
        try Fixture.apply(&mounted, .{ .upsert_split_transition = record });
        const bootstrapping = (try store.nextActiveSplitTransition(temp, group, 0)) orelse return error.MissingSplitTransition;
        try std.testing.expectEqual(record.phase, bootstrapping.phase);
        try std.testing.expectEqual(record.attempt_epoch, bootstrapping.attempt_epoch);
        for (cluster.peers[0..2]) |*peer| Fixture.advertise(peer, decoder);
        Fixture.advertise(&cluster.peers[2], decoder - 1);
        const cut = try mounted.readCut();
        try std.testing.expectError(error.ApplicationDecoderUnavailable, mounted.publishWorkAfter(assignment, cut, @as(u128, cut.index) + 1, .{ .apply_initial_placements = bytes }));
        try std.testing.expectEqualDeep(cut, try mounted.readCut());
        try std.testing.expect((try store.quepaxaPlacementGenesis(temp, group, destination)) == null);

        Fixture.advertise(&cluster.peers[2], decoder);
        var stale = proof;
        stale.attempt_epoch += 1;
        const stale_bytes = try std.json.Stringify.valueAlloc(temp, .{
            .table_id = @as(u64, table_id),
            .group_id = @as(u64, destination),
            .placements = destination_intents,
            .split_reservation = stale,
        }, .{});
        try mounted.applyObservedWork(assignment, cut, .{ .apply_initial_placements = stale_bytes });
        try std.testing.expect((try store.quepaxaPlacementGenesis(temp, group, destination)) == null);
        const before_placement = try mounted.readCut();
        try std.testing.expectEqual(fixture.Group.DecoderSupport.supported, try cluster.peers[0].decoderSupport(decoder));
        try std.testing.expectEqual(null, try mounted.reconcileInitialPlacements(null, .quepaxa, .{ .metadata_work = assignment }));
        const after_placement = try mounted.readCut();
        try std.testing.expectEqual(before_placement.index + 1, after_placement.index);
        const placed = (try store.quepaxaPlacementGenesis(temp, group, destination)) orelse return error.SplitPlacementNotApplied;
        const reservation = placed.value.split_reservation orelse return error.MissingSplitReservation;
        try std.testing.expectEqualDeep(@TypeOf(reservation).fromRecord(record), reservation);
        const placements = try store.listPlacementIntents(temp, group);
        try std.testing.expectEqual(@as(usize, 6), placements.len);
        try Fixture.apply(&mounted, .{ .upsert_range = .{ .group_id = destination, .table_id = table_id, .start_key = "doc:m" } });
        const ranges = try store.listRanges(temp, group);
        try std.testing.expectEqual(@as(usize, 1), ranges.len);
        try std.testing.expectEqual(@as(u64, source), ranges[0].group_id);
    }

    for (&cluster.peers) |*peer| Fixture.advertise(peer, metadata.topology_protocol.consensus_proof_version);
    cluster.stop(0);
    var recovered = try MetadataStore.init(a, .{ .root_dir = second_path });
    defer recovered.deinit();
    var survivor = try Catalog.open(&cluster.peers[1], &recovered, .enroll);
    survivor.initial_placement_backend = .quepaxa;
    const proof = .{ .transition_id = record.transition_id, .attempt_epoch = record.attempt_epoch, .source_group_id = record.source_group_id };
    _ = try survivor.readCut();
    const ordinary = try recovered.quepaxaReplicaAdmissionJson(temp, group, .{ .group_id = destination, .node_id = 11, .store_id = 111 });
    try std.testing.expectEqualStrings("null", ordinary);
    for (data_voters) |node| {
        const admission = try recovered.quepaxaReplicaAdmissionJson(temp, group, .{
            .group_id = destination,
            .node_id = node,
            .store_id = node + 100,
            .split = .{ .transition_id = proof.transition_id, .attempt_epoch = proof.attempt_epoch, .source_group_id = proof.source_group_id },
        });
        const parsed = try std.json.parseFromSliceLeaky(std.json.Value, temp, admission, .{});
        const owner = parsed.object.get("split_owner").?.object;
        try std.testing.expectEqualStrings("doc:m", owner.get("start_key").?.string);
        try std.testing.expectEqual(@as(i64, source), owner.get("identity").?.object.get("shard_id").?.integer);
    }
    record.phase = .rolling_back;
    record.rollback_reason = "test cancellation";
    try Fixture.apply(&survivor, .{ .upsert_split_transition = record });
    const revoked = try recovered.quepaxaReplicaAdmissionJson(temp, group, .{
        .group_id = destination,
        .node_id = 11,
        .store_id = 111,
        .split = .{ .transition_id = proof.transition_id, .attempt_epoch = proof.attempt_epoch, .source_group_id = proof.source_group_id },
    });
    try std.testing.expectEqualStrings("null", revoked);
    record.phase = .rolled_back;
    try Fixture.apply(&survivor, .{ .upsert_split_transition = record });
    try std.testing.expectEqual(@as(usize, 3), (try recovered.listPlacementIntents(temp, group)).len);
    try std.testing.expect((try recovered.quepaxaPlacementGenesis(temp, group, destination)) != null);
    record.transition_id += 1;
    record.attempt_epoch += 1;
    record.phase = .prepare;
    record.rollback_reason = null;
    try Fixture.apply(&survivor, .{ .admit_split_transition = .{ .expected_source_epoch = 1, .record = record } });
    const retained_splits = try recovered.listSplitTransitions(temp, group);
    try std.testing.expectEqual(@as(usize, 1), retained_splits.len);
    try std.testing.expectEqual(metadata.TransitionPhase.rolled_back, retained_splits[0].phase);
    try std.testing.expect((try recovered.nextActiveSplitTransition(temp, group, 0)) == null);

    const admin = metadata.quepaxa_catalog_http.adminSource(&survivor);
    var explicit = request;
    explicit.destination_group_id = destination;
    try std.testing.expectError(error.DestinationRangeAlreadyExists, admin.requestSplit(a, "docs", explicit));
    try admin.requestSplit(a, "docs", request);
    const replacement = (try recovered.nextActiveSplitTransition(temp, group, 0)).?;
    try std.testing.expectEqual(@as(u64, 2), replacement.attempt_epoch);
    try std.testing.expectEqual(proof.transition_id, replacement.transition_id);
    try std.testing.expect(replacement.destination_group_id != destination);
    const admitted = try survivor.readCut();
    try admin.requestSplit(a, "docs", request);
    try std.testing.expectEqualDeep(admitted, try survivor.readCut());
    try std.testing.expectError(error.SplitInProgress, admin.requestSplit(a, "docs", explicit));

    // Identity can become unsafe after admission. Publish the cancellation
    // before contacting data, then let rollback run despite the bad report.
    var runtime = [_]metadata.table_manager.RuntimeGroupStatusReport{.{
        .group_id = source,
        .doc_count = 1,
        .doc_identity = .{ .rebuild_required = true },
    }};
    for (data_voters) |node| {
        var report = (try recovered.readStore(temp, group, node + 100, true)).?;
        report.runtime_statuses = &runtime;
        report.status_generation += 1;
        try Fixture.apply(&survivor, .{ .register_store = report });
    }
    {
        // Keep evidence for the active split, even though the control view
        // must not copy the per-index diagnostics used by the admin view.
        const read_control = admin.vtable.control_snapshot orelse return error.MissingControlSnapshot;
        var control = try read_control(admin.ptr);
        defer admin.freeAdminSnapshot(&control);
        try std.testing.expectEqual(data_voters.len, control.stores.len);
        for (control.stores) |store_record| {
            try std.testing.expectEqual(0, store_record.runtime_statuses.len);
            try std.testing.expectEqual(1, store_record.group_statuses.len);
            try std.testing.expectEqual(source, store_record.group_statuses[0].group_id);
        }
        var detailed = try admin.adminSnapshot();
        defer admin.freeAdminSnapshot(&detailed);
        for (detailed.stores) |store_record| {
            try std.testing.expectEqual(1, store_record.runtime_statuses.len);
            try std.testing.expect(store_record.runtime_statuses[0].doc_identity.rebuild_required);
        }
    }
    const Data = struct {
        observed: bool = false,
        rolled_back: bool = false,

        pub fn fetchGroupShardObserveSplit(self: *@This(), _: []const u8, _: u64, _: metadata.SplitTransitionRecord) !metadata.SplitObservation {
            self.observed = true;
            return .{ .source_local_leader = true, .status = .{
                .phase = .prepare,
                .bootstrapped = false,
                .replay_required = false,
                .replay_caught_up = false,
                .cutover_ready = false,
                .destination_ready_for_reads = false,
                .source_delta_sequence = 0,
                .dest_delta_sequence = 0,
            } };
        }
        pub fn fetchGroupShardExecute(self: *@This(), _: []const u8, shard: u64, action: metadata.TransitionAction) !void {
            self.rolled_back = shard == source and action == .rollback_split and action.rollback_split.attempt_epoch == 2;
        }
        pub fn fetchSplitCutoverReadiness(_: *@This(), _: []const u8, _: u64, _: metadata.quepaxa_split_cutover.Readiness) !bool {
            return error.UnexpectedReadinessProbe;
        }
        pub fn fetchSplitCutoverReceipt(_: *@This(), _: []const u8, _: metadata.quepaxa_split_cutover.Request, _: antfly.public_api.operation.RequestContext) !metadata.quepaxa_split_cutover.Observation {
            return error.UnexpectedReceipt;
        }
    };
    var data: Data = .{};
    var worker: metadata.quepaxa_split_reconciliation.Reconciler = .{};
    const work = try survivor.claimWork(placement_generation);
    try worker.step(&survivor, work, &data);
    try std.testing.expect(!data.observed);
    const rollback = (try recovered.nextActiveSplitTransition(temp, group, 0)).?;
    try std.testing.expectEqual(metadata.TransitionPhase.rolling_back, rollback.phase);
    try std.testing.expectEqualStrings("doc_identity_namespace_mismatch", rollback.rollback_reason.?);
    try worker.step(&survivor, work, &data);
    try std.testing.expect(data.rolled_back);
}

test "QuePaxa HTTP split certificate binds the source epoch and requires both signatures" {
    const metadata = antfly.metadata;
    const protocol = metadata.quepaxa_split_cutover;
    const alloc = std.testing.allocator;
    const seed: [32]u8 = @splat(7);
    const key = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
    const root = metadata.QuePaxaPlacementGenesis.Member{
        .node_id = 4,
        .store_id = 9,
        .root_incarnation = 10,
        .root_public_key = key.public_key.toBytes(),
    };
    var scope: protocol.Scope = .{
        .metadata_group = 41,
        .metadata_incarnation = @splat('1'),
        .table_id = 8,
        .reservation = .{ .source_group_id = 701, .transition_id = 11, .attempt_epoch = 1 },
        .destination_group = 702,
        .sequence = 5,
    };
    const cut: protocol.Cut = .{ .index = 19, .digest = @splat(2) };
    const Root = metadata.consensus_proof_fixture.State;
    const signer: Root = .{ .root_incarnation = root.root_incarnation, .seed = seed, .public_key = root.root_public_key };
    const pq = try metadata.consensus_proof_fixture.signer(signer);
    const original = try protocol.Receipt.sign(scope, .source, cut, root, signer, &pq);
    const encoded = try std.json.Stringify.valueAlloc(alloc, protocol.Observation{ .cut = cut, .receipt = original }, .{});
    defer alloc.free(encoded);
    try std.testing.expect(encoded.len <= protocol.max_observation_bytes);
    const decoded = try std.json.parseFromSlice(protocol.Observation, alloc, encoded, .{});
    defer decoded.deinit();
    try decoded.value.receipt.verify(scope, .source, cut, root);
    var forged = original;
    forged.proof.mldsa87[0] = '!';
    try std.testing.expectError(error.Forbidden, forged.verify(scope, .source, cut, root));
    forged = original;
    forged.proof.signature[0] ^= 1;
    try std.testing.expectError(error.Forbidden, forged.verify(scope, .source, cut, root));
    try std.testing.expectEqual(metadata.topology_protocol.consensus_proof_version, scope.decoderVersion(3));
    try original.verify(scope, .source, cut, root);

    scope.source_epoch = 2;
    try std.testing.expectEqual(metadata.topology_protocol.consensus_proof_version, scope.decoderVersion(3));
    try std.testing.expectError(error.Forbidden, original.verify(scope, .source, cut, root));
    const replacement = try protocol.Receipt.sign(scope, .source, cut, root, signer, &pq);
    try replacement.verify(scope, .source, cut, root);
    scope.source_epoch = 3;
    try std.testing.expectError(error.Forbidden, replacement.verify(scope, .source, cut, root));
    scope.source_epoch = 1;
    try std.testing.expectError(error.InvalidQuePaxaSplitCutover, scope.validate());
}

test "QuePaxa HTTP catalog publishes both split ranges only with matching durable quorum proofs" {
    const fixture = @import("http_cluster.zig");
    const metadata = antfly.metadata;
    const protocol = metadata.quepaxa_split_cutover;
    const catalog = metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const group = 41;
    const source = 701;
    const destination = 702;
    const table = 8;
    const incarnation: metadata.MetadataClusterIncarnation = "11111111111111111111111111111111".*;
    const Fixture = struct {
        fn apply(host: *Catalog, command: metadata.TransitionCommand) !void {
            const cut = try host.readCut();
            const receipt = try host.proposeAfter(cut, @as(u128, cut.index) + 1, command);
            _ = try host.waitForApplied(receipt);
        }
        fn advertise(peer: *fixture.Group, version: u16) void {
            peer.mutex.lockUncancelable(peer.io);
            defer peer.mutex.unlock(peer.io);
            peer.config.decoder_version = version;
        }
        fn expectHidden(store: *MetadataStore, alloc: std.mem.Allocator) !void {
            const ranges = try store.listRanges(alloc, group);
            try std.testing.expectEqual(@as(usize, 1), ranges.len);
            try std.testing.expectEqual(@as(u64, source), ranges[0].group_id);
            try std.testing.expectEqual(null, ranges[0].end_key);
            const splits = try store.listSplitTransitions(alloc, group);
            try std.testing.expectEqual(@as(usize, 1), splits.len);
            try std.testing.expectEqual(metadata.TransitionPhase.finalizing, splits[0].phase);
            const wrapped = (try store.nextActiveSplitTransition(alloc, group, splits[0].transition_id)).?;
            try std.testing.expectEqualDeep(splits[0], wrapped);
        }
    };

    const Data = struct {
        proof: protocol.Command = undefined,
        signing_ready: bool = false,
        stage: enum { initial, prepared, started, bootstrapped, caught_up, finalized } = .initial,
        hold_destination: bool = true,

        pub fn fetchGroupShardObserveSplit(self: *@This(), _: []const u8, _: u64, _: metadata.SplitTransitionRecord) anyerror!metadata.SplitObservation {
            return .{ .source_local_leader = true, .status = .{
                .phase = switch (self.stage) {
                    .initial, .prepared => .prepare,
                    .started => .bootstrap_peer,
                    .bootstrapped => .replay_deltas,
                    .caught_up => .cutover_ready,
                    .finalized => .finalized,
                },
                .source_split_phase = switch (self.stage) {
                    .initial => null,
                    .prepared => .prepare,
                    .started, .bootstrapped, .caught_up => .splitting,
                    .finalized => .none,
                },
                .bootstrapped = @backingInt(self.stage) >= @backingInt(@TypeOf(self.stage).bootstrapped),
                .replay_required = false,
                .replay_caught_up = true,
                .cutover_ready = self.stage == .caught_up or self.stage == .finalized,
                .destination_ready_for_reads = true,
                .source_delta_sequence = self.proof.scope.sequence,
                .dest_delta_sequence = self.proof.scope.sequence,
            } };
        }

        pub fn fetchGroupShardExecute(self: *@This(), _: []const u8, source_group: u64, action: metadata.TransitionAction) !void {
            try std.testing.expectEqual(@as(u64, source), source_group);
            const Expected = @typeInfo(metadata.TransitionAction).@"union".tag_type.?;
            const expected: Expected = switch (self.stage) {
                .initial => .prepare_split_source,
                .prepared => .start_split_source,
                .started => .bootstrap_split_destination,
                .bootstrapped => .catch_up_split_destination,
                .caught_up => .finalize_split_source,
                .finalized => return error.TestUnexpectedResult,
            };
            try std.testing.expectEqual(expected, std.meta.activeTag(action));
            self.stage = @fromBackingInt(@intCast(@backingInt(self.stage) + 1));
        }

        pub fn fetchSplitCutoverReadiness(self: *@This(), _: []const u8, _: u64, probe: protocol.Readiness) !bool {
            return self.signing_ready and probe.root_incarnation == probe.node_id + 200 and !std.mem.allEqual(u8, &probe.pq_key_id, 0);
        }

        pub fn fetchSplitCutoverReceipt(self: *@This(), endpoint: []const u8, request: protocol.Request, _: antfly.public_api.operation.RequestContext) !protocol.Observation {
            try std.testing.expect(self.stage == .finalized);
            try std.testing.expectEqualDeep(self.proof.scope, request.scope);
            const quorum = if (request.role == .source) self.proof.source else self.proof.destination;
            for (quorum.receipts, 0..) |receipt, index| {
                var url: [80]u8 = undefined;
                if (!std.mem.eql(u8, endpoint, try std.fmt.bufPrint(&url, "http://data-{d}.local:10001", .{receipt.node_id}))) continue;
                if (request.role == .destination and self.hold_destination and index != 0) break;
                return .{ .cut = quorum.cut, .receipt = receipt };
            }
            return error.GroupLeaderUnavailable;
        }
    };
    var data: Data = .{};
    var worker: metadata.quepaxa_split_reconciliation.Reconciler = .{};

    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, incarnation);
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const temp = arena.allocator();
    const path = try std.fmt.allocPrint(temp, ".zig-cache/tmp/{s}/split-publish", .{cluster.dir.sub_path});
    const survivor_path = try std.fmt.allocPrint(temp, ".zig-cache/tmp/{s}/split-publish-survivor", .{cluster.dir.sub_path});
    const cold_path = try std.fmt.allocPrint(temp, ".zig-cache/tmp/{s}/split-publish-recovered", .{cluster.dir.sub_path});
    const version = metadata.topology_protocol.consensus_proof_version;
    for (&cluster.peers) |*peer| Fixture.advertise(peer, version);
    const scope: protocol.Scope = .{
        .metadata_group = group,
        .metadata_incarnation = incarnation,
        .table_id = table,
        .reservation = .{ .transition_id = 442, .attempt_epoch = 1, .source_group_id = source },
        .destination_group = destination,
        .sequence = 21,
    };
    var command: metadata.TransitionCommand = undefined;
    var original_work: metadata.job_state.WorkToken = undefined;
    {
        var store = try MetadataStore.init(a, .{ .root_dir = path });
        defer store.deinit();
        var mounted = try Catalog.open(&cluster.peers[0], &store, .enroll);
        try mounted.activate();
        try Fixture.apply(&mounted, .{ .upsert_table = .{ .table_id = table, .name = "docs", .schema_json = relational_row_schema, .desired_replica_count = 3 } });
        try Fixture.apply(&mounted, .{ .upsert_range = .{ .group_id = source, .table_id = table, .start_key = "" } });

        const source_receipts = try temp.alloc(protocol.Receipt, 2);
        const destination_receipts = try temp.alloc(protocol.Receipt, 2);
        const publication: protocol.Command = .{
            .scope = scope,
            .source = .{ .cut = .{ .index = 40, .digest = @splat(1) }, .receipts = source_receipts },
            .destination = .{ .cut = .{ .index = 38, .digest = @splat(2) }, .receipts = destination_receipts },
        };
        for (fixture.members) |node| {
            const seed: [32]u8 = @splat(@intCast(node));
            const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
            const member: metadata.QuePaxaPlacementGenesis.Member = .{
                .node_id = node,
                .store_id = node + 100,
                .root_incarnation = node + 200,
                .root_public_key = pair.public_key.toBytes(),
            };
            try Fixture.apply(&mounted, .{ .register_node = .{ .node_id = node, .role = "data" } });
            try Fixture.apply(&mounted, .{ .register_store = .{
                .node_id = node,
                .store_id = member.store_id,
                .reporter_incarnation = node,
                .replica_root_incarnation = member.root_incarnation,
                .replica_root_public_key = member.root_public_key,
                .api_url = try std.fmt.allocPrint(temp, "http://data-{d}.local:10001", .{node}),
                .raft_url = "http://data.local:10000",
                .role = "data",
                .live = true,
            } });
        }
        original_work = try mounted.claimWork(0);
        try std.testing.expectEqual(null, try mounted.reconcileInitialPlacements(null, .quepaxa, .{ .metadata_work = original_work }));
        const parent = (try store.quepaxaPlacementGenesis(temp, group, source)) orelse return error.MissingSplitSourcePlacement;
        try Fixture.apply(&mounted, .{ .activate_topology_protocol = try std.json.Stringify.valueAlloc(temp, mounted.topologyActivation(metadata.topology_protocol.sql_binding_pq_version), .{}) });
        try std.testing.expect(!try store.consensusQuorumEnrolled(group, incarnation, parent.value.members));
        for (parent.value.members, 0..) |member, i| {
            const node = member.node_id;
            const seed: [32]u8 = @splat(@intCast(node));
            const Root = metadata.consensus_proof_fixture.State;
            const signer: Root = .{ .root_incarnation = member.root_incarnation, .public_key = member.root_public_key, .seed = seed };
            for ([_]bool{ false, true }) |hybrid| {
                const enrollment = try metadata.consensus_proof_fixture.enrollment(temp, incarnation, node, member.store_id, signer, hybrid);
                try Fixture.apply(&mounted, .{ .apply_store_root_enrollment = enrollment });
            }
            if (i < 2) {
                const pq = try metadata.consensus_proof_fixture.signer(signer);
                for ([_]protocol.Role{ .source, .destination }) |role| {
                    const cut = if (role == .source) publication.source.cut else publication.destination.cut;
                    const receipts = if (role == .source) source_receipts else destination_receipts;
                    receipts[i] = try protocol.Receipt.sign(scope, role, cut, member, signer, &pq);
                }
            }
        }
        try std.testing.expect(try store.consensusQuorumEnrolled(group, incarnation, parent.value.members));
        // A stale but allocatable store can still be in the catalog when an
        // unavailable voter has already been replaced for a particular shard.
        const retired_node = 99;
        const retired_key = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(retired_node));
        try Fixture.apply(&mounted, .{ .register_node = .{ .node_id = retired_node, .role = "data" } });
        try Fixture.apply(&mounted, .{ .register_store = .{
            .node_id = retired_node,
            .store_id = retired_node + 100,
            .reporter_incarnation = retired_node,
            .replica_root_incarnation = retired_node + 200,
            .replica_root_public_key = retired_key.public_key.toBytes(),
            .api_url = "http://data-99.local:10001",
            .raft_url = "http://data-99.local:10000",
            .role = "data",
            .live = true,
        } });
        var record: metadata.SplitTransitionRecord = .{
            .transition_id = scope.reservation.transition_id,
            .attempt_epoch = scope.reservation.attempt_epoch,
            .source_group_id = source,
            .destination_group_id = destination,
            .split_key = "doc:m",
            .table_contract = .{
                .table_id = table,
                .table_name = "docs",
                .schema_json = relational_row_schema,
                .indexes_json = "{}",
                .source_identity = .{ .shard_id = source, .range_id = source },
                .target_identity = .{ .shard_id = source, .range_id = source },
            },
        };
        try Fixture.apply(&mounted, .{ .admit_split_transition = .{ .expected_source_epoch = 0, .record = record } });
        data.proof = publication;

        try worker.step(&mounted, original_work, &data);
        try std.testing.expect(data.stage == .prepared);
        try worker.step(&mounted, original_work, &data);
        try std.testing.expect(data.stage == .prepared);
        try worker.step(&mounted, original_work, &data);
        try std.testing.expect(data.stage == .started);
        // No bootstrap action can run before the hidden voters are admitted.
        try worker.step(&mounted, original_work, &data);
        try std.testing.expect(data.stage == .started);
        // Activating the proof decoder also schedules the FK directory backfill.
        if ((try store.relationReconciliationWork(group)).foreign_key_backfill != null)
            try std.testing.expectEqual(null, try mounted.reconcileInitialPlacements(null, .quepaxa, .{ .metadata_work = original_work }));
        try std.testing.expectEqual(null, try mounted.reconcileInitialPlacements(null, .quepaxa, .{ .metadata_work = original_work }));
        const child = (try store.quepaxaPlacementGenesis(temp, group, destination)) orelse return error.MissingSplitDestinationPlacement;
        try std.testing.expectEqualDeep(parent.value.members, child.value.members);
        try worker.step(&mounted, original_work, &data);
        try std.testing.expect(data.stage == .bootstrapped);
        try worker.step(&mounted, original_work, &data);
        try std.testing.expect(data.stage == .bootstrapped);
        try worker.step(&mounted, original_work, &data);
        try std.testing.expect(data.stage == .caught_up);
        command = .{ .publish_quepaxa_split = try std.json.Stringify.valueAlloc(temp, publication, .{}) };
        Fixture.advertise(&cluster.peers[2], version - 1);
        const before = try mounted.readCut();
        try std.testing.expectError(error.ApplicationDecoderUnavailable, mounted.proposeAfter(before, @as(u128, before.index) + 1, command));
        try std.testing.expectEqualDeep(before, try mounted.readCut());
        Fixture.advertise(&cluster.peers[2], version);
        // A mounted cohort without the enrolled signing keys cannot finalize.
        try worker.step(&mounted, original_work, &data);
        try std.testing.expectEqualDeep(before, try mounted.readCut());
        data.signing_ready = true;
        // First enroll the decoder and activate topology, then publish the
        // finalizing phase before dispatching source finalization.
        try worker.step(&mounted, original_work, &data);
        try worker.step(&mounted, original_work, &data);
        try std.testing.expect(data.stage == .caught_up);
        record.phase = .finalized;
        try Fixture.apply(&mounted, .{ .upsert_split_transition = record });
        record.phase = .rolling_back;
        record.rollback_reason = "late cancellation";
        try Fixture.apply(&mounted, .{ .upsert_split_transition = record });
        try Fixture.expectHidden(&store, temp);

        var successor = publication;
        successor.scope.source_epoch = 2;
        const successor_bytes = try std.json.Stringify.valueAlloc(temp, successor, .{});
        Fixture.advertise(&cluster.peers[2], version - 1);
        const successor_cut = try mounted.readCut();
        try std.testing.expectError(error.ApplicationDecoderUnavailable, mounted.proposeAfter(
            successor_cut,
            @as(u128, successor_cut.index) + 1,
            .{ .publish_quepaxa_split = successor_bytes },
        ));
        try std.testing.expectEqualDeep(successor_cut, try mounted.readCut());
        Fixture.advertise(&cluster.peers[2], version);

        var forged = publication;
        forged.destination = publication.source;
        try Fixture.apply(&mounted, .{ .publish_quepaxa_split = try std.json.Stringify.valueAlloc(temp, forged, .{}) });
        try Fixture.expectHidden(&store, temp);
        forged = publication;
        forged.scope.sequence += 1;
        try Fixture.apply(&mounted, .{ .publish_quepaxa_split = try std.json.Stringify.valueAlloc(temp, forged, .{}) });
        try Fixture.expectHidden(&store, temp);
        try worker.step(&mounted, original_work, &data);
        try std.testing.expect(data.stage == .finalized);
        try Fixture.expectHidden(&store, temp);
    }

    cluster.stop(0);
    {
        var store = try MetadataStore.init(a, .{ .root_dir = survivor_path });
        defer store.deinit();
        var mounted = try Catalog.open(&cluster.peers[1], &store, .enroll);
        _ = try mounted.readCut();
        try Fixture.expectHidden(&store, temp);
        const work = try mounted.claimWork(original_work.generation);
        try std.testing.expectError(error.NotLeader, worker.step(&mounted, original_work, &data));
        try worker.step(&mounted, work, &data);
        try Fixture.expectHidden(&store, temp);
        data.hold_destination = false;
        try worker.step(&mounted, work, &data);
        const fence = try store.getTableTransitionFence(group, table);
        try std.testing.expect(!fence.active());
        try Fixture.apply(&mounted, command);
        try std.testing.expectEqualDeep(fence, try store.getTableTransitionFence(group, table));
    }

    var recovered = try MetadataStore.init(a, .{ .root_dir = cold_path });
    defer recovered.deinit();
    var survivor = try Catalog.open(&cluster.peers[1], &recovered, .enroll);
    _ = try survivor.readCut();
    const ranges = try recovered.listRanges(temp, group);
    try std.testing.expectEqual(@as(usize, 2), ranges.len);
    const left, const right = if (ranges[0].group_id == source) .{ ranges[0], ranges[1] } else .{ ranges[1], ranges[0] };
    try std.testing.expectEqual(@as(u64, source), left.group_id);
    try std.testing.expectEqualStrings("doc:m", left.end_key.?);
    try std.testing.expectEqual(@as(u64, destination), right.group_id);
    try std.testing.expectEqualStrings(left.end_key.?, right.start_key);
    try std.testing.expectEqual(null, right.end_key);
    try std.testing.expectEqual(@as(u64, destination), right.range_id);
    try std.testing.expectEqual(metadata.table_manager.rangeDocIdentityShardId(left), metadata.table_manager.rangeDocIdentityShardId(right));
    try std.testing.expectEqual(metadata.table_manager.rangeDocIdentityRangeId(left), metadata.table_manager.rangeDocIdentityRangeId(right));
    const splits = try recovered.listSplitTransitions(temp, group);
    try std.testing.expectEqual(@as(usize, 1), splits.len);
    try std.testing.expectEqual(metadata.TransitionPhase.finalized, splits[0].phase);
    try std.testing.expect((try recovered.nextActiveSplitTransition(temp, group, 0)) == null);

    // The split raised the durable proof floor. A fresh reporter must
    // still be able to register on a cold quorum without the third peer.
    const registration = metadata.quepaxa_catalog_http.nodeRegistrationBackend(&survivor);
    for ([_]u64{ 1, 2 }) |reporter| {
        var renewal: metadata.NodeRegistration = .{
            .node = .{ .node_id = 777, .role = "data" },
            .store = .{
                .node_id = 777,
                .store_id = 777,
                .role = "data",
                .reporter_incarnation = reporter,
                .replica_root_incarnation = 123,
                .replica_root_public_key = @splat(1),
                .api_url = "http://data.local:10001",
                .raft_url = "http://data.local:10000",
                .live = true,
            },
        };
        try registration.register(temp, .{}, &renewal);
        const registered = (try recovered.readStore(temp, group, 777, false)).?;
        try std.testing.expectEqual(reporter, registered.reporter_incarnation);
    }

    const query: metadata.QuePaxaReplicaAdmissionRequest = .{
        .group_id = destination,
        .node_id = fixture.members[0],
        .store_id = fixture.members[0] + 100,
    };
    const admitted = try recovered.quepaxaReplicaAdmissionJson(temp, group, query);
    const admission = try std.json.parseFromSliceLeaky(metadata.QuePaxaReplicaAdmission, temp, admitted, .{});
    try std.testing.expectEqualDeep(scope.reservation, admission.genesis.split_reservation.?);
    try std.testing.expectEqual(@as(u64, source), admission.split_owner.?.identity.shard_id);
    try std.testing.expectEqualStrings("doc:m", admission.split_owner.?.start_key);
    try std.testing.expectEqualDeep(protocol.Publication{ .cut = .{ .index = 38, .digest = @splat(2) }, .sequence = scope.sequence }, admission.split_owner.?.publication.?);
    try std.testing.expectEqualStrings("null", try recovered.quepaxaReplicaAdmissionJson(temp, group, .{
        .group_id = query.group_id,
        .node_id = query.node_id,
        .store_id = query.store_id,
        .split = .{ .transition_id = scope.reservation.transition_id, .attempt_epoch = 2, .source_group_id = source },
    }));

    try Fixture.apply(&survivor, .{ .remove_split_transition = .{ .transition_id = scope.reservation.transition_id } });
    try std.testing.expectEqual(@as(usize, 0), (try recovered.listSplitTransitions(temp, group)).len);
    const latest = try survivor.readCut();
    const image = try recovered.snapshotBuilder().buildSnapshot(temp, group);
    const restored_path = try std.fmt.allocPrint(temp, ".zig-cache/tmp/{s}/split-publish-restored", .{cluster.dir.sub_path});
    var restored = try MetadataStore.init(a, .{ .root_dir = restored_path });
    defer restored.deinit();
    try restored.installQuePaxaSnapshot(temp, group, latest.index, image, null, latest.prefix);
    try std.testing.expectEqualStrings(admitted, try restored.quepaxaReplicaAdmissionJson(temp, group, query));
}

test "experimental native return HTTP catalog publishes a native return through the authenticated control operation" {
    const fixture = @import("http_cluster.zig");
    const metadata = antfly.metadata;
    const catalog = metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const group = 41;
    const shard = 701;
    const table_id = 8;
    const incarnation: metadata.MetadataClusterIncarnation = "11111111111111111111111111111111".*;
    const source_voters = [_]u64{ 11, 12, 13 };
    const target_voters = [_]u64{ 14, 15, 16 };
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, incarnation);
    defer cluster.deinit();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/native-cutover", .{cluster.dir.sub_path});
    defer a.free(path);
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var mounted = try Catalog.open(&cluster.peers[0], &store, .enroll);
    try mounted.activate();

    const Fixture = struct {
        fn apply(host: *Catalog, command: metadata.TransitionCommand) !void {
            const cut = try host.readCut();
            const receipt = try host.proposeAfter(cut, @as(u128, cut.index) + 1, command);
            _ = try host.waitForApplied(receipt);
        }
        fn decoder(peer: *fixture.Group, version: u16) void {
            peer.mutex.lockUncancelable(peer.io);
            defer peer.mutex.unlock(peer.io);
            peer.config.decoder_version = version;
        }
    };
    try Fixture.apply(&mounted, .{ .upsert_table = .{ .table_id = table_id, .name = "docs", .schema_json = relational_row_schema, .desired_replica_count = 3 } });
    try Fixture.apply(&mounted, .{ .upsert_range = .{ .group_id = shard, .table_id = table_id, .start_key = "" } });
    const cutover = metadata.native_return_cutover;
    const evidence = metadata.consensus_proof_fixture;
    for (&cluster.peers) |*peer| Fixture.decoder(peer, metadata.topology_protocol.sql_binding_pq_version);
    const activation = try std.json.Stringify.valueAlloc(a, mounted.topologyActivation(metadata.topology_protocol.sql_binding_pq_version), .{});
    defer a.free(activation);
    try Fixture.apply(&mounted, .{ .activate_topology_protocol = activation });
    var roots: [6]cutover.readiness.Destination = undefined;
    for (source_voters ++ target_voters, &roots) |node, *destination| {
        const seed: [32]u8 = @splat(@as(u8, @intCast(node)));
        const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
        destination.* = .{ .node_id = node, .store_id = node + 100, .root_incarnation = node + 200, .public_key = pair.public_key.toBytes() };
        try Fixture.apply(&mounted, .{ .register_node = .{ .node_id = node } });
        try Fixture.apply(&mounted, .{ .register_store = .{
            .node_id = node,
            .store_id = destination.store_id,
            .reporter_incarnation = node,
            .replica_root_incarnation = destination.root_incarnation,
            .replica_root_public_key = destination.public_key,
            .api_url = "http://data.local:10001",
            .raft_url = "http://data.local:10000",
        } });
    }
    var initial: [3]antfly.raft.reconciler.PlacementIntent = undefined;
    for (source_voters, &initial, 1..) |node, *intent, index| {
        intent.* = .{
            .record = .{ .group_id = shard, .replica_id = @intCast(index), .local_node_id = node, .bootstrap_mode = .quepaxa_genesis },
            .store_id = node + 100,
            .peer_node_ids = &source_voters,
        };
    }
    const bytes = try std.json.Stringify.valueAlloc(a, .{ .table_id = table_id, .group_id = shard, .placements = initial }, .{});
    defer a.free(bytes);
    try mounted.applyObservedWork(try mounted.claimWork(0), null, .{ .apply_initial_placements = bytes });
    const scope_binding: antfly.data.quepaxa_table.Binding = .{ .table = "docs", .table_id = table_id, .metadata_group = group, .metadata_incarnation = incarnation };
    var ready: [3]cutover.readiness.Receipt = undefined;
    const command: cutover.Command = blk: {
        const partial: cutover.Command = .{
            .plan = .{
                .migration = 8,
                .source_group = shard,
                .source_epoch = 1,
                .source_application = try scope_binding.applicationId(),
                .source_incarnation = incarnation,
                .cut = 17,
                .prefix_hash = @splat(3),
                .target_group = shard,
                .target_incarnation = "22222222222222222222222222222222".*,
                .source_voters = &source_voters,
                .target_voters = &target_voters,
                .snapshot_sha256 = @splat(4),
                .receipts_sha256 = @splat(5),
            },
            .scope = undefined,
            .ready = &ready,
        };
        var request = partial;
        request.scope = .{ .metadata_group = group, .metadata_incarnation = incarnation, .table_id = table_id, .target_group = shard, .plan_digest = try request.plan.digest() };
        for (&ready, roots[3..]) |*receipt, destination| {
            const physical: evidence.State = .{
                .root_incarnation = destination.root_incarnation,
                .seed = @splat(@as(u8, @intCast(destination.node_id))),
                .public_key = destination.public_key,
            };
            for ([_]bool{ false, true }) |hybrid| {
                const encoded = try evidence.enrollment(a, incarnation, destination.node_id, destination.store_id, physical, hybrid);
                defer a.free(encoded);
                try Fixture.apply(&mounted, .{ .apply_store_root_enrollment = encoded });
            }
            receipt.* = try cutover.readiness.Receipt.sign(request.scope, destination, physical, &try evidence.signer(physical));
        }
        break :blk request;
    };

    const source = metadata.quepaxa_catalog_http.adminSource(&mounted);
    const system_catalog = source.vtable.system_catalog.?;
    try std.testing.expectError(error.Forbidden, system_catalog(source.ptr, a, .{}, .{ .native_raft_return_cutover = command }));
    const floor = metadata.topology_protocol.native_return_cutover_version;
    for (cluster.peers[0..2]) |*peer| Fixture.decoder(peer, floor);
    Fixture.decoder(&cluster.peers[2], floor - 1);
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, system_catalog(source.ptr, a, .{ .setting_admin = true }, .{ .native_raft_return_cutover = command }));
    try std.testing.expect((try store.nativeReturnCutoverDigest(group, shard)) == null);

    Fixture.decoder(&cluster.peers[2], floor);
    const reply = try system_catalog(source.ptr, a, .{ .setting_admin = true }, .{ .native_raft_return_cutover = command });
    defer a.free(reply);
    try std.testing.expectEqualStrings("{\"applied\":true}", reply);
    const intents = try store.listPlacementIntents(a, group);
    defer store.freePlacementIntents(a, intents);
    try std.testing.expectEqual(target_voters.len, intents.len);
    for (intents, target_voters) |placement, node| {
        try std.testing.expectEqual(node, placement.record.local_node_id);
        try std.testing.expect(placement.record.bootstrap_mode == .native_raft_return);
    }
}

test "QuePaxa HTTP catalog preserves successive voter replacements across proposer loss and snapshot restore" {
    const fixture = @import("http_cluster.zig");
    const metadata = antfly.metadata;
    const catalog = metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const group = 0x8000000000000001;
    const shard = 702;
    const table_id = 8;
    const table_name = "docs";
    const incarnation: metadata.MetadataClusterIncarnation = @splat('4');
    const source_voters = [3]u64{ 11, 12, 13 };
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, incarnation);
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/plan-origin", .{cluster.dir.sub_path});
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var mounted = try Catalog.open(&cluster.peers[0], &store, .enroll);
    try mounted.activate();
    const Fixture = struct {
        fn apply(host: *Catalog, command: metadata.TransitionCommand) !void {
            const cut = try host.readCut();
            const receipt = try host.proposeAfter(cut, @as(u128, cut.index) + 1, command);
            _ = try host.waitForApplied(receipt);
        }
        fn decoder(peer: *fixture.Group, version: u16) void {
            peer.mutex.lockUncancelable(peer.io);
            defer peer.mutex.unlock(peer.io);
            peer.config.decoder_version = version;
        }
    };
    try Fixture.apply(&mounted, .{ .upsert_table = .{
        .table_id = table_id,
        .name = table_name,
        .schema_json = relational_row_schema,
        .desired_replica_count = 3,
    } });
    try Fixture.apply(&mounted, .{ .upsert_range = .{ .group_id = shard, .table_id = table_id, .start_key = "" } });
    const floor = metadata.topology_protocol.consensus_proof_version;
    for (&cluster.peers) |*peer| Fixture.decoder(peer, floor);
    const proof_fixture = metadata.consensus_proof_fixture;
    const activation = try std.json.Stringify.valueAlloc(tmp, mounted.topologyActivation(metadata.topology_protocol.sql_binding_pq_version), .{});
    try Fixture.apply(&mounted, .{ .activate_topology_protocol = activation });
    const Root = @typeInfo(@TypeOf(metadata.quepaxa_successor.ReadyReceipt.sign)).@"fn".param_types[2].?;
    var roots: [5]metadata.QuePaxaPlacementGenesis.Member = undefined;
    var signers: [5]Root = undefined;
    for (source_voters ++ [2]u64{ 14, 15 }, &roots, &signers) |node, *root, *signer| {
        const seed: [32]u8 = @splat(@intCast(node));
        const key = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
        signer.* = .{ .root_incarnation = node + 200, .seed = seed, .public_key = key.public_key.toBytes() };
        root.* = .{ .node_id = node, .store_id = node + 100, .root_incarnation = signer.root_incarnation, .root_public_key = signer.public_key };
        try Fixture.apply(&mounted, .{ .register_node = .{ .node_id = node } });
        try Fixture.apply(&mounted, .{ .register_store = .{
            .node_id = node,
            .store_id = root.store_id,
            .reporter_incarnation = node,
            .status_generation = 1,
            .native_generation_restore_version = metadata.table_manager.native_sql_binding_pq_version,
            .replica_root_incarnation = root.root_incarnation,
            .replica_root_public_key = root.root_public_key,
            .api_url = "http://data.local:10001",
            .raft_url = "http://data.local:10000",
        } });
        for ([_]bool{ false, true }) |hybrid| {
            const enrollment = try proof_fixture.enrollment(tmp, incarnation, node, root.store_id, signer.*, hybrid);
            try Fixture.apply(&mounted, .{ .apply_store_root_enrollment = enrollment });
        }
    }
    var placement: [3]antfly.raft.reconciler.PlacementIntent = undefined;
    for (roots[0..3], &placement, 1..) |root, *intent, index| {
        intent.* = .{
            .record = .{ .group_id = shard, .replica_id = @intCast(index), .local_node_id = root.node_id, .bootstrap_mode = .quepaxa_genesis },
            .store_id = root.store_id,
            .peer_node_ids = &source_voters,
        };
    }
    const placement_bytes = try std.json.Stringify.valueAlloc(tmp, .{ .table_id = table_id, .group_id = shard, .placements = placement }, .{});
    const work = try mounted.claimWork(0);
    try mounted.applyObservedWork(work, null, .{ .apply_initial_placements = placement_bytes });
    const binding: antfly.data.quepaxa_table.Binding = .{ .table = table_name, .table_id = table_id, .metadata_group = group, .metadata_incarnation = incarnation };
    const plan: metadata.QuePaxaSuccessorPlan = .{
        .metadata_group = group,
        .metadata_incarnation = incarnation,
        .table_id = table_id,
        .group = shard,
        .application = try binding.applicationId(),
        .predecessor_epoch = 1,
        .predecessor = roots[0..3],
        .successor = &.{ roots[0], roots[1], roots[3] },
    };
    const source = metadata.quepaxa_catalog_http.adminSource(&mounted);
    const system_catalog = source.vtable.system_catalog.?;
    try std.testing.expectError(error.Forbidden, system_catalog(source.ptr, a, .{}, .{ .reserve_quepaxa_successor = plan }));
    try std.testing.expectError(error.Forbidden, system_catalog(source.ptr, a, .{}, .{ .quepaxa_successor_plan = .{ .group = shard, .predecessor_epoch = 1 } }));
    Fixture.decoder(&cluster.peers[0], floor);
    for (cluster.peers[1..]) |*peer| Fixture.decoder(peer, floor - 1);
    try std.testing.expectError(error.ApplicationDecoderUnavailable, mounted.reserveSuccessor(plan));
    try std.testing.expect((try mounted.readSuccessorPlan(a, shard, 1)) == null);
    Fixture.decoder(&cluster.peers[1], floor);

    const CatalogCall = @typeInfo(@TypeOf(metadata.http_client.MetadataHttpClient.readSystemCatalog)).@"fn".param_types[2].?;
    const lookup: CatalogCall = .{ .quepaxa_replacement_candidate = shard };
    try std.testing.expectError(error.Forbidden, system_catalog(source.ptr, tmp, .{}, lookup));
    try std.testing.expectEqualStrings("null", try system_catalog(source.ptr, tmp, .{ .setting_admin = true }, lookup));
    const PlanPage = metadata.quepaxa_successor.PlanPage;
    const ProbePage = metadata.quepaxa_successor.ProbePage;
    const probes = try std.json.parseFromSliceLeaky(ProbePage, tmp, try store.quepaxaStoreProbePageJson(tmp, group, null), .{});
    const observation = for (probes.targets) |probe| {
        if (probe.observed.store_id == roots[2].store_id) break probe.observed;
    } else return error.MissingProbeTarget;
    // An unbounded exclusive relation follows the same physical pool
    // through automatic repair, operator lookup and direct reservation.
    // Keep the old voters alive while a fresh in-pool root takes over.
    mounted.tenant_profile = .{
        .grants_table_id = table_id + 1,
        .tables = &.{.{ .table_id = table_id, .exclusive_tenant = "a", .policy_generation = 1, .catalog_epoch = 1 }},
        .placement = .{
            .staging_table_ids = &.{table_id + 2},
            .tenant_index_ranges = true,
            .overrides = &.{.{
                .tenant_id = "a",
                .node_ids = &.{ roots[0].node_id, roots[1].node_id, roots[4].node_id },
                .consensus_groups = .dedicated,
            }},
        },
    };
    try mounted.tenant_profile.?.validate();
    var query: metadata.quepaxa_successor.RepairQuery = .{};
    try query.attach(tmp, mounted.tenant_profile.?);
    try std.testing.expectEqual(1, query.dedicated.len);
    try std.testing.expectEqual(table_id, query.dedicated[0].table_id);
    try std.testing.expectEqual(2, query.keyed_tables.len);
    for ([_]u64{ table_id + 1, table_id + 2 }) |id|
        try std.testing.expect(std.mem.indexOfScalar(u64, query.keyed_tables, id) != null);
    const exclusive = try std.json.parseFromSliceLeaky(PlanPage, tmp, try store.quepaxaRepairCandidatePageJson(tmp, group, query), .{});
    const goal = exclusive.plan orelse return error.MissingSuccessorPlan;
    try std.testing.expectEqual(roots[4].node_id, goal.successor[2].node_id);
    const manual = try metadata.QuePaxaSuccessorPlan.decode(tmp, try system_catalog(source.ptr, tmp, .{ .setting_admin = true }, lookup));
    defer manual.deinit();
    try std.testing.expectEqual(try goal.digest(), try manual.value.digest());
    try std.testing.expectError(error.InvalidSuccessorPlan, mounted.reserveSuccessor(plan));
    try std.testing.expect((try mounted.readSuccessorPlan(a, shard, 1)) == null);
    mounted.tenant_profile = null;
    const suspected = try std.json.parseFromSliceLeaky(PlanPage, tmp, try store.quepaxaRepairCandidatePageJson(tmp, group, .{ .failures = &.{observation} }), .{});
    const migrate = try std.json.parseFromSliceLeaky(PlanPage, tmp, try store.quepaxaRepairCandidatePageJson(tmp, group, .{
        .pools = &.{.{ .tenant_id = "a", .node_ids = &.{roots[2].node_id} }},
        .keyed_tables = &.{plan.table_id},
    }), .{});
    try std.testing.expectEqual(try plan.digest(), try (migrate.plan orelse return error.MissingSuccessorPlan).digest());
    const dedicated = try std.json.parseFromSliceLeaky(PlanPage, tmp, try store.quepaxaRepairCandidatePageJson(tmp, group, .{
        .pools = &.{.{ .tenant_id = "a", .partition_only = true, .node_ids = &.{ roots[0].node_id, roots[1].node_id, roots[3].node_id } }},
        .dedicated = &.{.{ .table_id = plan.table_id, .pool_index = 0 }},
    }), .{});
    try std.testing.expectEqual(try plan.digest(), try (dedicated.plan orelse return error.MissingSuccessorPlan).digest());
    try std.testing.expectEqual(try plan.digest(), try (suspected.plan orelse return error.MissingSuccessorPlan).digest());
    var replaced_reporter = observation;
    replaced_reporter.status_generation -= 1;
    const stale_probe = try std.json.parseFromSliceLeaky(PlanPage, tmp, try store.quepaxaRepairCandidatePageJson(tmp, group, .{ .failures = &.{replaced_reporter} }), .{});
    try std.testing.expect(stale_probe.plan == null);
    try source.requestNodeShutdown(roots[2].node_id);
    try source.requestNodeShutdown(roots[1].node_id);
    try std.testing.expectEqualStrings("null", try system_catalog(source.ptr, tmp, .{ .setting_admin = true }, lookup));
    try source.cancelNodeShutdown(roots[1].node_id);
    const candidate = try system_catalog(source.ptr, tmp, .{ .setting_admin = true }, lookup);
    const selected = try metadata.QuePaxaSuccessorPlan.decode(tmp, candidate);
    defer selected.deinit();
    try std.testing.expectEqual(try plan.digest(), try selected.value.digest());

    var forged = plan;
    var wrong_target = roots[3];
    wrong_target.root_incarnation += 1;
    forged.successor = &.{ roots[0], roots[1], wrong_target };
    try std.testing.expectError(error.SuccessorPlanNotApplied, mounted.reserveSuccessor(forged));
    try std.testing.expectError(error.PrefixChanged, mounted.reserveRepairAt(try mounted.readCut(), forged));
    const response = try system_catalog(source.ptr, tmp, .{ .setting_admin = true }, .{ .reserve_quepaxa_successor = plan });
    const digest = (try std.json.parseFromSliceLeaky(struct { digest: [32]u8 }, tmp, response, .{})).digest;
    const pending = try std.json.parseFromSliceLeaky(PlanPage, tmp, try store.pendingQuePaxaSuccessorJson(tmp, group, null), .{});
    try std.testing.expectEqual(digest, try (pending.plan orelse return error.MissingSuccessorPlan).digest());
    const after = try std.json.parseFromSliceLeaky(PlanPage, tmp, try store.pendingQuePaxaSuccessorJson(tmp, group, pending.after), .{});
    try std.testing.expect(after.plan == null);
    const committed = try mounted.readCut();
    try std.testing.expectEqual(try plan.digest(), digest);
    try std.testing.expectEqual(digest, try mounted.reserveSuccessor(selected.value));
    try std.testing.expectEqual(committed.index, (try mounted.readCut()).index);
    try source.cancelNodeShutdown(roots[2].node_id);
    try std.testing.expectEqualStrings(candidate, try system_catalog(source.ptr, tmp, .{ .setting_admin = true }, lookup));

    // The serving roster still matches while the current epoch is
    // reserved. Check the donor at this cut before resolving the missing
    // peer. A historical reservation must stop blocking after activation.
    mounted.allow_online_merge_admissions = true;
    try std.testing.expectError(error.TableTransitionActive, source.requestMerge(tmp, table_name, .{ .donor_group_id = shard, .receiver_group_id = shard + 1 }));
    // This retained voter begins draining after reservation. The other two
    // successor roots can still install the checkpoint and prove a majority.
    try source.requestNodeShutdown(roots[1].node_id);
    const draining = try std.json.parseFromSliceLeaky(PlanPage, tmp, try store.pendingQuePaxaSuccessorJson(tmp, group, null), .{});
    try std.testing.expectEqual(digest, try (draining.plan orelse return error.MissingSuccessorPlan).digest());

    const readiness = metadata.quepaxa_successor;
    const ready = try readiness.ReadyCut.init(plan, .{ .index = 55, .hash = @splat(7) });
    const first = try readiness.ReadyReceipt.sign(ready, roots[0], signers[0], &try proof_fixture.signer(signers[0]));
    const second = try readiness.ReadyReceipt.sign(ready, roots[3], signers[3], &try proof_fixture.signer(signers[3]));
    const evidence: readiness.Readiness = .{ .ready = ready, .receipts = &.{ first, second } };
    const call: CatalogCall = .{ .record_quepaxa_successor_readiness = evidence };
    try std.testing.expectError(error.Forbidden, system_catalog(source.ptr, tmp, .{}, call));
    try std.testing.expectError(error.SuccessorReadinessNotApplied, mounted.activateSuccessor(ready));
    for (cluster.peers[1..]) |*peer| Fixture.decoder(peer, floor - 1);
    try std.testing.expectError(error.ApplicationDecoderUnavailable, mounted.recordSuccessorReadiness(evidence));
    try std.testing.expect((try mounted.readSuccessorReadyCut(shard, 1)) == null);
    for (&cluster.peers) |*peer| Fixture.decoder(peer, floor);

    try std.testing.expectError(error.IncompleteSuccessorReadiness, mounted.recordSuccessorReadiness(.{ .ready = ready, .receipts = &.{first} }));
    try std.testing.expectError(error.InvalidSuccessorReadiness, mounted.recordSuccessorReadiness(.{ .ready = ready, .receipts = &.{ first, first } }));
    var other_cut = ready;
    other_cut.cut.index += 1;
    try std.testing.expectError(error.InvalidSuccessorReadiness, mounted.recordSuccessorReadiness(.{ .ready = other_cut, .receipts = evidence.receipts }));
    var wrong_key = try proof_fixture.signer(signers[1]);
    wrong_key.root_incarnation = signers[0].root_incarnation;
    const substituted = try readiness.ReadyReceipt.sign(ready, roots[0], signers[0], &wrong_key);
    const untrusted: readiness.Readiness = .{ .ready = ready, .receipts = &.{ substituted, second } };
    try untrusted.verify(plan);
    try std.testing.expectError(error.SuccessorReadinessNotApplied, mounted.recordSuccessorReadiness(untrusted));
    try std.testing.expect((try mounted.readSuccessorReadyCut(shard, 1)) == null);
    const ready_bytes = try system_catalog(source.ptr, tmp, .{ .setting_admin = true }, call);
    try std.testing.expectEqual(ready, try std.json.parseFromSliceLeaky(readiness.ReadyCut, tmp, ready_bytes, .{}));
    const ready_committed = try mounted.readCut();
    try std.testing.expectEqual(ready, try mounted.recordSuccessorReadiness(evidence));
    const other_first = try readiness.ReadyReceipt.sign(other_cut, roots[0], signers[0], &try proof_fixture.signer(signers[0]));
    const other_second = try readiness.ReadyReceipt.sign(other_cut, roots[3], signers[3], &try proof_fixture.signer(signers[3]));
    try std.testing.expectError(error.ConflictingSuccessorReadiness, mounted.recordSuccessorReadiness(.{ .ready = other_cut, .receipts = &.{ other_first, other_second } }));
    try std.testing.expectEqual(ready_committed.index, (try mounted.readCut()).index);

    try std.testing.expect((try store.quepaxaSuccessorActiveCut(group, shard, 1)) == null);
    const AdmissionRequest = @FieldType(CatalogCall, "quepaxa_replica_admission");
    const retired_query: AdmissionRequest = .{ .group_id = shard, .node_id = roots[2].node_id, .store_id = roots[2].store_id };
    const successor_query: AdmissionRequest = .{ .group_id = shard, .node_id = roots[3].node_id, .store_id = roots[3].store_id };
    try std.testing.expect(!std.mem.eql(u8, "null", try store.quepaxaReplicaAdmissionJson(tmp, group, retired_query)));
    try std.testing.expectEqualStrings("null", try store.quepaxaReplicaAdmissionJson(tmp, group, successor_query));
    try std.testing.expectError(error.ConflictingSuccessorReadiness, mounted.activateSuccessor(other_cut));
    for (cluster.peers[1..]) |*peer| Fixture.decoder(peer, floor - 1);
    try std.testing.expectError(error.ApplicationDecoderUnavailable, mounted.activateSuccessor(ready));
    const decoder_check: CatalogCall = .{ .quepaxa_successor_ready_cut = .{
        .group = shard,
        .predecessor_epoch = 1,
        .active = true,
        .check_activation_decoder = true,
    } };
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, system_catalog(source.ptr, tmp, .{ .setting_admin = true }, decoder_check));
    const activate: CatalogCall = .{ .activate_quepaxa_successor = ready };
    try std.testing.expectError(error.Forbidden, system_catalog(source.ptr, tmp, .{}, activate));
    for (&cluster.peers) |*peer| Fixture.decoder(peer, floor);
    try std.testing.expectEqualStrings("null", try system_catalog(source.ptr, tmp, .{ .setting_admin = true }, decoder_check));
    const active = try system_catalog(source.ptr, tmp, .{ .setting_admin = true }, activate);
    try std.testing.expectEqual(ready, try readiness.ReadyCut.decode(tmp, active));
    const completed_page = try std.json.parseFromSliceLeaky(PlanPage, tmp, try store.pendingQuePaxaSuccessorJson(tmp, group, null), .{});
    try std.testing.expect(completed_page.plan == null);
    try std.testing.expectError(error.UnsupportedOperation, source.requestMerge(tmp, table_name, .{ .donor_group_id = shard, .receiver_group_id = shard + 1 }));
    const active_committed = try mounted.readCut();
    try std.testing.expectEqual(ready, try mounted.activateSuccessor(ready));
    try std.testing.expectEqual(active_committed.index, (try mounted.readCut()).index);
    try std.testing.expectEqualStrings("null", try store.quepaxaReplicaAdmissionJson(tmp, group, retired_query));
    const admission = try store.quepaxaReplicaAdmissionJson(tmp, group, successor_query);
    const admitted = (try std.json.parseFromSliceLeaky(?metadata.QuePaxaReplicaAdmission, tmp, admission, .{})) orelse
        return error.MissingSuccessorAdmission;
    try std.testing.expectEqual(ready, admitted.successor.?.ready);
    try std.testing.expectEqualSlices(u64, &.{ 11, 12, 14 }, admitted.intent.peer_node_ids);
    try std.testing.expect(admitted.intent.record.metadata_version > 1);
    try source.cancelNodeShutdown(roots[1].node_id);

    var next = plan;
    next.predecessor_epoch = 2;
    next.predecessor = plan.successor;
    next.successor = &.{ roots[0], roots[4], roots[3] };
    for (cluster.peers[1..]) |*peer| Fixture.decoder(peer, floor - 1);
    try std.testing.expectError(error.ApplicationDecoderUnavailable, mounted.reserveSuccessor(next));
    for (&cluster.peers) |*peer| Fixture.decoder(peer, floor);
    var stale = next;
    stale.predecessor = plan.predecessor;
    try std.testing.expectError(error.SuccessorPlanNotApplied, mounted.reserveSuccessor(stale));
    try source.requestNodeShutdown(roots[1].node_id);
    // An old physical root may register under a new node and store ID.
    // Its shard image is still from a prior epoch.
    try Fixture.apply(&mounted, .{ .register_node = .{ .node_id = 10 } });
    try Fixture.apply(&mounted, .{ .register_store = .{
        .node_id = 10,
        .store_id = 110,
        .reporter_incarnation = 10,
        .replica_root_incarnation = roots[2].root_incarnation,
        .replica_root_public_key = roots[2].root_public_key,
        .api_url = "http://data.local:10001",
        .raft_url = "http://data.local:10000",
    } });
    const version = floor;
    Fixture.decoder(&cluster.peers[0], version);
    Fixture.decoder(&cluster.peers[1], version - 1);
    Fixture.decoder(&cluster.peers[2], version - 1);
    try std.testing.expectError(error.ApplicationDecoderUnavailable, mounted.requireSuccessorDecoder());
    Fixture.decoder(&cluster.peers[1], version);
    try mounted.requireSuccessorDecoder();
    const second_candidate = try system_catalog(source.ptr, tmp, .{ .setting_admin = true }, lookup);
    const second_selected = try metadata.QuePaxaSuccessorPlan.decode(tmp, second_candidate);
    defer second_selected.deinit();
    try std.testing.expectEqual(try next.digest(), try second_selected.value.digest());
    const canceled_cut = try mounted.readWorkCut(work);
    const candidate_page = try std.json.parseFromSliceLeaky(PlanPage, tmp, try store.quepaxaRepairCandidatePageJson(tmp, group, .{}), .{});
    const repair = candidate_page.plan orelse return error.MissingSuccessorPlan;
    try std.testing.expectEqual(try next.digest(), try repair.digest());
    try source.cancelNodeShutdown(roots[1].node_id);
    try std.testing.expectError(error.PrefixChanged, mounted.reserveRepairAt(canceled_cut, repair));
    try std.testing.expect((try mounted.readSuccessorPlan(tmp, shard, 2)) == null);
    const canceled_page = try std.json.parseFromSliceLeaky(PlanPage, tmp, try store.quepaxaRepairCandidatePageJson(tmp, group, .{}), .{});
    try std.testing.expect(canceled_page.plan == null);
    try source.requestNodeShutdown(roots[1].node_id);
    const repair_cut = try mounted.readWorkCut(work);
    const fresh_page = try std.json.parseFromSliceLeaky(PlanPage, tmp, try store.quepaxaRepairCandidatePageJson(tmp, group, .{}), .{});
    try mounted.reserveRepairAt(repair_cut, fresh_page.plan orelse return error.MissingSuccessorPlan);
    try std.testing.expectError(error.TableTransitionActive, source.requestMerge(tmp, table_name, .{ .donor_group_id = shard, .receiver_group_id = shard + 1 }));
    const reserved_page = try std.json.parseFromSliceLeaky(PlanPage, tmp, try store.quepaxaRepairCandidatePageJson(tmp, group, .{}), .{});
    try std.testing.expect(reserved_page.plan == null);

    // The retained node re-registers with a different physical root before
    // the two remaining successor roots present their sealed-cut receipts.
    const prior = roots[3];
    const new_key = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(36));
    const replacement: Root = .{ .root_incarnation = 236, .seed = @splat(36), .public_key = new_key.public_key.toBytes() };
    const report: metadata.table_manager.StoreRecord = .{
        .node_id = roots[3].node_id,
        .store_id = roots[3].store_id,
        .reporter_incarnation = 36,
        .status_generation = 1,
        .native_generation_restore_version = metadata.table_manager.native_sql_binding_pq_version,
        .replica_root_incarnation = 236,
        .replica_root_public_key = new_key.public_key.toBytes(),
        .api_url = "http://replacement.local:10001",
        .raft_url = "http://replacement.local:10000",
    };
    try Fixture.apply(&mounted, .{ .register_store = report });
    try std.testing.expectEqual(roots[3].root_incarnation, (try store.readStore(tmp, group, report.store_id, false)).?.replica_root_incarnation);
    // A replacement must name the currently booted, enrolled physical root.
    const previous_pq = try proof_fixture.signer(signers[3]);
    const instance: [16]u8 = @splat(36);
    var prior_boot = try (metadata.quepaxa_catalog_http.TestDriver.relationBootWire.Request{
        .metadata_group_id = group,
        .identity = .{
            .metadata_incarnation = incarnation,
            .node_id = report.node_id,
            .store_id = report.store_id,
            .root_incarnation = roots[3].root_incarnation,
            .public_key = roots[3].root_public_key,
            .pq_key_id = previous_pq.key_id,
        },
        .reporter_incarnation = roots[3].node_id,
        .native_instance = instance,
        .command = .{ .claim = .{ .node_id = report.node_id, .instance = instance, .expected_generation = 0, .expected_instance = null } },
    }).sign(signers[3]);
    try prior_boot.countersignBoot(&previous_pq);
    const boot_bytes = try std.json.Stringify.valueAlloc(tmp, prior_boot, .{});
    _ = try store.sqlRelationBootPreflightJson(tmp, group, boot_bytes);
    try Fixture.apply(&mounted, .{ .apply_sql_relation_boot = boot_bytes });
    const replacement_bytes = try proof_fixture.hybridEnrollment(tmp, incarnation, report.node_id, report.store_id, replacement, roots[3].root_incarnation);
    try Fixture.apply(&mounted, .{ .apply_store_root_enrollment = replacement_bytes });
    try Fixture.apply(&mounted, .{ .register_store = report });
    try std.testing.expectEqual(replacement.root_incarnation, (try store.readStore(tmp, group, report.store_id, false)).?.replica_root_incarnation);
    const next_page = try std.json.parseFromSliceLeaky(PlanPage, tmp, try store.pendingQuePaxaSuccessorJson(tmp, group, null), .{});
    try std.testing.expectEqual(try next.digest(), try (next_page.plan orelse return error.MissingSuccessorPlan).digest());

    const registered = (try store.readStore(tmp, group, prior.store_id, true)).?;
    try std.testing.expectEqual(replacement.root_incarnation, registered.replica_root_incarnation);
    const stale_cut = try readiness.ReadyCut.init(next, ready.cut);
    const stale_first = try readiness.ReadyReceipt.sign(stale_cut, roots[0], signers[0], &try proof_fixture.signer(signers[0]));
    const stale_second = try readiness.ReadyReceipt.sign(stale_cut, roots[4], signers[4], &try proof_fixture.signer(signers[4]));
    try std.testing.expectError(error.SuccessorReadinessNotApplied, mounted.recordSuccessorReadiness(.{
        .ready = stale_cut,
        .receipts = &.{ stale_first, stale_second },
    }));

    const next_cut = try readiness.ReadyCut.init(next, .{ .index = 77, .hash = @splat(8) });
    const next_first = try readiness.ReadyReceipt.sign(next_cut, roots[0], signers[0], &try proof_fixture.signer(signers[0]));
    const next_second = try readiness.ReadyReceipt.sign(next_cut, roots[4], signers[4], &try proof_fixture.signer(signers[4]));
    try std.testing.expectEqual(next_cut, try mounted.recordSuccessorReadiness(.{
        .ready = next_cut,
        .receipts = &.{ next_first, next_second },
    }));
    try std.testing.expectEqual(next_cut, try mounted.activateSuccessor(next_cut));
    try std.testing.expectEqualStrings("null", try store.quepaxaReplicaAdmissionJson(tmp, group, successor_query));
    const retained_query: AdmissionRequest = .{ .group_id = shard, .node_id = roots[0].node_id, .store_id = roots[0].store_id };
    const spare_key = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(16));
    try Fixture.apply(&mounted, .{ .register_node = .{ .node_id = 16 } });
    try Fixture.apply(&mounted, .{ .register_store = .{
        .node_id = 16,
        .store_id = 116,
        .reporter_incarnation = 16,
        .status_generation = 1,
        .replica_root_incarnation = 216,
        .replica_root_public_key = spare_key.public_key.toBytes(),
        .api_url = "http://spare.local:10001",
        .raft_url = "http://spare.local:10000",
    } });
    const spare_candidate = try store.quepaxaReplacementCandidateJson(tmp, group, shard, .{});
    var repair_after_root_loss = try metadata.QuePaxaSuccessorPlan.decode(tmp, spare_candidate);
    defer repair_after_root_loss.deinit();
    try std.testing.expectEqual(3, repair_after_root_loss.value.predecessor_epoch);
    try std.testing.expectEqualSlices(metadata.QuePaxaPlacementGenesis.Member, next.successor, repair_after_root_loss.value.predecessor);
    try std.testing.expectEqual(16, repair_after_root_loss.value.successor[2].node_id);
    const latest = try mounted.readCut();
    try std.testing.expectEqual(ready, try mounted.activateSuccessor(ready));
    try std.testing.expectEqual(latest.index, (try mounted.readCut()).index);
    const latest_admission = try store.quepaxaReplicaAdmissionJson(tmp, group, retained_query);
    const latest_replica = (try std.json.parseFromSliceLeaky(?metadata.QuePaxaReplicaAdmission, tmp, latest_admission, .{})) orelse
        return error.MissingSuccessorAdmission;
    try std.testing.expectEqual(next_cut, latest_replica.successor.?.ready);
    try std.testing.expectEqualSlices(u64, &.{ 11, 15, 14 }, latest_replica.intent.peer_node_ids);
    try std.testing.expect(latest_replica.intent.record.metadata_version > admitted.intent.record.metadata_version);

    cluster.stop(0);

    const surviving_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/plan-survivor", .{cluster.dir.sub_path});
    var surviving_store = try MetadataStore.init(a, .{ .root_dir = surviving_path });
    defer surviving_store.deinit();
    var survivor = try Catalog.open(&cluster.peers[1], &surviving_store, .enroll);
    try std.testing.expectEqual(digest, try survivor.reserveSuccessor(plan));
    Fixture.decoder(&cluster.peers[2], version - 1);
    try std.testing.expectError(error.ApplicationDecoderUnavailable, survivor.requireSuccessorDecoder());
    Fixture.decoder(&cluster.peers[2], version);
    try survivor.requireSuccessorDecoder();
    const survivor_source = metadata.quepaxa_catalog_http.adminSource(&survivor);
    const completed = try survivor_source.vtable.system_catalog.?(survivor_source.ptr, tmp, .{ .setting_admin = true }, decoder_check);
    try std.testing.expectEqual(ready, try readiness.ReadyCut.decode(tmp, completed));
    const observed = try survivor_source.vtable.system_catalog.?(survivor_source.ptr, tmp, .{ .setting_admin = true }, .{
        .quepaxa_successor_plan = .{ .group = shard, .predecessor_epoch = 1 },
    });
    var observed_plan = try std.json.parseFromSlice(metadata.QuePaxaSuccessorPlan, a, observed, .{});
    defer observed_plan.deinit();
    try std.testing.expectEqual(digest, try observed_plan.value.digest());
    var conflict = plan;
    conflict.successor = &.{ roots[1], roots[0], roots[3] };
    try std.testing.expectError(error.ConflictingSuccessorPlan, survivor.reserveSuccessor(conflict));
    try std.testing.expectEqual(latest.index, (try survivor.readCut()).index);
    try std.testing.expectEqual(ready, (try survivor.readSuccessorReadyCut(shard, 1)).?);
    try std.testing.expectEqual(ready, (try surviving_store.quepaxaSuccessorActiveCut(group, shard, 1)).?);

    const image = try surviving_store.snapshotBuilder().buildSnapshot(a, group);
    defer a.free(image);
    const restored_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/plan-restored", .{cluster.dir.sub_path});
    var restored = try MetadataStore.init(a, .{ .root_dir = restored_path });
    defer restored.deinit();
    const evidence_json = try std.json.Stringify.valueAlloc(tmp, evidence, .{});
    const evidence_offset = std.mem.indexOf(u8, image, evidence_json) orelse return error.MissingSuccessorReadiness;
    const index_offset = std.mem.indexOf(u8, evidence_json, "\"index\":55") orelse return error.MissingSuccessorReadiness;
    const tampered = try tmp.dupe(u8, image);
    tampered[evidence_offset + index_offset + "\"index\":".len] = '6';
    try std.testing.expectError(error.InvalidMetadataSnapshot, restored.installQuePaxaSnapshot(a, group, latest.index, tampered, null, latest.prefix));
    // The original root signed the first cut. Its replacement must
    // remain linked by one generation, even on a fresh recovery target.
    const terminal = try std.json.Stringify.valueAlloc(tmp, .{
        .origin = roots[3].root_incarnation,
        .generation = @as(u64, 1),
        .successor = @as(?u8, null),
    }, .{});
    const terminal_offset = std.mem.indexOf(u8, image, terminal) orelse return error.MissingReplacementHistory;
    const generation = std.mem.indexOf(u8, terminal, "\"generation\":1").? + "\"generation\":".len;
    const skipped = try tmp.dupe(u8, image);
    skipped[terminal_offset + generation] = '2';
    try std.testing.expectError(error.InvalidMetadataSnapshot, restored.installQuePaxaSnapshot(a, group, latest.index, skipped, null, latest.prefix));
    try restored.installQuePaxaSnapshot(a, group, latest.index, image, null, latest.prefix);
    var installed = (try restored.getQuePaxaSuccessorPlan(a, group, shard, 1)) orelse return error.MissingSuccessorPlan;
    defer installed.deinit();
    try std.testing.expectEqual(digest, try installed.value.digest());
    try std.testing.expectEqual(ready, (try restored.quepaxaSuccessorReadyCut(group, shard, 1)).?);
    try std.testing.expectEqual(ready, (try restored.quepaxaSuccessorActiveCut(group, shard, 1)).?);
    try std.testing.expectEqualStrings("null", try restored.quepaxaReplicaAdmissionJson(tmp, group, retired_query));
    try std.testing.expectEqual(next_cut, (try restored.quepaxaSuccessorActiveCut(group, shard, 2)).?);
    try std.testing.expectEqualStrings("null", try restored.quepaxaReplicaAdmissionJson(tmp, group, successor_query));
    try std.testing.expectEqualStrings(latest_admission, try restored.quepaxaReplicaAdmissionJson(tmp, group, retained_query));
    try std.testing.expectError(error.PrefixChanged, survivor.reserveRepairAt(try survivor.readCut(), conflict));
}

test "QuePaxa HTTP online merge routes use current shard owners and retain donor replica endpoints" {
    const metadata = antfly.metadata;
    const alloc = std.testing.allocator;
    const incarnation = "0123456789abcdef0123456789abcdef".*;
    const Resolver = struct {
        const Token = metadata.quepaxa_online_merge.WorkToken;
        attempts: usize = 0,
        return_wrong_owner: bool = false,

        pub fn fetchShardWorkOwner(self: *@This(), endpoint: []const u8, group: u64, request: anytype, _: antfly.public_api.operation.RequestContext) !Token {
            self.attempts += 1;
            try std.testing.expectEqual(@as(u64, 9), request.metadata_group);
            try std.testing.expectEqual(incarnation, request.metadata_incarnation);
            try std.testing.expectEqual(@as(u64, 17), request.table_id);
            switch (request.node) {
                101 => {
                    try std.testing.expectEqualStrings("http://first", endpoint);
                    try std.testing.expectEqual(@as(u64, 51), request.placement_version);
                    return error.GroupLeaderUnavailable;
                },
                102 => {
                    try std.testing.expectEqualStrings("http://second", endpoint);
                    try std.testing.expectEqual(@as(u64, 52), request.placement_version);
                    try std.testing.expectEqual(@as(u64, 21), group);
                    return .{ .group = group, .node = if (self.return_wrong_owner) 101 else 102, .application = 7, .incarnation = incarnation, .configuration = 3, .generation = 14, .decision = 1014 };
                },
                103 => {
                    try std.testing.expectEqualStrings("http://third", endpoint);
                    try std.testing.expectEqual(@as(u64, 53), request.placement_version);
                    try std.testing.expectEqual(@as(u64, 22), group);
                    return .{ .group = group, .node = 103, .application = 8, .incarnation = incarnation, .configuration = 1, .generation = 10, .decision = 1010 };
                },
                else => return error.UnexpectedEndpoint,
            }
        }
    };
    var stores = [_]metadata.StoreRecord{
        .{ .store_id = 1, .node_id = 101, .api_url = "http://first" },
        .{ .store_id = 2, .node_id = 102, .api_url = "http://second" },
        .{ .store_id = 3, .node_id = 103, .api_url = "http://third" },
        .{ .store_id = 4, .node_id = 104, .api_url = "http://retiring" },
        .{ .store_id = 5, .node_id = 105, .api_url = "http://offline", .live = false },
        .{ .store_id = 6, .node_id = 109, .api_url = "http://wrong-node" },
    };
    const Intent = @FieldType(metadata.AdminSnapshot, "placement_intents");
    var placements = [_]std.meta.Elem(Intent){
        .{ .store_id = 4, .serving_state = .retiring, .record = .{ .group_id = 21, .replica_id = 104, .local_node_id = 104, .bootstrap_mode = .quepaxa_genesis, .metadata_version = 54 } },
        .{ .store_id = 5, .record = .{ .group_id = 21, .replica_id = 105, .local_node_id = 105, .bootstrap_mode = .quepaxa_genesis, .metadata_version = 55 } },
        .{ .store_id = 6, .record = .{ .group_id = 21, .replica_id = 106, .local_node_id = 106, .bootstrap_mode = .quepaxa_genesis, .metadata_version = 56 } },
        .{ .store_id = 1, .record = .{ .group_id = 21, .replica_id = 101, .local_node_id = 101, .bootstrap_mode = .quepaxa_genesis, .metadata_version = 51 } },
        .{ .store_id = 2, .record = .{ .group_id = 21, .replica_id = 102, .local_node_id = 102, .bootstrap_mode = .quepaxa_genesis, .metadata_version = 52 } },
        .{ .store_id = 3, .record = .{ .group_id = 22, .replica_id = 103, .local_node_id = 103, .bootstrap_mode = .quepaxa_genesis, .metadata_version = 53 } },
    };
    var snapshot: metadata.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 9, .metadata_incarnation = incarnation, .metrics = .{} },
        .tables = &.{},
        .ranges = &.{},
        .stores = &stores,
        .placement_intents = &placements,
        .split_transitions = &.{},
        .merge_transitions = &.{},
    };
    var resolver: Resolver = .{};
    const routes = try metadata.quepaxa_online_merge.resolveRoutes(alloc, &snapshot, 17, 21, 22, &resolver, .{});
    defer routes.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 3), resolver.attempts);
    try std.testing.expectEqualStrings("http://second", routes.donor_uri);
    try std.testing.expectEqualStrings("http://third", routes.receiver_uri);
    const donor_work = routes.donor_work.?;
    const receiver_work = routes.receiver_work.?;
    try std.testing.expectEqual(@as(u64, 52), donor_work.placement.placement_version);
    try std.testing.expectEqual(@as(u64, 53), receiver_work.placement.placement_version);
    try std.testing.expectEqual(@as(u64, 14), Resolver.Token.decode(donor_work.token).generation);
    try std.testing.expectEqual(@as(u64, 10), Resolver.Token.decode(receiver_work.token).generation);
    try std.testing.expectEqual(@as(usize, 2), routes.donor_replica_uris.len);
    try std.testing.expectEqualStrings("http://first", routes.donor_replica_uris[0]);
    try std.testing.expectEqualStrings("http://second", routes.donor_replica_uris[1]);

    resolver = .{ .return_wrong_owner = true };
    try std.testing.expectError(error.OnlineSourceScopeChanged, metadata.quepaxa_online_merge.resolveRoutes(alloc, &snapshot, 17, 21, 22, &resolver, .{}));
    try std.testing.expectEqual(@as(usize, 2), resolver.attempts);
    resolver = .{};
    snapshot.peer_view = true;
    try std.testing.expectError(error.MetadataSnapshotUnavailable, metadata.quepaxa_online_merge.resolveRoutes(alloc, &snapshot, 17, 21, 22, &resolver, .{}));
    try std.testing.expectEqual(@as(usize, 0), resolver.attempts);
}

test "QuePaxa HTTP online merge catalog mutations require the current worker and decoder quorum" {
    const fixture = @import("http_cluster.zig");
    const metadata = antfly.metadata;
    const catalog = metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const Adapter = metadata.quepaxa_online_merge.Adapter(Catalog);
    const routing: metadata.quepaxa_online_merge.Routing = .{ .custom = .{
        .ptr = undefined,
        .resolve = struct {
            fn unexpected(_: *anyopaque, _: std.mem.Allocator, _: u64, _: u64, _: ?u64, _: antfly.public_api.operation.RequestContext) anyerror!metadata.quepaxa_online_merge.Routes {
                return error.UnexpectedMergeRouting;
            }
        }.unexpected,
    } };
    const group = 41;
    const incarnation: metadata.MetadataClusterIncarnation = "11111111111111111111111111111111".*;
    const required = metadata.topology_protocol.quepaxa_online_merge_work_version;
    const Fixture = struct {
        fn apply(host: *Catalog, command: metadata.TransitionCommand) !void {
            const cut = try host.readCut();
            const receipt = try host.proposeAfter(cut, @as(u128, cut.index) + 1, command);
            _ = try host.waitForApplied(receipt);
        }

        fn advertise(peer: *fixture.Group, version: u16) void {
            peer.mutex.lockUncancelable(peer.io);
            defer peer.mutex.unlock(peer.io);
            peer.config.decoder_version = version;
        }
    };

    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, incarnation);
    defer cluster.deinit();
    for (&cluster.peers) |*peer| Fixture.advertise(peer, required);

    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const temp = arena.allocator();
    const path = try std.fmt.allocPrint(temp, ".zig-cache/tmp/{s}/online-merge-owner", .{cluster.dir.sub_path});
    const recovery = try std.fmt.allocPrint(temp, ".zig-cache/tmp/{s}/online-merge-survivor", .{cluster.dir.sub_path});
    var first_store = try MetadataStore.init(a, .{ .root_dir = path });
    defer first_store.deinit();
    var first = try Catalog.open(&cluster.peers[0], &first_store, .enroll);
    try first.activate();

    const record: metadata.MergeTransitionRecord = .{
        .transition_id = 601,
        .donor_group_id = 72,
        .receiver_group_id = 71,
        .allow_doc_identity_reassignment = true,
        .table_contract = .{
            .table_id = 7,
            .table_name = "docs",
            .schema_json = relational_row_schema,
            .indexes_json = "{}",
            .source_identity = .{ .shard_id = 72, .range_id = 72 },
            .target_identity = .{ .shard_id = 71, .range_id = 71 },
        },
    };
    try Fixture.apply(&first, .{ .upsert_table = .{ .table_id = 7, .name = "docs", .schema_json = relational_row_schema, .indexes_json = "{}", .desired_replica_count = 3 } });
    try Fixture.apply(&first, .{ .upsert_range = .{ .group_id = 71, .range_id = 71, .table_id = 7, .start_key = "doc:a", .end_key = "doc:m" } });
    try Fixture.apply(&first, .{ .upsert_range = .{ .group_id = 72, .range_id = 72, .table_id = 7, .start_key = "doc:m", .end_key = "doc:z" } });
    for (fixture.members) |node| {
        try Fixture.apply(&first, .{ .register_node = .{ .node_id = node, .role = "data" } });
        try Fixture.apply(&first, .{ .register_store = .{
            .node_id = node,
            .store_id = node + 100,
            .reporter_incarnation = node,
            .replica_root_incarnation = node + 200,
            .replica_root_public_key = @splat(@intCast(node)),
            .api_url = "http://data.local:10001",
            .raft_url = "http://data.local:10000",
            .role = "data",
            .live = true,
        } });
    }
    const before_placement_receipts = first.peer.log.indexedRequestCount();
    const original_work = try first.claimWork(0);
    try std.testing.expectEqual(null, try first.reconcileInitialPlacements(null, .quepaxa, .{ .metadata_work = original_work }));
    try std.testing.expectEqual(null, try first.reconcileInitialPlacements(null, .quepaxa, .{ .metadata_work = original_work }));
    try std.testing.expectEqual(before_placement_receipts, first.peer.log.indexedRequestCount());
    const donor = record.donor_group_id;
    try std.testing.expect((try first_store.quepaxaPlacementGenesis(temp, group, donor)) != null);
    const request: metadata.QuePaxaReplicaAdmissionRequest = .{
        .group_id = donor,
        .node_id = fixture.members[0],
        .store_id = fixture.members[0] + 100,
        .retained_merge = record.transition_id,
    };
    try std.testing.expectEqualStrings("null", try first_store.quepaxaReplicaAdmissionJson(temp, group, request));
    var public_request = request;
    public_request.retained_merge = null;
    try std.testing.expect(!std.mem.eql(u8, "null", try first_store.quepaxaReplicaAdmissionJson(temp, group, public_request)));
    try Fixture.apply(&first, .{ .upsert_merge_transition = record });

    const initial = metadata.TransitionCommand{ .admit_online_merge = .{
        .expected_record_digest = try metadata.storage.raft_apply_store.onlineMergeAdmissionDigest(temp, record),
        .work = original_work,
        .next = .{ .scope = .{
            .fence = .{
                .transition_id = 601,
                .owner_group_id = 72,
                .peer_group_id = 71,
                .role = .merge_source,
                .attempt = 1,
                .catalog_digest = @splat(1),
                .namespace = .{ .table_id = 7, .shard_id = 72, .range_id = 72 },
            },
            .receiver_namespace = .{ .table_id = 7, .shard_id = 71, .range_id = 71 },
            .consumer_epoch = 1,
            .copy_attempt = .{ .donor_term = 5, .sequence = 1 },
        } },
    } };
    var legacy = initial;
    legacy.admit_online_merge.work = null;
    legacy.admit_online_merge.lease = .{ .owner_node_id = 11, .expires_at_ms = 5000 };
    const legacy_bytes = try metadata.encodeTransitionCommand(temp, legacy);
    try std.testing.expect(std.mem.indexOf(u8, legacy_bytes, "\"work\"") == null);
    var decoded_legacy = (try metadata.decodeTransitionCommand(temp, legacy_bytes)).?;
    defer decoded_legacy.deinit(temp);
    try std.testing.expectEqualDeep(legacy, decoded_legacy);

    try std.testing.expectError(error.ApplicationDecoderUnavailable, first.publishWork(original_work, 3001, initial));
    Fixture.advertise(&cluster.peers[2], required - 1);
    try std.testing.expectError(error.ApplicationDecoderUnavailable, first.ensureOnlineMergeReady());
    Fixture.advertise(&cluster.peers[2], required);
    try first.ensureOnlineMergeReady();
    var first_adapter: Adapter = .{ .group = &first, .work = original_work, .routing = routing };
    const first_port = first_adapter.port();
    const stale = try first_port.vtable.admission(first_port.ptr, temp, record, .{});
    try Fixture.apply(&first, .{ .upsert_table = .{ .table_id = 8, .name = "unrelated", .schema_json = relational_row_schema } });
    try std.testing.expectError(error.PrefixChanged, first_port.vtable.admit(first_port.ptr, stale, initial.admit_online_merge.next, .{}));
    const queued = try first_port.vtable.admission(first_port.ptr, temp, record, .{});
    try first_port.vtable.admit(first_port.ptr, queued, initial.admit_online_merge.next, .{});
    const admitted = (try first_store.getMergeTransition(temp, group, record.transition_id)) orelse return error.MissingMergeTransition;
    try std.testing.expectEqualDeep(initial.admit_online_merge.next, admitted.online.?);

    cluster.stop(2);
    var survivor_store = try MetadataStore.init(a, .{ .root_dir = recovery });
    defer survivor_store.deinit();
    var survivor = try Catalog.open(&cluster.peers[1], &survivor_store, .enroll);
    const successor_work = try survivor.claimWork(original_work.generation);
    var next = admitted.online.?;
    next.phase = .publish;
    next.revision += 1;
    const update: metadata.TransitionCommand = .{ .compare_and_set_online_merge = .{
        .expected = admitted.online.?,
        .next = next,
        .expected_cancel = false,
        .work = original_work,
    } };
    const before = try survivor.readCut();
    try std.testing.expectError(error.NotLeader, survivor.publishWork(successor_work, 3002, update));
    try std.testing.expectEqualDeep(before, try survivor.readCut());

    // Explicitly submit the stale worker's encoded command to the ordered
    // log to exercise the apply-time check independently of catalog admission.
    const encoded = try metadata.encodeTransitionCommand(temp, update);
    const random: std.Random.IoSource = .{ .io = cluster.peers[1].io };
    const stale_index = try cluster.peers[1].submitAfter(before.index, 3003, encoded, random.interface(), 32);
    const after_stale = try survivor.readCut();
    try std.testing.expect(after_stale.index >= stale_index);
    const unchanged = (try survivor_store.getMergeTransition(temp, group, record.transition_id)).?;
    try std.testing.expectEqualDeep(admitted.online.?, unchanged.online.?);

    try std.testing.expectError(error.NotLeader, first_port.vtable.compare_and_set(first_port.ptr, admitted.online.?, next, false, null));
    var survivor_adapter: Adapter = .{ .group = &survivor, .work = successor_work, .routing = routing };
    const survivor_port = survivor_adapter.port();
    try std.testing.expect(try survivor_port.vtable.compare_and_set(survivor_port.ptr, admitted.online.?, next, false, null));
    try std.testing.expect(try survivor_port.vtable.compare_and_set(survivor_port.ptr, admitted.online.?, next, false, null));
    const published = (try survivor_store.getMergeTransition(temp, group, record.transition_id)).?;
    try std.testing.expectEqualDeep(next, published.online.?);

    var state = next;
    for ([_]@TypeOf(state.phase){ .snapshot, .tail, .freeze, .final_tail, .cutover, .release, .complete }) |phase| {
        var advanced = state;
        advanced.phase = phase;
        advanced.revision += 1;
        if (phase == .snapshot) {
            advanced.certificate = .{
                .cut = .{ .namespace = state.scope.fence.namespace, .applied_index = 10, .retained_start = 4 },
                .objects = 3,
                .content_bytes = 100,
                .schema_manifest_digest = @splat(1),
                .ordered_content_digest = @splat(2),
            };
            advanced.acknowledged = 4;
        }
        if (phase == .final_tail) {
            advanced.final_sequence = 4;
            advanced.final_applied_index = 20;
            advanced.final_cut_digest = @splat(3);
        }
        const bounds = if (phase == .release)
            metadata.storage.raft_apply_store.OnlineMergeCutoverBounds.fromRanges(.{ .start = "doc:a", .end = "doc:m" }, .{ .start = "doc:a", .end = "doc:z" })
        else
            null;
        try std.testing.expect(try survivor_port.vtable.compare_and_set(survivor_port.ptr, state, advanced, false, bounds));
        state = advanced;

        const response = try survivor_store.quepaxaReplicaAdmissionJson(temp, group, request);
        if (phase == .release) {
            try std.testing.expect((try survivor_store.getRange(temp, group, donor)) == null);
            try std.testing.expectEqual(fixture.members.len, (try survivor_store.listShardPlacementIntents(temp, group, donor)).len);
            try std.testing.expectEqualStrings("null", try survivor_store.quepaxaReplicaAdmissionJson(temp, group, public_request));
            const placement = (try std.json.parseFromSliceLeaky(?metadata.QuePaxaReplicaAdmission, temp, response, .{})).?;
            const retained = placement.retained_range.?;
            try std.testing.expectEqual(donor, placement.genesis.group_id);
            try std.testing.expectEqual(donor, retained.group_id);
            try std.testing.expectEqualStrings("doc:m", retained.start_key);
            try std.testing.expectEqualStrings("doc:z", retained.end_key.?);
            var wrong = request;
            wrong.retained_merge = record.transition_id + 1;
            try std.testing.expectEqualStrings("null", try survivor_store.quepaxaReplicaAdmissionJson(temp, group, wrong));

            const image = try survivor_store.snapshotBuilder().buildSnapshot(temp, group);
            const restored_path = try std.fmt.allocPrint(temp, ".zig-cache/tmp/{s}/online-merge-restored", .{cluster.dir.sub_path});
            var restored = try MetadataStore.init(a, .{ .root_dir = restored_path });
            defer restored.deinit();
            const cut = try survivor.readCut();
            try std.testing.expect(try restored.snapshotBuilder().installSnapshot(temp, group, cut.index, image));
            try std.testing.expectEqualStrings(response, try restored.quepaxaReplicaAdmissionJson(temp, group, request));
        } else {
            try std.testing.expectEqualStrings("null", response);
        }
    }
    try std.testing.expectEqual(@as(usize, 0), (try survivor_store.listShardPlacementIntents(temp, group, donor)).len);
    try std.testing.expectEqual(fixture.members.len, (try survivor_store.listShardPlacementIntents(temp, group, record.receiver_group_id)).len);
    var fenced_members: usize = 0;
    for (try survivor_store.listPlacementVersionFences(temp, group)) |fence| {
        if (fence.group_id == donor and fence.version > 0) fenced_members += 1;
    }
    try std.testing.expectEqual(fixture.members.len, fenced_members);
    var reconciler: metadata.quepaxa_online_merge.Reconciler = .{};
    defer reconciler.deinit(a);
    try std.testing.expectError(error.NotLeader, reconciler.step(&first, original_work, .{ .secret = "test-merge-service", .issuer = "antfly-test" }, false));
    try std.testing.expect(try reconciler.step(&survivor, successor_work, .{ .secret = "test-merge-service", .issuer = "antfly-test" }, false));
    try std.testing.expect((try survivor_store.getMergeTransition(temp, group, record.transition_id)) == null);
}

test "QuePaxa HTTP restore rebuilds a dequeued job after same-generation suspension" {
    const catalog = antfly.metadata.quepaxa_catalog;
    const Catalog = catalog.Group(@import("http_cluster.zig").Group);
    const restore = antfly.public_api.restore_jobs;
    const worker = antfly.metadata.quepaxa_restore_jobs;
    var cluster: Cluster = undefined;
    try cluster.initScoped(41, catalog.application_id, true, @import("http_cluster.zig").members, null, null, @splat('7'));
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const root = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/restore-dispatch", .{cluster.dir.sub_path});
    var store = try MetadataStore.init(a, .{ .root_dir = root });
    defer store.deinit();
    var mounted = try Catalog.open(&cluster.peers[0], &store, .enroll);
    try mounted.activate();
    const token = try mounted.claimWork(0);

    const Api = struct {
        jobs: restore.Store,
        preparations: usize = 0,
        fail: bool = false,

        pub fn prepareRestoreLeadership(self: *@This(), generation: u64) !void {
            if (self.fail) return error.MetadataSnapshotUnavailable;
            try self.jobs.prepareReplicatedLeadership(a, generation);
            self.preparations += 1;
        }
    };
    var api = Api{ .jobs = restore.Store.initWithIo(a, std.testing.io) };
    defer api.jobs.deinit();
    try api.jobs.attachReplicated(worker.Store(Catalog).persistence(&mounted));
    var dispatch: antfly.metadata.restore_dispatch.Dispatch = .{};
    try dispatch.prepare(&api, token);
    _ = try api.jobs.start(tmp, .{
        .scope = .cluster,
        .backup_id = "daily",
        .location = "s3://archive/daily",
        .connection = "archive-reader",
        .idempotency_namespace = "principal:admin:cluster",
        .idempotency_key = "resume",
    });
    const ids = try api.jobs.takePendingIds(tmp, 1);
    try std.testing.expectEqual(1, ids.len);
    const running = (try api.jobs.begin(tmp, ids[0])).?;
    const original = try std.json.parseFromSliceLeaky(restore.JobState, tmp, running, .{});
    try std.testing.expectEqual(.running, original.phase);
    try dispatch.prepare(&api, token);
    try std.testing.expectEqual(1, api.preparations);

    dispatch.suspendWork();
    try std.testing.expect(!dispatch.available());
    try std.testing.expect(!dispatch.current(token.generation));
    api.fail = true;
    try std.testing.expectError(error.MetadataSnapshotUnavailable, dispatch.prepare(&api, token));
    try std.testing.expect(!dispatch.available());
    try std.testing.expect(!dispatch.current(token.generation));
    api.fail = false;
    try dispatch.prepare(&api, try mounted.acquireWork());
    try std.testing.expect(dispatch.available());
    try std.testing.expectEqual(2, api.preparations);
    const recovered = try std.json.parseFromSliceLeaky(restore.JobState, tmp, (try api.jobs.load(tmp, ids[0])).?, .{});
    try std.testing.expectEqual(.queued, recovered.phase);
    try std.testing.expectEqual(original.attempt_id, recovered.attempt_id);
    try std.testing.expect(recovered.dispatch_sequence > original.dispatch_sequence);
}

test "QuePaxa HTTP catalog work publication fences a resumed owner after handoff" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const group = 41;
    const incarnation: antfly.metadata.MetadataClusterIncarnation = "11111111111111111111111111111111".*;
    var cluster: Cluster = undefined;
    try cluster.initScoped(group, catalog.application_id, true, fixture.members, null, null, incarnation);
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const first_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/catalog-first", .{cluster.dir.sub_path});
    const second_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/catalog-second", .{cluster.dir.sub_path});
    var first_store = try MetadataStore.init(a, .{ .root_dir = first_path });
    defer first_store.deinit();
    var second_store = try MetadataStore.init(a, .{ .root_dir = second_path });
    defer second_store.deinit();
    var first = try Catalog.open(&cluster.peers[0], &first_store, .enroll);
    var second = try Catalog.open(&cluster.peers[1], &second_store, .enroll);
    try first.activate();

    const command: antfly.metadata.TransitionCommand = .{ .upsert_table = .{ .table_id = 7, .name = "owned", .requires_statement_timeline = true } };
    try std.testing.expectError(error.NotLeader, first.acquireWork());
    var first_coordinator: catalog.WorkCoordinator = .{};
    var second_coordinator: catalog.WorkCoordinator = .{};
    try std.testing.expectEqual(null, try second_coordinator.step(&second, 0));
    const initial = (try first_coordinator.step(&first, 0)).?;
    try std.testing.expectEqualDeep(initial, (try first_coordinator.step(&first, 1)).?);
    try std.testing.expectEqual(null, try second_coordinator.step(&second, 1));
    try std.testing.expectEqualDeep(initial, try first.claimWork(0));
    try std.testing.expectEqualDeep(initial, try first.acquireWork());
    const RestoreJobs = antfly.metadata.quepaxa_restore_jobs.Store(Catalog);
    const guard = RestoreJobs.executionGuard(&first);
    try std.testing.expect(guard.is_current(guard.ptr, initial.generation));
    try std.testing.expectEqualDeep(initial, try guard.capture.?(guard.ptr, initial.generation, .{}));
    const first_jobs = RestoreJobs.persistence(&first);
    const second_jobs = RestoreJobs.persistence(&second);
    const key = "\x00\x00__api_restore_jobs__:000000000000002a";
    const queued = "{\"format_version\":6,\"job_id\":42,\"phase\":\"queued\"}";
    const running = "{\"format_version\":6,\"job_id\":42,\"phase\":\"running\"}";
    try std.testing.expectEqualStrings(queued, try first_jobs.create(tmp, key, queued, initial.generation));
    advertiseStatementDecoder(&cluster);
    const feed_table: antfly.metadata.TableRecord = .{ .table_id = 8, .name = "feed_source", .requires_statement_timeline = true };
    const table_receipt = try proposeFirstDocumentUpsert(&first, 2, feed_table);
    _ = try first.waitForApplied(table_receipt);
    const stored_table = (try first_store.getTable(tmp, group, feed_table.table_id)).?;
    try std.testing.expect(stored_table.awaitingStatementTimeline());
    const feed_binding = (try antfly.metadata.table_manager.cloneRoutingTable(tmp, stored_table)).routing_storage_binding.?;
    const routing = try antfly.metadata.quepaxa_catalog_http.catalogSource(&first).routingSource();
    var routing_cut = try routing.linearizableSnapshot(null);
    defer routing_cut.deinit();
    const routed_table = for (routing_cut.value.tables) |record| {
        if (record.table_id == feed_table.table_id) break record;
    } else return error.TestExpectedTableProjection;
    try std.testing.expectEqual(@as(?[32]u8, feed_binding), routed_table.routing_storage_binding);
    const feed_port = antfly.metadata.quepaxa_catalog_http.adminSource(&first).changefeeds.?;
    const feed_id: [16]u8 = @splat(9);
    const maintenance: antfly.public_api.operation.RequestContext = .{
        .principal = .{ .kind = .internal, .subject = "changefeed-maintenance" },
    };
    try feed_port.mutate(tmp, .{
        .id = feed_id,
        .authority = @splat(1),
        .owner = @splat(2),
        .authorization = @splat(3),
        .expected_revision = 0,
        .expected_epoch = 0,
        .mutation = .{ .create = .{
            .id = feed_id,
            .now = 10,
            .expires_at = 20,
            .definition = .{
                .owner = @splat(2),
                .authorization = @splat(3),
                .tables = &.{.{ .table_id = stored_table.table_id, .binding = feed_binding, .policy_revision = 1, .contract = .native_document }},
            },
        } },
    }, maintenance);
    const enrolling = try feed_port.read(tmp, feed_id, maintenance);
    const before_handoff = try second.readCut();
    const before_handoff_receipts = second.peer.log.indexedRequestCount();
    const successor = try second.claimWork(initial.generation);
    try std.testing.expectEqual(before_handoff.index + 1, successor.generation);
    try std.testing.expectEqual(before_handoff_receipts, second.peer.log.indexedRequestCount());
    const expiry = antfly.metadata.quepaxa_catalog_http;
    var control_state: expiry.TestDriver.ControlState = .{};
    try std.testing.expectError(error.NotLeader, expiry.maintenanceHost(&first, null).execute(.changefeed_expiry, &control_state, initial));
    try std.testing.expectEqualStrings(enrolling, try feed_port.read(tmp, feed_id, maintenance));
    try expiry.maintenanceHost(&second, null).execute(.changefeed_expiry, &control_state, successor);
    try std.testing.expectEqual(null, control_state.expiry_after);
    const expired = try std.json.parseFromSlice(struct {
        state: struct { phase: []const u8, reset_reason: []const u8 },
    }, tmp, try feed_port.read(tmp, feed_id, maintenance), .{ .ignore_unknown_fields = true });
    defer expired.deinit();
    try std.testing.expectEqualStrings("reset_required", expired.value.state.phase);
    try std.testing.expectEqualStrings("lease_expired", expired.value.state.reset_reason);
    try std.testing.expectError(error.NotLeader, first.publishWork(initial, 1, command));
    try std.testing.expectError(error.NotLeader, second.publishWork(initial, 1, command));
    try std.testing.expectError(error.NotLeader, first.applyObservedWork(initial, before_handoff, command));
    const source_seal: antfly.metadata.TransitionCommand = .{ .seal_native_root_producer_cohort = .{
        .table_id = stored_table.table_id,
        .table_binding = feed_binding,
    } };
    const source_cut = try second.readWorkCut(successor);
    try std.testing.expectError(error.NotLeader, second.proposeAfter(source_cut, 9, source_seal));
    try std.testing.expectError(error.NotLeader, first.applyObservedWork(initial, before_handoff, source_seal));
    try std.testing.expectError(error.NotLeader, first_jobs.put(key, running, initial.generation));
    try std.testing.expectError(error.NotLeader, second_jobs.put(key, running, initial.generation));
    const recovered = try second_jobs.load(tmp);
    try std.testing.expectEqual(1, recovered.len);
    try std.testing.expectEqualStrings(key, recovered[0].key);
    try std.testing.expectEqualStrings(queued, recovered[0].value);
    try std.testing.expectEqualStrings(queued, try second_jobs.create(tmp, key, running, successor.generation));
    try second_jobs.put(key, running, successor.generation);
    const handback = try first.claimWork(successor.generation);
    // Publication and planning must reject a queued assignment even
    // after the same node has regained authority.
    var relation_gc = false;
    const handback_cut = try first.readCut();
    try std.testing.expectError(error.NotLeader, first.reconcileRelations(&relation_gc, 1, .{ .metadata_work = initial }));
    try std.testing.expectError(error.NotLeader, first.reconcileInitialPlacements(null, .quepaxa, .{ .metadata_work = initial }));
    try std.testing.expectEqualDeep(handback_cut, try first.readCut());
    try std.testing.expect(!guard.is_current(guard.ptr, initial.generation));
    try std.testing.expectError(error.NotLeader, guard.capture.?(guard.ptr, initial.generation, .{}));
    try std.testing.expectEqualDeep(handback, try guard.capture.?(guard.ptr, handback.generation, .{}));
    try std.testing.expectEqual(initial.node, handback.node);
    try std.testing.expect(initial.generation < successor.generation and successor.generation < handback.generation);
    try std.testing.expectError(error.CatalogOwnerChanged, first.claimWork(0));
    try std.testing.expectError(error.NotLeader, first.publishWork(initial, 1, command));
    try std.testing.expectError(error.NotLeader, first_jobs.delete(key, initial.generation));
    try std.testing.expectEqualStrings(running, (try first_jobs.get(tmp, key)).?);
    try std.testing.expectEqual(null, try first_store.getTable(tmp, group, 7));
    try std.testing.expectError(error.ReservedCatalogOwner, first.propose(1, .{ .compare_and_set_job_state = .{
        .key = "quepaxa/catalog-owner-v1",
        .expected_hash = "",
        .value = "invalid",
    } }));
    const receipt = try first.publishWork(handback, 1, command);
    try std.testing.expectEqual(receipt.index, (try second.waitForApplied(receipt)).applied_index);
    const published = (try second_store.getTable(tmp, group, 7)) orelse return error.MissingTable;
    try std.testing.expectEqualStrings("owned", published.name);

    const observed_command: antfly.metadata.TransitionCommand = .{ .upsert_table = .{ .table_id = 9, .name = "observed_work", .requires_statement_timeline = true } };
    const work_cut = try first.readWorkCut(handback);
    const request_count = first.peer.log.indexedRequestCount();
    try first.applyObservedWork(handback, work_cut, observed_command);
    try std.testing.expectEqual(request_count, first.peer.log.indexedRequestCount());
    try std.testing.expectError(error.PrefixChanged, first.applyObservedWork(handback, work_cut, observed_command));
    try std.testing.expectEqual(work_cut.index + 1, (try second.readCut()).index);
    const observed = (try second_store.getTable(tmp, group, 9)) orelse return error.MissingTable;
    try std.testing.expectEqualStrings("observed_work", observed.name);

    cluster.stop(0);
    cluster.stop(1);
    try cluster.recover(1);
    var recovered_catalog = try Catalog.open(&cluster.peers[1], &second_store, .recover);
    const recovered_jobs = RestoreJobs.persistence(&recovered_catalog);
    const grace = catalog.WorkCoordinator.takeover_delay_ns;
    try std.testing.expectEqual(null, try second_coordinator.step(&recovered_catalog, 2));
    try std.testing.expectEqual(null, try second_coordinator.step(&recovered_catalog, 2 + grace - 1));
    const recovered_owner = (try second_coordinator.step(&recovered_catalog, 2 + grace)).?;
    try std.testing.expectEqual(recovered_catalog.peer.log.config.node, recovered_owner.node);
    try std.testing.expect(recovered_owner.generation > handback.generation);
    try std.testing.expectError(error.NotLeader, recovered_catalog.publishWork(handback, 2, command));
    const recovered_observed = (try second_store.getTable(tmp, group, 9)) orelse return error.MissingTable;
    try std.testing.expectEqualStrings("observed_work", recovered_observed.name);
    try std.testing.expectEqualStrings(running, (try recovered_jobs.get(tmp, key)).?);
    const stale_digest: [32]u8 = @splat(0);
    try std.testing.expect(!try recovered_jobs.deleteMatching(key, &stale_digest, recovered_owner.generation));
    const digest = antfly.metadata.job_state.digest(running);
    try std.testing.expect(try recovered_jobs.deleteMatching(key, &digest, recovered_owner.generation));
    try std.testing.expectEqual(null, try recovered_jobs.get(tmp, key));
    cluster.stop(2);
    try std.testing.expectError(error.QuorumUnavailable, second_coordinator.step(&recovered_catalog, 2 + 2 * grace));
}

test "QuePaxa HTTP catalog voter requires its enrolled projection before mounting" {
    const catalog = antfly.metadata.quepaxa_catalog;
    const Wal = antfly.wal.WAL;
    const Log = @import("quepaxa").ReplicaLog(1, Wal);
    const transport = antfly.raft.transport;
    const Peer = antfly.quepaxa.Peer(Log);
    const Voter = catalog.Voter(Peer);
    const Router = antfly.quepaxa.Router(@import("quepaxa").wire);
    const io = std.testing.io;
    const group = 41;
    const cfg: Log.Config = .{
        .group = group,
        .node = 11,
        .members = .{11},
        .epoch = 1,
        .ordered_membership = true,
        .application = catalog.application_id,
        .incarnation = "11111111111111111111111111111111".*,
    };
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const wal_path = try std.fmt.allocPrintSentinel(tmp, ".zig-cache/tmp/{s}/replica/wal", .{dir.sub_path}, 0);
    const projection = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/replica/metadata", .{dir.sub_path});
    const crossed = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/crossed", .{dir.sub_path});
    var http = transport.StdHttpExecutor.init(a, .{ .request_timeout_ms = 2000 });
    defer http.deinit();
    var router: Router = .{ .alloc = a, .io = io };
    defer router.deinit();
    try std.testing.expectError(error.MissingReplicaLog, Voter.openDirectory(io, dir.dir, "replica", cfg, .recover));
    try dir.dir.writeFile(io, .{ .sub_path = "invalid", .data = "not a directory" });
    try dir.dir.createDir(io, "target", .default_dir);
    try dir.dir.symLink(io, "target", "alias", .{ .is_directory = true });
    for ([_]Voter.Genesis.Mode{ .provision, .recover }) |mode| {
        try std.testing.expectError(error.InvalidReplicaEnrollment, Voter.openDirectory(io, dir.dir, "invalid", cfg, mode));
        try std.testing.expectError(error.InvalidReplicaEnrollment, Voter.openDirectory(io, dir.dir, "alias", cfg, mode));
    }

    const table: antfly.metadata.TableRecord = .{ .table_id = 7, .name = "durable", .requires_statement_timeline = true };
    var receipt: catalog.CommittedReceipt = undefined;
    for ([_]Voter.Genesis.Mode{ .provision, .recover }) |mode| {
        var genesis = try Voter.openDirectory(io, dir.dir, "replica", cfg, mode);
        defer genesis.deinit();
        try std.testing.expectError(error.ReplicaAlreadyOpen, Voter.openDirectory(io, dir.dir, "replica", cfg, .recover));
        var journal = try Wal.open(wal_path.ptr, .{ .backend = .lsm });
        defer journal.close();
        var log = try genesis.openLog(a, &journal);
        defer log.deinit();
        const peer_cfg: Peer.Config = .{ .key = @splat(71), .decoder_version = antfly.metadata.topology_protocol.statement_version, .max_frame_bytes = 1 << 20, .request_timeout_ms = 2000 };
        var voter: Voter = undefined;
        if (mode == .recover) {
            var other = try MetadataStore.init(a, .{ .root_dir = crossed });
            defer other.deinit();
            try std.testing.expectError(error.MissingMetadataCheckpoint, voter.init(a, &genesis, &log, &other, http.executor(), peer_cfg));
        }
        var store = try MetadataStore.init(a, .{ .root_dir = projection });
        defer store.deinit();
        try voter.init(a, &genesis, &log, &store, http.executor(), peer_cfg);
        const registration = try voter.mount(&genesis, &router);
        defer registration.unmount() catch unreachable;
        try std.testing.expect(!genesis.pending);
        // No other quorum can serve if this sole voter drains. A failed
        // attempt must clear its mark, including after a cold reopen.
        try std.testing.expectError(error.ApplicationDecoderUnavailable, voter.peer.checkMaintenanceQuorum());
        for (0..2) |_| try std.testing.expectError(error.ApplicationDecoderUnavailable, voter.peer.beginMaintenanceDrain());
        if (mode == .provision) {
            try voter.catalog.activate();
            receipt = try proposeFirstDocumentUpsert(&voter.catalog, 1, table);
            try std.testing.expectEqual(null, try store.getTable(tmp, group, 7));
        } else {
            try std.testing.expectEqual(receipt.index, (try voter.catalog.waitForApplied(receipt)).applied_index);
            const row = (try store.getTable(tmp, group, 7)) orelse return error.MissingTable;
            try std.testing.expectEqualStrings("durable", row.name);
            try std.testing.expect(row.awaitingStatementTimeline());
        }
    }
}

test "QuePaxa HTTP hosted catalog shares peer listeners through restart" {
    const fixture = @import("http_cluster.zig");
    const hosted = antfly.metadata.quepaxa_catalog_host;
    const Host = hosted.Host(3);
    const catalog_group = 42;
    const io = std.testing.io;
    var cluster: Cluster = undefined;
    try cluster.init(41);
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const PeerAddress = struct { node_id: u64, raft_url: []const u8 };
    var addresses: [3]PeerAddress = undefined;
    var roots: [3][]const u8 = undefined;
    for (fixture.members, 0..) |node, i| {
        addresses[i] = .{ .node_id = node, .raft_url = try cluster.listeners[i].baseUri(tmp) };
        roots[i] = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/hosted-catalog-{d}", .{ cluster.dir.sub_path, node });
    }
    const key: [32]u8 = @splat(72);
    var profile: hosted.Profile = .{ .group = catalog_group, .incarnation = @splat('2'), .mode = .provision };
    var hosts: [3]?*Host = @splat(null);
    defer for (hosts) |item| if (item) |host| host.deinit();
    for (&hosts, 0..) |*item, i| {
        item.* = try Host.openOnRouter(a, io, profile, addresses[i].node_id, &addresses, roots[i], key, null, &cluster.routers[i]);
    }
    try hosts[0].?.activate();
    const source = &hosts[0].?.voter.catalog;
    const token = try source.claimWork(0);
    // The object table has no owner installation. Its admission must stay
    // stable while the hosted document table waits for its first timeline.
    try source.applyObservedWork(token, null, .{ .apply_table_topology = .{ .create = .{
        .expected_transition_generation = 0,
        .table = .{ .table_id = 8, .name = "hosted-object", .storage = .{ .engine = .object }, .min_ranges = 0, .desired_replica_count = 0 },
        .ranges = &.{},
    } } });
    const create: antfly.metadata.TransitionCommand = .{ .apply_table_topology = .{ .create = .{
        .expected_transition_generation = 0,
        .table = .{ .table_id = 7, .name = "hosted", .min_ranges = 1, .requires_statement_timeline = true },
        .ranges = &.{.{ .group_id = 301, .range_id = 301, .table_id = 7, .start_key = "" }},
    } } };
    // The first proposal enrolls all three voters and advances the prefix.
    // Repeat the ownership check before committing the actual CREATE.
    try std.testing.expectError(error.PrefixChanged, source.publishWork(token, 1, create));
    const receipt = try source.publishWork(token, 1, create);
    hosts[0].?.deinit();
    hosts[0] = null;

    const survivor = hosts[1].?;
    const httpx = @import("httpx");
    var routing = antfly.metadata.http_server.MetadataHttpServer.init(a, .{}, antfly.metadata.quepaxa_catalog_http.adminSource(&survivor.voter.catalog));
    var server = httpx.Server.initWithConfig(a, io, .{ .host = "127.0.0.1", .port = 0, .borrow_http_runtime_io = true, .h1_disconnect_cancellation = .disabled });
    defer server.deinit();
    try routing.registerAuthoritativeRoutingReads(&server);
    try routing.registerTableLifecycleMutations(&server);
    var listener = httpx.ListenerTask.init(&server);
    try listener.start();
    defer {
        listener.requestStop();
        listener.join() catch unreachable;
    }
    const uri = try std.fmt.allocPrint(tmp, "http://{f}", .{server.boundAddress() orelse return error.AddressNotAvailable});
    var executor = antfly.raft.transport.StdHttpExecutor.init(a, .{ .request_timeout_ms = 5000 });
    defer executor.deinit();
    var client = antfly.metadata.http_client.MetadataHttpClient.init(a, executor.executor());
    try std.testing.expect(survivor.log.committed < receipt.index);
    var route = try client.fetchLinearizableTableRoutingSnapshot(uri, "hosted", null);
    defer route.deinit();
    try std.testing.expectEqual(catalog_group, route.value.metadata_group_id);
    try std.testing.expectEqualDeep(@as(?[32]u8, profile.incarnation), route.value.metadata_incarnation);
    try std.testing.expectEqual(1, route.value.tables.len);
    try std.testing.expectEqual(1, route.value.ranges.len);
    try std.testing.expectEqualStrings("hosted", route.value.tables[0].name);
    try std.testing.expectEqual(301, route.value.ranges[0].group_id);
    var all = try client.fetchLinearizableRoutingSnapshot(uri, null);
    defer all.deinit();
    try std.testing.expectEqualDeep(route.value.change_token, all.value.change_token);
    var cursor = try client.fetchRoutingToken(uri, null);
    defer cursor.deinit();
    try std.testing.expectEqualDeep(route.value.change_token, cursor.value);
    try std.testing.expect(route.value.tables[0].awaitingStatementTimeline());
    var pending = try client.fetchDecisionAdmission(uri, .{ .table_id = 7, .table_name = "hosted" }, null);
    defer pending.deinit();
    try std.testing.expect(!pending.value.stable);
    try std.testing.expectEqual(cursor.value.revision, pending.value.catalog_revision);
    const control = (try survivor.store.getTable(tmp, catalog_group, 8)) orelse return error.MissingTable;
    try std.testing.expectEqual(.object, control.storage.engine);
    var admission = try client.fetchDecisionAdmission(uri, .{ .table_id = control.table_id, .table_name = control.name }, null);
    defer admission.deinit();
    try std.testing.expect(admission.value.stable);
    try std.testing.expectEqual(cursor.value.revision, admission.value.catalog_revision);
    const range = route.value.ranges[0];
    const manager = antfly.metadata.table_manager;
    var ready = try client.fetchOwnerReadiness(uri, .{ .table_id = 7, .owners = &.{.{
        .group_id = range.group_id,
        .shard_id = manager.rangeDocIdentityShardId(range),
        .range_id = manager.rangeDocIdentityRangeId(range),
    }} }, null);
    defer ready.deinit();
    try std.testing.expectEqual(.ready, ready.value.status);
    try std.testing.expectEqual(receipt.index, (try survivor.voter.catalog.waitForApplied(receipt)).applied_index);
    const row = (try survivor.store.getTable(tmp, catalog_group, 7)) orelse return error.MissingTable;
    try std.testing.expectEqualStrings("hosted", row.name);
    var rng = std.Random.DefaultPrng.init(333);
    try std.testing.expectEqual(1, try cluster.peers[0].submit(1, "unrelated group still serves", rng.random(), 64));

    hosts[2].?.deinit();
    hosts[2] = null;
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, client.fetchRoutingToken(uri, null));
    profile.mode = .recover;
    const root = try std.Io.Dir.cwd().openDir(io, roots[0], .{});
    defer root.close(io);
    try std.Io.Dir.rename(root, "wal", root, "offline", io);
    try std.testing.expectError(error.MissingReplicaLog, Host.openOnRouter(a, io, profile, addresses[0].node_id, &addresses, roots[0], key, null, &cluster.routers[0]));
    try std.testing.expectError(error.FileNotFound, root.access(io, "wal", .{}));
    try std.Io.Dir.rename(root, "offline", root, "wal", io);
    hosts[0] = try Host.openOnRouter(a, io, profile, addresses[0].node_id, &addresses, roots[0], key, null, &cluster.routers[0]);
    try std.testing.expectEqual(receipt.index, (try hosts[0].?.voter.catalog.waitForApplied(receipt)).applied_index);
    try std.testing.expectEqualDeep(token, try hosts[0].?.voter.catalog.acquireWork());

    const name = "through-http";
    const definition = "{\"num_shards\":2}";
    try client.createTable(uri, name, definition);
    var first = try client.fetchLinearizableTableRoutingSnapshot(uri, name, null);
    defer first.deinit();
    try std.testing.expectEqual(1, first.value.tables.len);
    try std.testing.expect(first.value.tables[0].awaitingStatementTimeline());
    try std.testing.expectEqual(2, first.value.ranges.len);
    // Remove a derived row while leaving its version marker and authoritative
    // record intact. The HTTP mutation must repair the index before admission.
    if (comptime @hasField(@TypeOf(survivor.store), "store")) {
        const name_key = try std.fmt.allocPrint(tmp, "\x00\x00__metadata_derived__:table_name:{d}:{d}:{s}", .{ catalog_group, name.len, name });
        var txn = try survivor.store.store.beginWriteTxn();
        errdefer txn.abort();
        try txn.delete(name_key);
        try txn.commit();
        try std.testing.expectError(error.InvalidDerivedCatalogIndex, survivor.store.captureTableDropProjection(a, catalog_group, name));
    }
    var dropped = try client.dropTableExact(uri, name);
    defer dropped.deinit(a);
    try std.testing.expectEqual(first.value.tables[0].table_id, dropped.table_id);
    var absent = try client.fetchLinearizableTableRoutingSnapshot(uri, name, null);
    defer absent.deinit();
    try std.testing.expectEqual(0, absent.value.tables.len);
    try std.testing.expectEqual(0, absent.value.ranges.len);
    try std.testing.expectError(error.TableNotFound, client.dropTableExact(uri, name));
    try client.createTable(uri, name, definition);
    var recreated = try client.fetchLinearizableTableRoutingSnapshot(uri, name, null);
    defer recreated.deinit();
    try std.testing.expectEqual(1, recreated.value.tables.len);
    try std.testing.expect(recreated.value.tables[0].awaitingStatementTimeline());
    try std.testing.expectEqual(2, recreated.value.ranges.len);
    for (first.value.ranges) |prior| for (recreated.value.ranges) |current| {
        try std.testing.expect(prior.group_id != current.group_id);
    };

    // A compacted voter must also fail before the WAL backend can recreate
    // a missing journal. Restore the original files and recover the same table.
    hosts[0].?.deinit();
    hosts[0] = null;
    profile.compact_after_entries = 1;
    hosts[0] = try Host.openOnRouter(a, io, profile, addresses[0].node_id, &addresses, roots[0], key, null, &cluster.routers[0]);
    const selected = try (hosts[0].?.snapshot_dir orelse return error.MissingCatalogSnapshot).openDir(io, ".", .{});
    defer selected.close(io);
    hosts[0].?.deinit();
    hosts[0] = null;
    profile.compact_after_entries = null;
    try std.Io.Dir.rename(selected, "wal", selected, "offline", io);
    try std.testing.expectError(error.FileNotFound, Host.openOnRouter(a, io, profile, addresses[0].node_id, &addresses, roots[0], key, null, &cluster.routers[0]));
    try std.testing.expectError(error.FileNotFound, selected.access(io, "wal", .{}));
    try std.Io.Dir.rename(selected, "offline", selected, "wal", io);
    hosts[0] = try Host.openOnRouter(a, io, profile, addresses[0].node_id, &addresses, roots[0], key, null, &cluster.routers[0]);
    const restored = (try hosts[0].?.store.getTable(tmp, catalog_group, 7)) orelse return error.MissingTable;
    try std.testing.expectEqualStrings("hosted", restored.name);
}

test "QuePaxa HTTP catalog runtime serves signed requests with an exclusive engine root" {
    try checkSigned(.rolling_upgrade);
}

test "QuePaxa HTTP paired store enrollment and signed boot survive proposer loss" {
    try checkSigned(.paired_root);
}

test "QuePaxa HTTP catalog keeps serving after selector staging runs out of space" {
    try checkSigned(.selector_failure);
}

const SelectorFault = antfly.quepaxa.testing.SelectorFault;

// Paired enrollment durably raises the decoder floor beyond the versions
// under test in the rolling upgrade. Use fresh roots for each history.
const SignedHistory = enum { rolling_upgrade, paired_root, selector_failure };

fn checkSigned(history: SignedHistory) !void {
    // Stripped test binaries omit the error return trace.
    var phase: []const u8 = "bootstrap";
    runSigned(history, &phase) catch |err| {
        std.debug.print("signed catalog history={s} phase={s} err={s}\n", .{ @tagName(history), phase, @errorName(err) });
        return err;
    };
}

fn runSigned(history: SignedHistory, phase: *[]const u8) !void {
    const runtime = antfly.metadata.quepaxa_catalog_runtime;
    const Server = runtime.Server(3);
    var fault_table: std.Io.VTable = undefined;
    const injected = if (history == .selector_failure) SelectorFault.wrap(std.testing.io, &fault_table) else std.testing.io;
    const host_module = antfly.metadata.quepaxa_catalog_host;
    const group = 42;
    const io = std.testing.io;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const root = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}", .{dir.sub_path});
    const peers = [_]struct { node_id: u64, raft_url: []const u8 }{
        .{ .node_id = 11, .raft_url = "http://127.0.0.1:1" },
        .{ .node_id = 12, .raft_url = "http://127.0.0.1:1" },
        .{ .node_id = 13, .raft_url = "http://127.0.0.1:1" },
    };
    const credentials: runtime.ServiceAuth = .{
        .primary = .{ .secret = "catalog-test-signing-secret-32-bytes", .issuer = "metadata-node" },
        .setting_authority_secret = "catalog-test-separate-setting-secret",
        .setting_authority_issuer = "metadata-setting-authority",
    };
    const key: [32]u8 = @splat(89);
    const profile: host_module.Profile = .{ .group = group, .incarnation = @splat('3'), .mode = .provision };
    var roots: [3][]const u8 = undefined;
    var locks: [3]?runtime.MetadataRootLock = @splat(null);
    var hosts: [3]?*Server.Host = @splat(null);
    var servers: [3]?*Server = @splat(null);
    const shutdown = antfly.common.runtime_lifecycle.ShutdownDeadline;
    defer for (locks) |lock| if (lock) |file| file.close(io);
    defer for (hosts) |maybe_host| if (maybe_host) |host| host.deinit();
    defer for (servers) |maybe_server| if (maybe_server) |server| server.deinit(shutdown.afterMilliseconds(5000));
    for (peers, 0..) |peer, i| {
        roots[i] = try std.fmt.allocPrint(tmp, "{s}/catalog-{d}", .{ root, peer.node_id });
        locks[i] = try runtime.lockMetadataRoot(a, io, roots[i], .quepaxa);
        try std.testing.expectError(error.MetadataRootAlreadyOpen, runtime.lockMetadataRoot(a, io, roots[i], .raft));
        hosts[i] = try Server.Host.open(a, if (i == 0) injected else io, profile, peer.node_id, &peers, roots[i], key, null);
        const local: Server.Address = .{ .host = "127.0.0.1", .port = 0 };
        servers[i] = try Server.start(a, io, hosts[i].?, local, local, credentials, .control_only);
    }
    try dir.dir.symLink(io, "catalog-11", "catalog-alias", .{ .is_directory = true });
    const alias = try std.fmt.allocPrint(tmp, "{s}/catalog-alias", .{root});
    try std.testing.expectError(error.MetadataRootAlreadyOpen, runtime.lockMetadataRoot(a, io, alias, .raft));
    for (hosts) |maybe_host| {
        const host = maybe_host.?;
        for (peers, servers) |peer, server| {
            try host.resolver.upsert(group, peer.node_id, &.{.{ .protocol = .http, .address = server.?.peer_listener.base_uri }});
        }
    }
    const leader_uri = try servers[0].?.baseUri(tmp);
    const follower_uri = try servers[1].?.baseUri(tmp);
    var transport = antfly.raft.transport.StdHttpExecutor.init(a, .{ .request_timeout_ms = 5000 });
    defer transport.deinit();
    {
        const peer = &servers[0].?.peer_listener;
        // Both routes may project the same partition recovery command inline.
        const admin_stack = servers[0].?.http_server.config.handler_thread_stack_size;
        try std.testing.expectEqual(admin_stack, peer.server.config.handler_thread_stack_size);
        if (@import("builtin").mode == .debug) try std.testing.expect(admin_stack >= 32 * 1024 * 1024);
        try std.testing.expectEqual(@as(u32, 32), peer.stats().max_connections);
        var socket = try @import("httpx").Socket.connect(peer.server.boundAddress().?, io);
        defer socket.close();
        try socket.setRecvTimeout(5000);
        const maximum = hosts[0].?.voter.catalog.peer.config.max_frame_bytes;
        try std.testing.expectEqual(maximum, hosts[0].?.http.cfg.max_response_bytes);
        const headers = try std.fmt.allocPrint(tmp, "POST /quepaxa/v1/peer HTTP/1.1\r\nHost: localhost\r\nContent-Length: {d}\r\nConnection: close\r\n\r\n", .{maximum + 1});
        const before = peer.requestCount();
        try socket.sendAll(headers);
        const expected = "HTTP/1.1 413 ";
        var prefix: [expected.len]u8 = undefined;
        var received: usize = 0;
        while (received < prefix.len) {
            const count = try socket.recv(prefix[received..]);
            if (count == 0) return error.UnexpectedEndOfResponse;
            received += count;
        }
        try std.testing.expectEqualStrings(expected, &prefix);
        try std.testing.expectEqual(before, peer.requestCount());
    }
    phase.* = "activation";
    const ready_uri = try std.fmt.allocPrint(tmp, "{s}/readyz", .{leader_uri});
    var starting = try transport.executor().execute(a, .{ .method = .GET, .uri = ready_uri });
    defer starting.deinit(a);
    try std.testing.expectEqual(503, starting.status);
    try servers[0].?.activate();
    var ready = try transport.executor().execute(a, .{ .method = .GET, .uri = ready_uri });
    defer ready.deinit(a);
    try std.testing.expectEqual(200, ready.status);
    const ddl_uri = try std.fmt.allocPrint(tmp, "{s}/internal/v1/tables/signed", .{leader_uri});
    var unsigned = try transport.executor().execute(a, .{ .method = .POST, .uri = ddl_uri, .body = "{}", .content_type = "application/json" });
    defer unsigned.deinit(a);
    try std.testing.expectEqual(403, unsigned.status);
    var client = antfly.metadata.http_client.MetadataHttpClient.init(a, transport.executor());
    _ = client.withInternalServiceAuth(credentials.primary.secret, credentials.primary.issuer);
    for ([_][]const u8{ leader_uri, follower_uri }) |uri| {
        const hint = try client.fetchMutationTopologyWithBudget(uri, .{ .deadline_ns = antfly.platform_time.monotonicNs() + 5 * std.time.ns_per_s });
        try std.testing.expectEqual(group, hint.metadata_group_id);
        try std.testing.expect(hint.preferred(false));
        try std.testing.expect(!hint.preferred(true));
        try std.testing.expectEqualStrings("absent", hint.metadata_raft_role);
    }
    const head = try client.fetchHeadWithBudget(leader_uri, null);
    try std.testing.expectEqual(group, head.metadata_group_id);
    try std.testing.expectEqualDeep(@as(?[32]u8, profile.incarnation), head.metadata_incarnation);
    {
        var publication = try client.accessPgPublication(follower_uri, .{
            .group = group,
            .incarnation = profile.incarnation,
            .database = @splat(19),
            .name = "absent",
        }, .{});
        defer publication.deinit();
        try std.testing.expect(publication.value.record == null);
    }
    var absent = try client.fetchLinearizableTableRoutingSnapshot(leader_uri, "signed", null);
    defer absent.deinit();
    try std.testing.expectEqual(0, absent.value.tables.len);
    const wire = antfly.metadata.topology_protocol;
    const enrollment_floor = if (history == .rolling_upgrade) wire.privacy_version else wire.split_vector_bootstrap_version;
    if (history != .selector_failure) {
        phase.* = "store decoder enrollment";
        // Negotiate the store floor before the first document CREATE.
        // Statement enrollment independently requires every current voter.
        const voter = hosts[0].?.voter.catalog.peer;
        const current = voter.config.decoder_version;
        if (history == .rolling_upgrade) CatalogProbe.decoder(voter, antfly.metadata.quepaxa_catalog.restore_activation_decoder_version - 1);
        defer if (history == .rolling_upgrade) CatalogProbe.decoder(voter, current);
        try std.testing.expectEqual(enrollment_floor, try client.storeRootActivatedVersion(leader_uri));
        try std.testing.expect(try client.storeRootSigningReadiness(leader_uri));
        try std.testing.expect(try client.schemaReaderReadiness(leader_uri));
    }
    phase.* = "signed document CREATE";
    try client.createTable(leader_uri, "signed", "{}");
    phase.* = "selector staging";
    if (history == .selector_failure) {
        const host = hosts[0].?;
        const cut = try host.voter.catalog.readBarrier();
        for (hosts[1..]) |other| try std.testing.expectEqual(cut, try other.?.voter.catalog.readBarrier());
        for ([_]SelectorFault.Failure{ error.NoSpaceLeft, error.DiskQuota }) |failure| {
            SelectorFault.arm(.selector, failure);
            defer SelectorFault.disarm();
            try std.testing.expectError(failure, host.compactLiveCatalog(roots[0], key, 1));
            try std.testing.expect(SelectorFault.fired());
            try std.testing.expect(!host.log.store.poisoned);
            try std.testing.expect(host.snapshot_dir == null);
            // A failed retry must not consume more space with every attempt.
            const root_dir = try host.genesis.dir.openDir(io, ".", .{ .iterate = true });
            defer root_dir.close(io);
            var entries = root_dir.iterate();
            while (try entries.next(io)) |entry| {
                try std.testing.expect(!std.mem.startsWith(u8, entry.name, "quepaxa-wal-"));
                try std.testing.expect(!std.mem.eql(u8, entry.name, "quepaxa-voter-wal.v1"));
            }
        }
        try client.createTable(leader_uri, "after-full", "{}");
        const next = try host.voter.catalog.readBarrier();
        try std.testing.expect(next > cut);
        for (hosts[1..]) |other| try std.testing.expectEqual(next, try other.?.voter.catalog.readBarrier());
        try std.testing.expect(try host.compactLiveCatalog(roots[0], key, 1));
        try std.testing.expect(host.snapshot_dir != null);
        var route = try client.fetchLinearizableTableRoutingSnapshot(leader_uri, "after-full", null);
        defer route.deinit();
        try std.testing.expectEqual(1, route.value.tables.len);
        return;
    }
    phase.* = "enrichment";
    try client.putArtifactEnrichment(leader_uri, "signed", "turns",
        \\{"name":"turns","kind":"group","source":{"group_by":"thread","order_by":"ordinal","segment_by":"turn","field":"text","max_bytes":8192,"max_members":16}}
    );
    try client.deleteArtifactEnrichment(follower_uri, "signed", "turns");
    try std.testing.expectError(error.EnrichmentNotFound, client.deleteArtifactEnrichment(leader_uri, "signed", "turns"));
    try std.testing.expectError(error.SourceBindingConflict, client.captureSourceScope(leader_uri, .{
        .version = 1,
        .query = .{
            .metadata_group_id = group,
            .metadata_incarnation = profile.incarnation,
            .actor_table_id = 999,
            .source_id = @splat(1),
            .minimum_applied_index = 1,
        },
    }, .{}));
    const root_seed: [32]u8 = @splat(7);
    const root_pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(root_seed);
    var registration: antfly.metadata.table_manager.StoreRecord = .{
        .store_id = 99,
        .node_id = 99,
        .reporter_incarnation = 8,
        .replica_root_incarnation = 17,
        .native_generation_restore_version = if (history == .paired_root) antfly.metadata.table_manager.native_sql_binding_pq_version else 0,
        .replica_root_public_key = root_pair.public_key.toBytes(),
        .api_url = "http://data.local:8080",
        .failure_domain = "rack-1",
    };
    try client.upsertNode(leader_uri, try std.json.Stringify.valueAlloc(tmp, registration, .{}));
    const catalog = &hosts[0].?.voter.catalog;
    var conflict = registration;
    conflict.replica_root_public_key[0] ^= 1;
    const boot_assignment = try catalog.claimWork(0);
    const before_conflict = try catalog.readCut();
    try std.testing.expectError(error.InvalidNodeRegistrationRequest, client.upsertNode(leader_uri, try std.json.Stringify.valueAlloc(tmp, conflict, .{})));
    try std.testing.expectEqual(before_conflict.index, (try catalog.readCut()).index);
    const shutdown_node = try catalog.propose(101, .{ .request_node_shutdown = .{ .node_id = 99 } });
    _ = try catalog.waitForApplied(shutdown_node);
    registration.reporter_incarnation += 1;
    try client.upsertNode(leader_uri, try std.json.Stringify.valueAlloc(tmp, registration, .{}));
    const CatalogCall = @typeInfo(@TypeOf(antfly.metadata.http_client.MetadataHttpClient.readSystemCatalog)).@"fn".param_types[2].?;
    const Enrollment = @FieldType(CatalogCall, "store_root_enroll");
    const legacy_enrollment = try Enrollment.sign(.{
        .metadata_incarnation = profile.incarnation,
        .node_id = registration.node_id,
        .store_id = registration.store_id,
        .root_incarnation = registration.replica_root_incarnation,
        .public_key = root_pair.public_key.toBytes(),
    }, root_seed);
    const proofs = antfly.metadata.consensus_proof_fixture;
    const physical_root: proofs.State = .{
        .root_incarnation = registration.replica_root_incarnation,
        .seed = root_seed,
        .public_key = root_pair.public_key.toBytes(),
    };
    const root_pq = try proofs.signer(physical_root);
    const upgrade = try proofs.enrollment(tmp, profile.incarnation, registration.node_id, registration.store_id, physical_root, true);
    const enrollment = try std.json.parseFromSliceLeaky(Enrollment, tmp, upgrade, .{});
    const SignedPage = @FieldType(CatalogCall, "fk_initial_retirement_signed_page");
    phase.* = "store enrollment";
    const signed_retirement_page = try SignedPage.sign(enrollment.identity, registration.reporter_incarnation, .{
        .store_id = registration.store_id,
        .root_incarnation = registration.replica_root_incarnation,
        .limit = 1,
    }, &physical_root, group, &root_pq);
    // A completed decoder upgrade is not an enrollment. Conversely, a paired
    // signature cannot authorize a read until the membership is ready.
    const before_probe = try catalog.readCut();
    const refusal = if (history == .rolling_upgrade) error.TableTopologyProtocolUpgradeRequired else error.StoreRootEnrollmentChanged;
    try std.testing.expectError(refusal, client.retirementPage(follower_uri, signed_retirement_page, 5000));
    try std.testing.expectEqualDeep(before_probe, try catalog.readCut());
    _ = client.withSettingAuthority(credentials.setting_authority_secret, credentials.setting_authority_issuer);
    const before_enrollment = try catalog.readCut();
    try std.testing.expectError(error.InvalidStoreRootEnrollment, client.forwardSystemCatalog(leader_uri, .{ .store_root_enroll = legacy_enrollment }, .{
        .remaining_ms = 5000,
        .forwards_remaining = 0,
        .campaign_allowed = false,
    }, true));
    try std.testing.expectEqualDeep(before_enrollment, try catalog.readCut());
    if (history == .paired_root) {
        const upgraded = try client.forwardSystemCatalog(leader_uri, .{ .store_root_enroll = enrollment }, .{
            .remaining_ms = 5000,
            .forwards_remaining = 0,
            .campaign_allowed = false,
        }, true);
        a.free(upgraded);
        // Enrollment advances the registration floor beyond the initial
        // split-vector probe when all voters support lifetime evidence.
        try std.testing.expectEqual(wire.native_fk_lifetime_version, try client.storeRootActivatedVersion(leader_uri));
        // Once the proof decoder is active, an unenrolled root still has no
        // authority even when it supplies both signatures.
        var other_store = enrollment.identity;
        other_store.store_id += 1;
        var store_page = signed_retirement_page.page;
        store_page.store_id = other_store.store_id;
        const wrong_store = try SignedPage.sign(other_store, registration.reporter_incarnation, store_page, &physical_root, group, &root_pq);
        try std.testing.expectError(error.StoreRootEnrollmentChanged, client.retirementPage(follower_uri, wrong_store, 5000));
        var other_root = physical_root;
        other_root.root_incarnation += 1;
        var other_identity = enrollment.identity;
        other_identity.root_incarnation = other_root.root_incarnation;
        var other_page = signed_retirement_page.page;
        other_page.root_incarnation = other_root.root_incarnation;
        const unregistered = try SignedPage.sign(other_identity, registration.reporter_incarnation, other_page, &other_root, group, &try proofs.signer(other_root));
        try std.testing.expectError(error.StoreRootEnrollmentChanged, client.retirementPage(follower_uri, unregistered, 5000));
        {
            const budget: antfly.public_api.raft_mutation_forwarding.Context = .{
                .remaining_ms = 5000,
                .forwards_remaining = 0,
                .campaign_allowed = false,
            };
            // These hosts have no runtime scheduler. Drive its normal publication
            // path before admitting DDL under the upgraded proof floor.
            var prefer_gc = false;
            for (0..64) |_| {
                _ = catalog.reconcileRelations(&prefer_gc, antfly.platform_time.monotonicNs(), .{ .metadata_work = boot_assignment }) catch |err| switch (err) {
                    error.CatalogPublicationProofPending => continue,
                    else => return err,
                };
                if ((try catalog.store.relationReconciliationWork(group)).published_coverage == .constraint_names) break;
            } else return error.RelationCatalogPublicationPending;
            const memory_name = "memory_catalog_test";
            const created = try client.forwardSystemCatalog(leader_uri, .{ .native_memory_create = .{
                .mutation = .{ .action = .create, .kind = .table, .name = memory_name },
                .create_table_json = "{\"num_shards\":1}",
            } }, budget, true);
            defer a.free(created);
            const table = (try catalog.store.resolveSystemCatalogIdentity(tmp, group, .{ .table = memory_name })) orelse return error.TableNotFound;
            defer table.deinit(tmp);
            try std.testing.expectEqual(.memory, table.native_service.?);
            var drop: CatalogCall = .{ .native_memory_drop = .{
                .prepare = true,
                .request = .{ .mutation = .{ .action = .drop, .kind = .table, .name = memory_name, .expected_resource_id = table.table_id + 1 } },
            } };
            try std.testing.expectError(error.CatalogGenerationChanged, client.readSystemCatalog(follower_uri, drop, 5000, null));
            drop.native_memory_drop.request.mutation.expected_resource_id = table.table_id;
            const prepared_drop = try client.readSystemCatalog(follower_uri, drop, 5000, null);
            defer prepared_drop.deinit(a);
            try std.testing.expectEqualStrings("null", prepared_drop.body);
            drop.native_memory_drop.prepare = false;
            const dropped = try client.forwardSystemCatalog(leader_uri, drop, budget, true);
            defer a.free(dropped);
            drop.native_memory_drop.prepare = true;
            try std.testing.expectError(error.CatalogNotFound, client.readSystemCatalog(follower_uri, drop, 5000, null));
        }
        {
            // A current, enrolled reporter still cannot acknowledge work the
            // catalog never issued. Check the exact rejection and unchanged cut.
            const Ack = @FieldType(CatalogCall, "fk_initial_retirement_ack");
            const SignedReceipt = @FieldType(Ack, "signed");
            const Receipt = @FieldType(SignedReceipt, "receipt");
            const receipt = try Receipt.fromUnlinkedIntent(.{
                .phase = .unlinked,
                .ticket = .{
                    .metadata_incarnation = profile.incarnation,
                    .cancel_revision = 1,
                    .replica = .{
                        .plan_id = @splat(1),
                        .plan_digest = @splat(2),
                        .child_table_id = 701,
                        .group_id = 700,
                        .range_id = 700,
                        .node_id = registration.node_id,
                        .store_id = registration.store_id,
                        .store_incarnation = registration.reporter_incarnation,
                        .store_root_incarnation = registration.replica_root_incarnation,
                        .replica_id = 1,
                        .root_generation = 1,
                        .canceled = true,
                    },
                },
            }, registration.reporter_incarnation);
            const ack: CatalogCall = .{ .fk_initial_retirement_ack = .{ .signed = try SignedReceipt.signHybrid(physical_root, &root_pq, receipt) } };
            const before_ack = try catalog.readCut();
            var rejected = try antfly.public_api.internal_service_auth.executeRequest(a, transport.executor(), .{
                .method = .POST,
                .uri = try std.fmt.allocPrint(tmp, "{s}/internal/v1/system-catalog", .{follower_uri}),
                .headers = &.{
                    .{ .name = "X-Antfly-Raft-Mutation-Remaining-Ms", .value = "5000" },
                    .{ .name = "X-Antfly-Raft-Mutation-Forwards-Remaining", .value = "0" },
                    .{ .name = "X-Antfly-Raft-Mutation-Campaign-Allowed", .value = "false" },
                },
                .body = try std.json.Stringify.valueAlloc(tmp, ack, .{}),
                .content_type = "application/json",
            }, credentials.primary);
            defer rejected.deinit(a);
            try std.testing.expectEqual(409, rejected.status);
            try std.testing.expectEqualStrings("InitialFkRetirementPublicationChanged", rejected.body);
            try std.testing.expectEqualDeep(before_ack, try catalog.readCut());
        }
    }
    const report_receipt_count = catalog.peer.log.indexedRequestCount();
    phase.* = "store reports";
    const before_reports = try catalog.readCut();
    var group_facts = [_]antfly.metadata.table_manager.GroupStatusReport{.{ .group_id = 700, .raft_term = 1 }};
    var report: antfly.metadata.table_manager.StoreStatusReport = .{
        .store_id = registration.store_id,
        .reporter_incarnation = registration.reporter_incarnation,
        .status_generation = 1,
        .health_class = "healthy",
        .group_statuses = &group_facts,
    };
    const full = try std.json.Stringify.valueAlloc(tmp, .{ .sequence = 1, .report = report }, .{});
    const base = try client.reportNodeUpdate(leader_uri, registration.store_id, full);
    const full_cut = try catalog.readCut();
    try std.testing.expectEqualDeep(base, try client.reportNodeUpdate(follower_uri, registration.store_id, full));
    try std.testing.expectEqual(full_cut.index, (try catalog.readCut()).index);

    group_facts[0].raft_term = 2;
    report.status_generation = 2;
    const patch = try std.json.Stringify.valueAlloc(tmp, .{ .sequence = 2, .base = base, .report = report }, .{});
    const patched = try client.reportNodeUpdate(follower_uri, registration.store_id, patch);
    const patch_cut = try catalog.readCut();
    try std.testing.expectError(error.StoreReportBaseMismatch, client.reportNodeUpdate(leader_uri, registration.store_id, full));
    var old = report;
    old.reporter_incarnation -= 1;
    const stale = try std.json.Stringify.valueAlloc(tmp, .{ .sequence = 3, .report = old }, .{});
    try std.testing.expectError(error.StoreReportBaseMismatch, client.reportNodeUpdate(leader_uri, registration.store_id, stale));
    try std.testing.expectEqual(patch_cut.index, (try catalog.readCut()).index);
    const parent_decision: CatalogCall = .{ .fk_generation_publication_decision = .{
        .plan_id = @as([16]u8, @splat(3)),
        .parent_table_id = @as(u64, 71),
        .parent_group_id = @as(u64, 72),
        .child_table_id = @as(u64, 73),
        .child_table_name = "child",
        .action = .stage,
    } };
    _ = client.withSettingAuthority("wrong-catalog-test-setting-secret", credentials.setting_authority_issuer);
    try std.testing.expectError(error.Forbidden, client.readSystemCatalog(follower_uri, parent_decision, 5000, null));
    try std.testing.expectError(error.Forbidden, client.readSystemCatalog(follower_uri, managed_read_requests[0], 5000, null));
    _ = client.withSettingAuthority(credentials.setting_authority_secret, credentials.setting_authority_issuer);
    try std.testing.expectError(error.GenerationPublicationNotFound, client.readSystemCatalog(follower_uri, parent_decision, 5000, null));
    for (managed_read_requests ++ native_route_requests) |query| {
        var observation = try client.readSystemCatalog(follower_uri, query, 5000, null);
        defer observation.deinit(a);
        try std.testing.expectEqualStrings("null", observation.body);
    }
    var basis = try client.readSystemCatalog(follower_uri, .{ .store_report_basis = registration.store_id }, 5000, null);
    defer basis.deinit(a);
    var parsed_basis = try std.json.parseFromSlice(struct { cursor: @TypeOf(patched) }, tmp, basis.body, .{ .ignore_unknown_fields = true });
    defer parsed_basis.deinit();
    try std.testing.expectEqualDeep(patched, parsed_basis.value.cursor);

    group_facts[0].raft_term = 3;
    report.status_generation = 3;
    const chunk_bytes = try std.json.Stringify.valueAlloc(tmp, report, .{});
    var chunk_digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(chunk_bytes, &chunk_digest, .{});
    var chain = std.crypto.hash.sha2.Sha256.init(.{});
    chain.update(&@as([32]u8, @splat(0)));
    chain.update(&chunk_digest);
    var replacement = patched;
    replacement.sequence = 3;
    replacement.digest = chain.finalResult();
    var baseline: struct {
        action: []const u8,
        cursor: @TypeOf(replacement),
        chunk_count: u32,
        total_bytes: usize,
        report: @TypeOf(report),
    } = .{
        .action = "prepare",
        .cursor = replacement,
        .chunk_count = 1,
        .total_bytes = chunk_bytes.len,
        .report = report,
    };
    baseline.report.group_statuses = &.{};
    var progress = try client.reportNodeBaseline(leader_uri, registration.store_id, try std.json.Stringify.valueAlloc(tmp, baseline, .{}));
    try std.testing.expect(!progress.activated);
    baseline.action = "chunk";
    baseline.report = report;
    progress = try client.reportNodeBaseline(follower_uri, registration.store_id, try std.json.Stringify.valueAlloc(tmp, baseline, .{}));
    try std.testing.expectEqual(1, progress.next_chunk);
    baseline.action = "activate";
    baseline.report.group_statuses = &.{};
    const activate = try std.json.Stringify.valueAlloc(tmp, baseline, .{});
    progress = try client.reportNodeBaseline(leader_uri, registration.store_id, activate);
    try std.testing.expect(progress.activated);
    try std.testing.expectEqualDeep(replacement, progress.cursor);
    const baseline_cut = try catalog.readCut();
    try std.testing.expectEqual(before_reports.index + 5, baseline_cut.index);
    try std.testing.expectEqual(report_receipt_count, catalog.peer.log.indexedRequestCount());
    try std.testing.expectEqualDeep(progress, try client.reportNodeBaseline(follower_uri, registration.store_id, activate));
    try std.testing.expectEqualDeep(baseline_cut, try catalog.readCut());
    // Closing the serving process must free a retained transfer even if its
    // client disappeared before releasing the token.
    var retained = try antfly.public_api.internal_service_auth.executeRequest(a, transport.executor(), .{
        .method = .POST,
        .uri = try std.fmt.allocPrint(tmp, "{s}/internal/v1/snapshots/read", .{leader_uri}),
        .body = "{\"control\":true}",
        .content_type = "application/json",
    }, credentials.primary);
    defer retained.deinit(a);
    try std.testing.expectEqual(200, retained.status);
    try std.testing.expect(retained.header("X-Antfly-Snapshot-Token") != null);
    const registration_cut = try catalog.readCut();
    servers[0].?.deinit(shutdown.afterMilliseconds(5000));
    servers[0] = null;
    hosts[0].?.deinit();
    hosts[0] = null;
    locks[0].?.close(io);
    locks[0] = null;
    try std.testing.expectError(error.QuePaxaCatalogRoot, runtime.lockMetadataRoot(a, io, roots[0], .raft));
    try std.testing.expectError(error.QuePaxaCatalogRoot, runtime.lockMetadataRoot(a, io, alias, .raft));
    phase.* = "survivor capabilities";
    const capabilities = try client.fetchCapabilities(follower_uri, null);
    try std.testing.expect(capabilities.supportsCatalogRouting(antfly.metadata_api.catalog_routing_protocol_current));
    if (history == .paired_root) {
        try std.testing.expectEqual(wire.native_fk_lifetime_version, try client.storeRootActivatedVersion(follower_uri));
        try std.testing.expectEqual(registration_cut.index, (try hosts[1].?.voter.catalog.readCut()).index);
        var downgraded = signed_retirement_page;
        downgraded.mldsa87 = null;
        try std.testing.expectError(error.Forbidden, client.retirementPage(follower_uri, downgraded, 5000));
        const retirement_page = try client.retirementPage(follower_uri, signed_retirement_page, 5000);
        defer retirement_page.deinit(a);
        try std.testing.expectEqualDeep(profile.incarnation, retirement_page.metadata_incarnation);
        const retirement_work = try std.json.parseFromSliceLeaky(struct {
            items: []const std.json.Value,
            next_key: ?[]const u8 = null,
            ack_pq_key_id: [32]u8,
        }, tmp, retirement_page.body, .{});
        try std.testing.expectEqualDeep(root_pq.key_id, retirement_work.ack_pq_key_id);
        try std.testing.expectEqual(0, retirement_work.items.len);
        const boot_peer = try servers[2].?.baseUri(tmp);
        const boot_budget: antfly.public_api.raft_mutation_forwarding.Context = .{ .remaining_ms = 5000, .forwards_remaining = 2, .campaign_allowed = false };
        // An enrolled store can claim a native boot through the regular signed
        // catalog transport. Read back the durable claim on the other survivor.
        const boot_driver = antfly.metadata.quepaxa_catalog_http.TestDriver;
        const instance: [16]u8 = @splat(83);
        var boot_claim = try (boot_driver.relationBootWire.Request{
            .metadata_group_id = group,
            .identity = enrollment.identity,
            .reporter_incarnation = registration.reporter_incarnation,
            .native_instance = instance,
            .command = .{ .claim = .{ .node_id = registration.node_id, .instance = instance, .expected_generation = 0, .expected_instance = null } },
        }).sign(physical_root);
        try boot_claim.countersignBoot(&root_pq);
        const submit_boot: CatalogCall = .{ .sql_relation_boot_submit = try std.json.Stringify.valueAlloc(tmp, boot_claim, .{}) };
        const claimed = try client.forwardSystemCatalog(follower_uri, submit_boot, boot_budget, true);
        defer a.free(claimed);
        const observed_boot = try client.readSystemCatalog(boot_peer, .{ .sql_relation_boot_read = boot_claim.observationQuery() }, 5000, null);
        defer observed_boot.deinit(a);
        try std.testing.expectEqualStrings(claimed, observed_boot.body);
        const boot_observation = try std.json.parseFromSliceLeaky(boot_driver.relationBoot.Observation, tmp, observed_boot.body, .{});
        try std.testing.expectEqual(1, (try boot_claim.requireApplied(boot_observation)).generation);
        const retried_boot = try client.forwardSystemCatalog(boot_peer, submit_boot, boot_budget, true);
        defer a.free(retried_boot);
        try std.testing.expectEqualStrings(claimed, retried_boot);
        const lifetimes = try client.readSystemCatalog(boot_peer, .{
            .sql_relation_lifetime_page = .{ .selection = .{ .node = registration.node_id } },
        }, 5000, null);
        defer lifetimes.deinit(a);
        const lifetime_page = try std.json.parseFromSliceLeaky(struct { entries: []const std.json.Value, next: ?u64 }, tmp, lifetimes.body, .{});
        try std.testing.expectEqual(0, lifetime_page.entries.len);
        try std.testing.expectEqual(null, lifetime_page.next);

        return;
    }
    var catalog_snapshot = try client.readSystemCatalog(follower_uri, .snapshot, 5000, null);
    defer catalog_snapshot.deinit(a);
    const catalog_state = try std.json.parseFromSliceLeaky(std.json.Value, tmp, catalog_snapshot.body, .{});
    try std.testing.expect(catalog_state.object.get("resources").? == .array);
    var observed_route = try client.fetchTableRoutingSnapshot(follower_uri, "signed", null);
    defer observed_route.deinit();
    try std.testing.expectEqual(1, observed_route.value.tables.len);
    var compatibility = try client.fetchSnapshot(follower_uri);
    defer compatibility.deinit();
    try std.testing.expectEqual(1, compatibility.value.tables.len);
    phase.* = "survivor routing";
    var privacy_binding = try client.fetchPrivacyPolicyBinding(follower_uri, "signed", null);
    defer privacy_binding.deinit();
    try std.testing.expectEqualDeep(@as(?[32]u8, profile.incarnation), privacy_binding.value.metadata_incarnation);
    var projected = try client.fetchLinearizableTableRoutingSnapshot(follower_uri, "signed", null);
    defer projected.deinit();
    try std.testing.expectEqual(1, projected.value.tables.len);
    try std.testing.expect(projected.value.tables[0].awaitingStatementTimeline());
    var admin = try client.fetchPagedSnapshot(follower_uri, true, false, null);
    defer admin.deinit();
    try std.testing.expectEqual(1, admin.value.tables.len);
    try std.testing.expectEqual(1, admin.value.ranges.len);
    try std.testing.expectEqual(projected.value.tables[0].table_id, admin.value.tables[0].table_id);
    try std.testing.expectEqual(group, admin.value.status.metadata_group_id);
    const table_manager = antfly.metadata.table_manager;
    const selected_range = admin.value.ranges[0];
    var selected_owner: [1]antfly.metadata_api.OwnerReadinessRequest.Owner = .{.{
        .group_id = selected_range.group_id,
        .shard_id = table_manager.rangeDocIdentityShardId(selected_range),
        .range_id = table_manager.rangeDocIdentityRangeId(selected_range),
    }};
    const selected = antfly.metadata_api.OwnerReadinessRequest{
        .table_id = admin.value.tables[0].table_id,
        .owners = &selected_owner,
    };
    var owner_readiness = try client.fetchOwnerReadiness(follower_uri, selected, null);
    defer owner_readiness.deinit();
    try std.testing.expectEqual(.ready, owner_readiness.value.status);
    try std.testing.expectEqual(group, owner_readiness.value.metadata_group_id);
    try std.testing.expectEqualDeep(@as(?[32]u8, profile.incarnation), owner_readiness.value.metadata_incarnation);

    selected_owner[0].range_id ^= 1;
    var changed = try client.fetchOwnerReadiness(follower_uri, selected, null);
    defer changed.deinit();
    try std.testing.expectEqual(.topology_changed, changed.value.status);
    try std.testing.expectEqual(group, changed.value.metadata_group_id);
    try std.testing.expectEqualDeep(@as(?[32]u8, profile.incarnation), changed.value.metadata_incarnation);
    try std.testing.expectEqualDeep(@as(?[32]u8, profile.incarnation), admin.value.status.metadata_incarnation);
    try std.testing.expect(admin.value.status.metadata_epoch >= registration_cut.index);
    const recovered_head = try client.fetchLinearizableHead(follower_uri);
    try std.testing.expectEqualDeep(admin.value.status.metadata_incarnation, recovered_head.metadata_incarnation);
    try std.testing.expectEqual(1, admin.value.nodes.len);
    try std.testing.expectEqual(1, admin.value.stores.len);
    try std.testing.expectEqual(99, admin.value.nodes[0].node_id);
    try std.testing.expectEqual(99, admin.value.stores[0].node_id);
    try std.testing.expectEqualStrings("draining", admin.value.nodes[0].lifecycle);
    try std.testing.expect(admin.value.stores[0].drain_requested);
    try std.testing.expect(antfly.metadata.table_manager.storeRegistrationVisible(admin.value.stores, registration));
    // Group 700 has a durable report but no catalog route. Control reads
    // retain the registered store and omit its unrelated report. A diagnostic
    // read at the same voter still returns the report in full.
    try std.testing.expect(selected_range.group_id != group_facts[0].group_id);
    try std.testing.expectEqual(0, admin.value.stores[0].group_statuses.len);
    try std.testing.expectEqual(0, admin.value.stores[0].runtime_statuses.len);
    var diagnostic = try client.fetchPagedSnapshot(follower_uri, false, false, null);
    defer diagnostic.deinit();
    try std.testing.expectEqual(1, diagnostic.value.stores.len);
    try std.testing.expectEqual(1, diagnostic.value.stores[0].group_statuses.len);
    try std.testing.expectEqual(700, diagnostic.value.stores[0].group_statuses[0].group_id);
    try std.testing.expectEqual(3, diagnostic.value.stores[0].group_statuses[0].raft_term);
    try std.testing.expectEqualDeep(@as(?@TypeOf(replacement), replacement), try hosts[1].?.voter.catalog.store.reportCursor(group, registration.store_id));
    group_facts[0].raft_term = 4;
    try client.reportNodeHeartbeat(follower_uri, try std.json.Stringify.valueAlloc(tmp, report, .{}));
    const refreshed = (try hosts[1].?.voter.catalog.store.readStoreGroupFacts(a, group, registration.store_id)).?;
    defer antfly.metadata.table_manager.freeStore(a, refreshed);
    try std.testing.expectEqual(4, refreshed.group_statuses[0].raft_term);
    phase.* = "store readiness on a surviving quorum";
    const readiness_cut = try hosts[1].?.voter.catalog.readCut();
    // The voter that limited store enrollment is offline. Its approval for privacy
    // survives, but the majority cannot approve a higher enrollment.
    for (0..2) |_| {
        try std.testing.expectEqual(enrollment_floor, try client.storeRootActivatedVersion(follower_uri));
        try std.testing.expectEqual(readiness_cut.index, (try hosts[1].?.voter.catalog.readCut()).index);
    }
    var drop = try client.forwardTableDropMutationExact(follower_uri, "signed", .{
        .remaining_ms = 5000,
        .forwards_remaining = 2,
        .campaign_allowed = false,
    });
    defer drop.deinit(a);
    try std.testing.expectEqual(projected.value.tables[0].table_id, drop.table_id);

    phase.* = "initial placement";
    try client.createTable(follower_uri, "placed", "{}");
    const survivor = &hosts[1].?.voter.catalog;
    const survivor_assignment = try survivor.claimWork(boot_assignment.generation);
    for ([_]u64{ 100, 101, 102 }) |id| {
        const candidate: antfly.metadata.table_manager.StoreRecord = .{
            .store_id = id,
            .node_id = id,
            .reporter_incarnation = id,
            .replica_root_incarnation = id + 100,
            .replica_root_public_key = @splat(@intCast(id)),
            .role = "data",
            .raft_url = try std.fmt.allocPrint(tmp, "http://data.local:{d}", .{2000 + id}),
            .api_url = try std.fmt.allocPrint(tmp, "http://data.local:{d}", .{3000 + id}),
        };
        try client.upsertNode(follower_uri, try std.json.Stringify.valueAlloc(tmp, candidate, .{}));
        if (id == 101) {
            // The first round may publish the existing bounded FK-directory
            // backfill before considering an initial voter set.
            if ((try survivor.reconcileInitialPlacements(null, .quepaxa, .{ .metadata_work = survivor_assignment })) == null)
                try std.testing.expect((try survivor.reconcileInitialPlacements(null, .quepaxa, .{ .metadata_work = survivor_assignment })) != null);
            try std.testing.expect((try survivor.store.relationReconciliationWork(group)).foreign_key_backfill == null);
            var unplaced = try client.fetchLinearizableSnapshot(follower_uri, null);
            defer unplaced.deinit();
            try std.testing.expectEqual(0, unplaced.value.placement_intents.len);
        }
    }
    const before_placement = try survivor.readCut();
    try std.testing.expectEqual(null, try survivor.reconcileInitialPlacements(null, .quepaxa, .{ .metadata_work = survivor_assignment }));
    const after_placement = try survivor.readCut();
    try std.testing.expectEqual(before_placement.index + 1, after_placement.index);
    const peer_uri = try servers[2].?.baseUri(tmp);
    var placed = try client.fetchLinearizableSnapshot(peer_uri, null);
    defer placed.deinit();
    try std.testing.expectEqual(1, placed.value.ranges.len);
    try std.testing.expectEqual(3, placed.value.placement_intents.len);
    const shard = placed.value.ranges[0].group_id;
    const plan_query = .{ .group = shard, .predecessor_epoch = @as(u64, 1) };
    var ungranted_plan = try antfly.public_api.internal_service_auth.executeRequest(a, transport.executor(), .{
        .method = .POST,
        .uri = try std.fmt.allocPrint(tmp, "{s}/internal/v1/system-catalog", .{peer_uri}),
        .body = try std.json.Stringify.valueAlloc(tmp, .{ .quepaxa_successor_plan = plan_query }, .{}),
        .content_type = "application/json",
    }, credentials.primary);
    defer ungranted_plan.deinit(a);
    try std.testing.expectEqual(403, ungranted_plan.status);
    var no_plan = try client.readSystemCatalog(peer_uri, .{ .quepaxa_successor_plan = .{ .group = shard, .predecessor_epoch = 1 } }, 5000, null);
    defer no_plan.deinit(a);
    try std.testing.expectEqualStrings("null", no_plan.body);
    var admission_response = try client.readSystemCatalog(peer_uri, .{ .quepaxa_replica_admission = .{ .group_id = shard, .node_id = 100, .store_id = 100 } }, 5000, null);
    defer admission_response.deinit(a);
    var admission = try std.json.parseFromSlice(antfly.metadata.QuePaxaReplicaAdmission, a, admission_response.body, .{});
    defer admission.deinit();
    const genesis = admission.value.genesis;
    try std.testing.expect(genesis.matchesPlacement(admission.value.intent));
    try std.testing.expectEqual(100, admission.value.intent.record.local_node_id);
    try std.testing.expectEqual(placed.value.tables[0].table_id, genesis.table_id);
    try std.testing.expectEqual(3, genesis.members.len);
    for (genesis.members) |member| {
        try std.testing.expectEqual(member.node_id, member.store_id);
        try std.testing.expectEqual(@as(u128, member.node_id + 100), member.root_incarnation);
        try std.testing.expectEqual(@as([32]u8, @splat(@intCast(member.node_id))), member.root_public_key);
    }
    var publication = try client.readSystemCatalog(peer_uri, .{ .policy_publication_status = placed.value.tables[0].table_id }, 5000, null);
    defer publication.deinit(a);
    try std.testing.expectEqualStrings("null", publication.body);
    for (placed.value.placement_intents) |intent| {
        try std.testing.expect(genesis.matchesPlacement(intent));
        try std.testing.expectError(error.WrongReplicaConsensus, antfly.raft.catalog.runtimeBootstrapFromRecord(a, intent.record));
        try std.testing.expectEqual(placed.value.ranges[0].group_id, intent.record.group_id);
        try std.testing.expectEqual(1, intent.record.metadata_version);
        try std.testing.expectEqual(3, intent.peer_node_ids.len);
        for ([_]u64{ 100, 101, 102 }) |id| {
            try std.testing.expect(std.mem.indexOfScalar(u64, intent.peer_node_ids, id) != null);
        }
    }
    try std.testing.expectError(error.NotLeader, hosts[2].?.voter.catalog.reconcileInitialPlacements(null, .quepaxa, .{ .metadata_work = survivor_assignment }));
    try std.testing.expectEqual(after_placement.index, (try survivor.reconcileInitialPlacements(null, .quepaxa, .{ .metadata_work = survivor_assignment })).?);
    try std.testing.expectEqual(after_placement.index, (try survivor.readCut()).index);

    // Removing the last visible intent must not make an old shard eligible
    // for empty bootstrap. Its durable placement versions still exist.
    for (placed.value.placement_intents, 0..) |intent, i| {
        const removed = try survivor.propose(1000 + i, .{ .remove_replica_intent = .{
            .group_id = intent.record.group_id,
            .local_node_id = intent.record.local_node_id,
            .expected_metadata_version = intent.record.metadata_version,
        } });
        _ = try survivor.waitForApplied(removed);
    }
    const legacy = try survivor.propose(1030, .{ .upsert_replica_intent = .{
        .expected_metadata_version = null,
        .expected_version_fence = 2,
        .expected_target_drain_requested = false,
        .replacement = .{
            .record = .{ .group_id = shard, .local_node_id = 100, .replica_id = 1, .bootstrap_mode = .empty },
            .store_id = 100,
            .peer_node_ids = &.{100},
        },
    } });
    _ = try survivor.waitForApplied(legacy);
    var retired = try client.fetchLinearizableSnapshot(follower_uri, null);
    defer retired.deinit();
    try std.testing.expectEqual(0, retired.value.placement_intents.len);
    const after_removals = try survivor.readCut();
    try std.testing.expectEqual(after_removals.index, (try survivor.reconcileInitialPlacements(null, .raft, .{ .metadata_work = survivor_assignment })).?);
    try std.testing.expectEqual(after_removals.index, (try survivor.readCut()).index);
    var removed_admission = try client.readSystemCatalog(follower_uri, .{ .quepaxa_replica_admission = .{ .group_id = shard, .node_id = 100, .store_id = 100 } }, 5000, null);
    defer removed_admission.deinit(a);
    try std.testing.expectEqualStrings("null", removed_admission.body);
    const image = try survivor.store.snapshotBuilder().buildSnapshot(a, group);
    defer a.free(image);
    var restored = try MetadataStore.init(a, .{ .root_dir = try std.fs.path.join(tmp, &.{ root, "restored-genesis" }) });
    defer restored.deinit();
    try restored.installQuePaxaSnapshot(a, group, after_removals.index, image, null, after_removals.prefix);
    var recovered = (try restored.quepaxaPlacementGenesis(a, group, shard)).?;
    defer recovered.deinit();
    try std.testing.expectEqualDeep(genesis, recovered.value);

    // The new worker reconciles after loss of the original voter.
    // The receiving voter may need several bounded local proof slices before
    // it can durably apply the same publication.
    phase.* = "relation reconciliation";
    var prefer_gc = false;
    const live_peer = &hosts[2].?.voter.catalog;
    for (0..64) |_| {
        const now = @as(u64, @intCast(std.Io.Clock.awake.now(io).nanoseconds));

        _ = survivor.reconcileRelations(&prefer_gc, now, .{ .metadata_work = survivor_assignment }) catch |err| switch (err) {
            error.CatalogPublicationProofPending => continue,
            else => return err,
        };
        const work = try survivor.store.relationReconciliationWork(group);
        if (work.published_coverage == .constraint_names) break;
    } else return error.RelationCatalogPublicationPending;
    for (0..64) |_| {
        _ = live_peer.readCut() catch |err| switch (err) {
            error.CatalogPublicationProofPending => continue,
            else => return err,
        };
        _ = survivor.readCut() catch |err| switch (err) {
            error.CatalogPublicationProofPending => continue,
            else => return err,
        };
        const expected = try survivor.store.relationReconciliationWork(group);
        const actual = try live_peer.store.relationReconciliationWork(group);
        if (expected.root == null) continue;
        try std.testing.expectEqual(.constraint_names, actual.published_coverage.?);
        try std.testing.expectEqualDeep(expected.root, actual.root);
        break;
    } else return error.RelationCatalogPublicationPending;

    phase.* = "SQL catalog receipts";
    const prepared = try client.readSystemCatalog(follower_uri, .{ .sql_catalog_prepare = .{
        .request = .{
            .mutation = .{ .kind = .table, .action = .create, .name = "sql_receipt" },
            .physical_name = "table:sql-receipt",
            .create_table_json = "{}",
        },
        .nonce = @splat(47),
    } }, 5000, null);
    defer prepared.deinit(a);
    var command = try std.json.parseFromSlice(antfly.metadata.storage.raft_apply_store.SystemCatalogCommand, a, prepared.body, .{});
    defer command.deinit();
    const mutation = command.value.mutation;
    const admission_stamp = command.value.sql_catalog_admission orelse return error.MissingCatalogAdmission;
    var digest = std.crypto.hash.sha2.Sha256.init(.{});
    digest.update("antfly:sql-catalog-command:v1");
    digest.update(try std.json.Stringify.valueAlloc(tmp, command.value, .{}));
    const observation: CatalogCall = .{ .sql_catalog_outcome = .{
        .admission = admission_stamp,
        .target = .{ .kind = mutation.kind, .action = mutation.action, .database = mutation.database, .namespace = mutation.namespace, .name = mutation.name, .table_id = mutation.table_id },
        .expected_revision = command.value.expected_revision,
        .digest = digest.finalResult(),
    } };
    const before_ddl = try client.readSystemCatalog(peer_uri, observation, 5000, null);
    defer before_ddl.deinit(a);
    try std.testing.expectEqualStrings("null", before_ddl.body);
    const forwarding: antfly.public_api.raft_mutation_forwarding.Context = .{ .remaining_ms = 5000, .forwards_remaining = 2, .campaign_allowed = false };
    const committed = try client.forwardSystemCatalog(follower_uri, .{ .sql_catalog_mutate = command.value }, forwarding, true);
    defer a.free(committed);
    try std.testing.expect(!std.mem.eql(u8, "null", committed));
    const applied_cut = try survivor.readCut();
    const observed = try client.readSystemCatalog(peer_uri, observation, 5000, null);
    defer observed.deinit(a);
    try std.testing.expectEqualStrings(committed, observed.body);
    const repeated = try client.forwardSystemCatalog(peer_uri, .{ .sql_catalog_mutate = command.value }, forwarding, true);
    defer a.free(repeated);
    try std.testing.expectEqualStrings(committed, repeated);
    try std.testing.expectEqualDeep(applied_cut, try survivor.readCut());
    var sql_table = try client.fetchLinearizableTableRoutingSnapshot(peer_uri, mutation.storage_name, null);
    defer sql_table.deinit();
    try std.testing.expectEqual(1, sql_table.value.tables.len);
    try std.testing.expectEqual(mutation.table_id, sql_table.value.tables[0].table_id);

    phase.* = "foreign key preview";
    const fk_prepare: CatalogCall = .{ .fk_initial_create_prepare = .{
        .namespace_id = 2,
        .logical_name = "nodes",
        .candidate = .{
            .table_id = 0,
            .name = "",
            .schema_json =
            \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"foreign_keys":[{"name":"self_fk","child_columns":["parent_id"],"parent_table":"nodes","parent_columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"parent_id":{"type":"integer"}},"required":["id"],"additionalProperties":false}}}}
            ,
        },
    } };
    const first_preview = try client.readSystemCatalog(follower_uri, fk_prepare, 5000, null);
    defer first_preview.deinit(a);
    const second_preview = try client.readSystemCatalog(peer_uri, fk_prepare, 5000, null);
    defer second_preview.deinit(a);
    try std.testing.expectEqualStrings(first_preview.body, second_preview.body);
    const Preview = struct {
        child: antfly.metadata.TableRecord,
        child_ranges: []const antfly.metadata.RangeRecord,
        metadata_incarnation: [32]u8,
    };
    const preview = try std.json.parseFromSlice(Preview, a, first_preview.body, .{ .ignore_unknown_fields = true });
    defer preview.deinit();
    try std.testing.expectEqual(profile.incarnation, preview.value.metadata_incarnation);
    try std.testing.expect(preview.value.child.table_id != 0);
    try std.testing.expectEqual(@as(usize, 1), preview.value.child_ranges.len);
    try std.testing.expectEqual(preview.value.child.table_id, preview.value.child_ranges[0].table_id);
    var hidden = try client.fetchLinearizableTableRoutingSnapshot(peer_uri, preview.value.child.name, null);
    defer hidden.deinit();
    try std.testing.expectEqual(@as(usize, 0), hidden.value.tables.len);
    try std.testing.expectError(error.GenerationPublicationNotFound, client.readSystemCatalog(peer_uri, .{ .fk_initial_create_status = preview.value.child.table_id }, 5000, null));
    const work = try client.readSystemCatalog(follower_uri, .{ .fk_initial_create_work = 0 }, 5000, null);
    defer work.deinit(a);
    try std.testing.expectEqualStrings("null", work.body);
    try std.testing.expectEqualDeep(applied_cut, try survivor.readCut());

    const scope = .{ .database = @as(u64, 1), .namespace = @as(u64, 2), .creator = .{ .kind = "bootstrap", .instance = @as([16]u8, @splat(0)) } };
    const Guard = @FieldType(CatalogCall, "table_retirement_prepare");
    const table_target: @FieldType(Guard, "target") = .{ .name = "sql_receipt" };
    const namespace = try client.readSystemCatalog(follower_uri, .{ .read = .{ .kind = .namespace, .name = "public" } }, 5000, null);
    defer namespace.deinit(a);
    const NamespaceRecords = struct { resources: []const struct { id: u64, parent_id: u64, name: []const u8 } };
    const names = try std.json.parseFromSliceLeaky(NamespaceRecords, tmp, namespace.body, .{ .ignore_unknown_fields = true });
    for (names.resources) |record| {
        if (!std.mem.eql(u8, record.name, "public")) continue;
        try std.testing.expectEqual(scope.namespace, record.id);
        try std.testing.expectEqual(scope.database, record.parent_id);
        break;
    } else return error.MissingNamespace;
    phase.* = "table retirement";
    const table_binding = try client.readSystemCatalog(follower_uri, .{ .resolve_many = .{ .relations = &.{table_target} } }, 5000, null);
    defer table_binding.deinit(a);
    const Resolved = struct {
        relation_epoch: struct { incarnation: [16]u8 },
        relations: []const ?struct { owner: @FieldType(Guard, "owner") },
    };
    const resolved = try std.json.parseFromSliceLeaky(Resolved, tmp, table_binding.body, .{ .ignore_unknown_fields = true });
    const manifest_request: CatalogCall = .{ .table_retirement_prepare = .{
        .target = table_target,
        .logical_table = "sql_receipt",
        .owner = resolved.relations[0].?.owner,
        .incarnation = resolved.relation_epoch.incarnation,
    } };
    var denied_retirement = try antfly.public_api.internal_service_auth.executeRequest(a, transport.executor(), .{
        .method = .POST,
        .uri = try std.fmt.allocPrint(tmp, "{s}/internal/v1/system-catalog", .{follower_uri}),
        .body = "{\"table_retirement_queue\":0}",
        .content_type = "application/json",
    }, credentials.primary);
    defer denied_retirement.deinit(a);
    try std.testing.expectEqual(403, denied_retirement.status);
    const manifest_reply = try client.readSystemCatalog(follower_uri, manifest_request, 5000, null);
    defer manifest_reply.deinit(a);
    const manifest = try std.json.parseFromSliceLeaky(std.json.Value, tmp, manifest_reply.body, .{});
    const lookup: @FieldType(CatalogCall, "table_retirement_owner_work") = .{
        .group = group,
        .table = mutation.table_id,
        .id = @splat(81),
    };
    const reservation: CatalogCall = .{ .table_retirement_submit = try std.json.Stringify.valueAlloc(tmp, .{
        .begin = .{ .id = lookup.id, .scope = scope, .manifest = manifest },
    }, .{}) };
    const reserved = try client.forwardSystemCatalog(follower_uri, reservation, forwarding, true);
    defer a.free(reserved);
    const Observation = struct {
        request: @FieldType(CatalogCall, "table_retirement_receipt"),
        head: struct { phase: enum { reserved, canceled }, revision: u64 },
        accepted: bool,
    };
    const reservation_observation = try std.json.parseFromSliceLeaky(Observation, tmp, reserved, .{ .ignore_unknown_fields = true });
    try std.testing.expect(reservation_observation.accepted);
    try std.testing.expectEqual(.reserved, reservation_observation.head.phase);
    const observed_reservation = try client.readSystemCatalog(peer_uri, .{ .table_retirement_receipt = reservation_observation.request }, 5000, null);
    defer observed_reservation.deinit(a);
    try std.testing.expectEqualStrings(reserved, observed_reservation.body);
    const queued = try client.readSystemCatalog(peer_uri, .{ .table_retirement_queue = 0 }, 5000, null);
    defer queued.deinit(a);
    const Page = struct { lookup: ?@TypeOf(lookup) };
    const page = try std.json.parseFromSliceLeaky(Page, tmp, queued.body, .{ .ignore_unknown_fields = true });
    try std.testing.expectEqualDeep(lookup, page.lookup.?);
    const effects = try client.readSystemCatalog(peer_uri, .{ .table_retirement_effects = lookup }, 5000, null);
    defer effects.deinit(a);
    try std.testing.expectEqualStrings(manifest_reply.body, effects.body);
    const owner_work = try client.readSystemCatalog(peer_uri, .{ .table_retirement_owner_work = lookup }, 5000, null);
    defer owner_work.deinit(a);
    const owner_state = try std.json.parseFromSliceLeaky(struct { head: @FieldType(Observation, "head") }, tmp, owner_work.body, .{ .ignore_unknown_fields = true });
    try std.testing.expectEqualDeep(reservation_observation.head, owner_state.head);
    const cancellation: CatalogCall = .{ .table_retirement_submit = try std.json.Stringify.valueAlloc(tmp, .{
        .cancel = .{ .lookup = lookup, .expected_revision = reservation_observation.head.revision },
    }, .{}) };
    const canceled = try client.forwardSystemCatalog(peer_uri, cancellation, forwarding, true);
    defer a.free(canceled);
    const canceled_observation = try std.json.parseFromSliceLeaky(Observation, tmp, canceled, .{ .ignore_unknown_fields = true });
    try std.testing.expect(canceled_observation.accepted);
    try std.testing.expectEqual(.canceled, canceled_observation.head.phase);
    const canceled_cut = try survivor.readCut();
    const replayed = try client.forwardSystemCatalog(follower_uri, cancellation, forwarding, true);
    defer a.free(replayed);
    try std.testing.expectEqualStrings(canceled, replayed);
    try std.testing.expectEqualDeep(canceled_cut, try survivor.readCut());
    const retirement_image = try survivor.store.snapshotBuilder().buildSnapshot(a, group);
    defer a.free(retirement_image);
    var restored_retirement = try MetadataStore.init(a, .{ .root_dir = try std.fs.path.join(tmp, &.{ root, "restored-retirement" }) });
    defer restored_retirement.deinit();
    try restored_retirement.installQuePaxaSnapshot(a, group, canceled_cut.index, retirement_image, null, canceled_cut.prefix);
    const recovered_cancellation = try restored_retirement.tableRetirementReceiptJson(a, group, canceled_observation.request);
    defer a.free(recovered_cancellation);
    try std.testing.expectEqualStrings(canceled, recovered_cancellation);

    const schema_discover: CatalogCall = .{ .schema_validation_discover = .{ .group = group, .metadata_incarnation = profile.incarnation, .table = mutation.table_id } };
    const schema_work: CatalogCall = .{ .schema_validation_work = .{ .group = group, .metadata_incarnation = profile.incarnation } };
    const schema_lookup: @FieldType(@FieldType(CatalogCall, "schema_validation_receipt_read"), "lookup") = .{
        .group = group,
        .table = mutation.table_id,
        .metadata_incarnation = profile.incarnation,
        .id = @splat(82),
        .plan_digest = @splat(83),
    };
    const schema_receipt: CatalogCall = .{ .schema_validation_receipt_read = .{ .lookup = schema_lookup, .expected = .admission } };
    for ([_]CatalogCall{ schema_discover, schema_work, schema_receipt }) |query| {
        const first = try client.readSystemCatalog(peer_uri, query, 5000, null);
        defer first.deinit(a);
        const second = try client.readSystemCatalog(follower_uri, query, 5000, null);
        defer second.deinit(a);
        try std.testing.expectEqualStrings(first.body, second.body);
        switch (query) {
            .schema_validation_discover => try std.testing.expectEqualStrings("null", first.body),
            .schema_validation_work => {
                const page_result = try std.json.parseFromSliceLeaky(struct { len: u8 }, tmp, first.body, .{ .ignore_unknown_fields = true });
                try std.testing.expectEqual(@as(u8, 0), page_result.len);
            },
            .schema_validation_receipt_read => {
                const result = try std.json.parseFromSliceLeaky(struct { lookup: @TypeOf(schema_lookup), head: ?std.json.Value }, tmp, first.body, .{ .ignore_unknown_fields = true });
                try std.testing.expectEqualDeep(schema_lookup, result.lookup);
                try std.testing.expect(result.head == null);
            },
            else => unreachable,
        }
    }
    var denied_schema = try antfly.public_api.internal_service_auth.executeRequest(a, transport.executor(), .{
        .method = .POST,
        .uri = try std.fmt.allocPrint(tmp, "{s}/internal/v1/system-catalog", .{follower_uri}),
        .body = try std.json.Stringify.valueAlloc(tmp, schema_receipt, .{}),
        .content_type = "application/json",
    }, credentials.primary);
    defer denied_schema.deinit(a);
    try std.testing.expectEqual(403, denied_schema.status);
    var denied_schema_submit = try antfly.public_api.internal_service_auth.executeRequest(a, transport.executor(), .{
        .method = .POST,
        .uri = try std.fmt.allocPrint(tmp, "{s}/internal/v1/schema-validation", .{follower_uri}),
        .body = "{}",
        .content_type = "application/octet-stream",
    }, credentials.primary);
    defer denied_schema_submit.deinit(a);
    try std.testing.expectEqual(403, denied_schema_submit.status);
    phase.* = "lock discovery";
    const lock_discovery: CatalogCall = .{ .sql_lock_read = .{
        .incarnation = @splat(0),
        .standalone = false,
        .actor = .{ .session_user = .bootstrap, .credential = "" },
        .database = 0,
        .discovery = "default",
    } };
    var denied_lock = try antfly.public_api.internal_service_auth.executeRequest(a, transport.executor(), .{
        .method = .POST,
        .uri = try std.fmt.allocPrint(tmp, "{s}/internal/v1/system-catalog", .{follower_uri}),
        .body = try std.json.Stringify.valueAlloc(tmp, lock_discovery, .{}),
        .content_type = "application/json",
    }, credentials.primary);
    defer denied_lock.deinit(a);
    try std.testing.expectEqual(403, denied_lock.status);
    try std.testing.expectEqualDeep(canceled_cut, try survivor.readCut());

    const lock_first = try client.readSystemCatalog(peer_uri, lock_discovery, 5000, null);
    defer lock_first.deinit(a);
    const lock_second = try client.readSystemCatalog(follower_uri, lock_discovery, 5000, null);
    defer lock_second.deinit(a);
    try std.testing.expectEqualStrings(lock_first.body, lock_second.body);
    const discovered = try std.json.parseFromSliceLeaky(struct { group: u64, incarnation: [16]u8, standalone: bool, database_id: u64 }, tmp, lock_first.body, .{ .ignore_unknown_fields = true });
    var lock_incarnation: [16]u8 = undefined;
    _ = try std.fmt.hexToBytes(&lock_incarnation, &profile.incarnation);
    try std.testing.expectEqual(group, discovered.group);
    try std.testing.expectEqual(lock_incarnation, discovered.incarnation);
    try std.testing.expect(!discovered.standalone and discovered.database_id != 0);
    var authoritative_routing = try client.fetchLinearizableRoutingSnapshot(follower_uri, null);
    defer authoritative_routing.deinit();
    var observed_routing = try client.fetchRoutingSnapshotWithBudget(follower_uri, null);
    defer observed_routing.deinit();
    try std.testing.expect(authoritative_routing.value.catalog_revision != 0);
    try std.testing.expectEqual(authoritative_routing.value.catalog_revision, observed_routing.value.catalog_revision);
    try std.testing.expectEqual(profile.incarnation, observed_routing.value.metadata_incarnation.?);
    var legacy_routing = try transport.executor().execute(a, .{
        .method = .GET,
        .uri = try std.fmt.allocPrint(tmp, "{s}/metadata/v1/catalog/routing-snapshot", .{follower_uri}),
    });
    defer legacy_routing.deinit(a);
    try std.testing.expectEqual(404, legacy_routing.status);

    phase.* = "scope lifecycle";
    // Both objects are catalog-only. Preparing on one survivor and retrying on
    // the other must preserve the exact outcome and leave the log unchanged.
    const CatalogCommand = antfly.metadata.storage.raft_apply_store.SystemCatalogCommand;
    const ScopeMutation = @FieldType(CatalogCommand, "mutation");
    const scopes: []const ScopeMutation = &.{
        .{ .kind = .tablespace, .action = .create, .name = "catalog_space", .placement_policy = .{ .min_ranges = 2 } },
        .{ .kind = .database, .action = .create, .name = "tenant_ops" },
        .{ .kind = .namespace, .action = .create, .database = "tenant_ops", .name = "serving" },
        .{ .kind = .database, .action = .rename, .name = "tenant_ops", .new_name = "tenant_current" },
        .{ .kind = .database, .action = .comment, .name = "tenant_current", .description = "Warehouse catalog" },
        .{ .kind = .namespace, .action = .rename, .database = "tenant_current", .name = "serving", .new_name = "reporting" },
        .{ .kind = .namespace, .action = .comment, .database = "tenant_current", .name = "reporting", .description = "Reporting schema" },
        .{ .kind = .database, .action = .set_tablespace, .name = "tenant_current", .tablespace = "catalog_space" },
        .{ .kind = .namespace, .action = .set_tablespace, .database = "tenant_current", .name = "reporting", .tablespace = "catalog_space" },
        .{ .kind = .table, .action = .set_tablespace, .name = "sql_receipt", .tablespace = "catalog_space" },
        .{ .kind = .namespace, .action = .set_tablespace, .database = "tenant_current", .name = "reporting" },
        .{ .kind = .namespace, .action = .drop, .database = "tenant_current", .name = "reporting" },
    };
    const Resource = struct { kind: @FieldType(ScopeMutation, "kind"), id: u64, name: []const u8, description: ?[]const u8 = null, tablespace_id: u64 = 0 };
    const ScopeRead = struct { resources: []const Resource };
    var tablespace_id: ?u64 = null;
    var database_id: ?u64 = null;
    var schema_id: ?u64 = null;
    var bound_table_id: ?u64 = mutation.table_id;
    for (scopes, 90..) |action, nonce| {
        errdefer std.debug.print("catalog {s} {s} {s} failed\n", .{ @tagName(action.kind), @tagName(action.action), action.name });
        const admitted = try client.readSystemCatalog(follower_uri, .{ .sql_catalog_prepare = .{
            .request = .{ .mutation = action },
            .nonce = @splat(@intCast(nonce)),
        } }, 5000, null);
        defer admitted.deinit(a);
        var decoded = try std.json.parseFromSlice(CatalogCommand, a, admitted.body, .{});
        defer decoded.deinit();
        const outcome = try client.forwardSystemCatalog(follower_uri, .{ .sql_catalog_mutate = decoded.value }, forwarding, true);
        defer a.free(outcome);
        const cut = try survivor.readCut();
        const retry = try client.forwardSystemCatalog(peer_uri, .{ .sql_catalog_mutate = decoded.value }, forwarding, true);
        defer a.free(retry);
        try std.testing.expectEqualStrings(outcome, retry);
        try std.testing.expectEqualDeep(cut, try survivor.readCut());
        var scope_lookup: CatalogCall = .{ .read = .{ .kind = action.kind, .name = action.name, .database = action.database } };
        if (action.action == .drop or action.action == .rename)
            try std.testing.expectError(error.CatalogNotFound, client.readSystemCatalog(peer_uri, scope_lookup, 5000, null));
        if (action.action == .drop) continue;
        scope_lookup.read.name = action.new_name orelse action.name;
        const read = try client.readSystemCatalog(peer_uri, if (action.kind == .table) .snapshot else scope_lookup, 5000, null);
        defer read.deinit(a);
        const view = try std.json.parseFromSliceLeaky(ScopeRead, tmp, read.body, .{ .ignore_unknown_fields = true });
        const resource = for (view.resources) |candidate| {
            if (candidate.kind == action.kind and std.mem.eql(u8, scope_lookup.read.name.?, candidate.name)) break candidate;
        } else return error.CatalogResourceMissing;
        const identity = switch (action.kind) {
            .tablespace => &tablespace_id,
            .database => &database_id,
            .namespace => &schema_id,
            .table => &bound_table_id,
            else => unreachable,
        };
        if (identity.*) |id| try std.testing.expectEqual(id, resource.id) else identity.* = resource.id;
        if (action.description) |description| try std.testing.expectEqualStrings(description, resource.description.?);
        if (action.action == .set_tablespace) try std.testing.expectEqual(if (action.tablespace == null) 0 else tablespace_id.?, resource.tablespace_id);
    }
    const bound_placement = try client.fetchLinearizableSnapshot(peer_uri, null);
    defer bound_placement.deinit();
    const bound_table = antfly.public_api.table_catalog.findTableByName(bound_placement.value.tables, mutation.storage_name) orelse
        return error.CatalogResourceMissing;
    try std.testing.expectEqual(mutation.table_id, bound_table.table_id);
    try std.testing.expectEqual(@as(u32, 2), bound_table.min_ranges);
    for ([_]ScopeMutation{
        .{ .kind = .table, .action = .set_tablespace, .name = "sql_receipt" },
        .{ .kind = .database, .action = .set_tablespace, .name = "tenant_current" },
    }) |clear| {
        errdefer std.debug.print("clear {s} tablespace on {s} failed\n", .{ @tagName(clear.kind), clear.name });
        const call: CatalogCall = .{ .mutate = .{ .mutation = clear } };
        const result = try client.forwardSystemCatalog(follower_uri, call, forwarding, call.requiresAdministrativeGrant());
        defer a.free(result);
        const after = try client.readSystemCatalog(peer_uri, if (clear.kind == .table) .snapshot else .{ .read = .{ .kind = clear.kind, .name = clear.name } }, 5000, null);
        defer after.deinit(a);
        const view = try std.json.parseFromSliceLeaky(ScopeRead, tmp, after.body, .{ .ignore_unknown_fields = true });
        const resource = for (view.resources) |candidate| {
            if (candidate.kind == clear.kind and std.mem.eql(u8, clear.name, candidate.name)) break candidate;
        } else return error.CatalogResourceMissing;
        try std.testing.expectEqual(@as(u64, 0), resource.tablespace_id);
    }
    const cleared_placement = try client.fetchLinearizableSnapshot(peer_uri, null);
    defer cleared_placement.deinit();
    const cleared_table = antfly.public_api.table_catalog.findTableByName(cleared_placement.value.tables, mutation.storage_name) orelse
        return error.CatalogResourceMissing;
    try std.testing.expectEqual(mutation.table_id, cleared_table.table_id);
    try std.testing.expectEqual(@as(u32, 1), cleared_table.min_ranges);

    const ScopeRequest = @FieldType(CatalogCall, "scope_retirement_submit");
    const ScopeManifest = @FieldType(@FieldType(ScopeRequest, "operation"), "reserve");
    const scope_prepare = try client.readSystemCatalog(follower_uri, .{ .scope_retirement_prepare = .{
        .kind = .database,
        .name = "tenant_current",
        .creator = .bootstrap,
    } }, 5000, null);
    defer scope_prepare.deinit(a);
    const scope_manifest = try std.json.parseFromSliceLeaky(ScopeManifest, tmp, scope_prepare.body, .{});
    const reserve: CatalogCall = .{ .scope_retirement_submit = .{
        .admission = .{ .nonce = @splat(57), .head = scope_manifest.catalog_revision },
        .operation = .{ .reserve = scope_manifest },
    } };
    const scope_reserved = try client.forwardSystemCatalog(follower_uri, reserve, forwarding, true);
    defer a.free(scope_reserved);
    const scope_repeat = try client.forwardSystemCatalog(peer_uri, reserve, forwarding, true);
    defer a.free(scope_repeat);
    try std.testing.expectEqualStrings(scope_reserved, scope_repeat);
    const ScopeQuery = @FieldType(CatalogCall, "scope_retirement_observation");
    const ReceiptView = struct {
        outcome: ?struct { query: ScopeQuery } = null,
        current: ?struct { progress: struct { phase: []const u8 } } = null,
    };
    const reserved_view = try std.json.parseFromSliceLeaky(ReceiptView, tmp, scope_reserved, .{ .ignore_unknown_fields = true });
    try std.testing.expectEqualStrings("draining_connections", reserved_view.current.?.progress.phase);
    try servers[1].?.activate();
    try servers[2].?.activate();
    const query: CatalogCall = .{ .scope_retirement_observation = reserved_view.outcome.?.query };
    const retirement_adapter = antfly.metadata.quepaxa_catalog_http;
    const retirement_request: antfly.public_api.operation.RequestContext = .{ .setting_admin = true, .schema_validation_authority = true };
    const previous_scope_owner = survivor_assignment;
    var previous_scope_source = retirement_adapter.TestDriver.workerSource(survivor, previous_scope_owner, retirement_request);
    const work_bytes = try previous_scope_source.systemCatalog(tmp, retirement_request, .{ .scope_retirement_work = 0 });
    const scope_work = (try std.json.parseFromSliceLeaky(?retirement_adapter.TestDriver.scopeRetirement.Work, tmp, work_bytes, .{})) orelse
        return error.MissingRetirementWork;
    try std.testing.expectEqualDeep(query.scope_retirement_observation.lookup, scope_work.head.lookup);
    const validation_work: CatalogCall = .{ .schema_validation_work = .{
        .group = previous_scope_owner.group,
        .metadata_incarnation = previous_scope_owner.incarnation,
        .cursor = .{ .scan = 0 },
    } };
    _ = try previous_scope_source.systemCatalog(tmp, retirement_request, validation_work);
    const schema_decision = try std.json.Stringify.valueAlloc(tmp, .{
        .lookup = .{
            .group = previous_scope_owner.group,
            .table = @as(u64, 1),
            .id = @as([16]u8, @splat(1)),
            .metadata_incarnation = previous_scope_owner.incarnation,
            .plan_digest = @as([32]u8, @splat(1)),
        },
        .revision = @as(u64, 1),
    }, .{});
    const schema_install = try std.fmt.allocPrint(tmp, "{{\"install\":{s}}}", .{schema_decision});
    const schema_publish = try std.fmt.allocPrint(tmp, "{{\"pub\\u006cish\":{s}}}", .{schema_decision});
    const before_decision = try survivor.readCut();
    for ([_][]const u8{ schema_install, schema_publish }) |decision| {
        const call: CatalogCall = .{ .schema_validation_submit = decision };
        try std.testing.expectError(error.Forbidden, client.forwardSystemCatalog(follower_uri, call, forwarding, false));
        const transition: antfly.metadata.TransitionCommand = .{ .apply_schema_validation = decision };
        try std.testing.expectError(error.NotLeader, survivor.propose(59, transition));
        try std.testing.expectError(error.NotLeader, survivor.proposeAfter(before_decision, 59, transition));
    }
    try std.testing.expectEqualDeep(before_decision, try survivor.readCut());
    const scope_peer = &hosts[2].?.voter.catalog;
    const scope_owner = try scope_peer.claimWork(previous_scope_owner.generation);
    try std.testing.expectError(error.NotLeader, previous_scope_source.systemCatalog(tmp, retirement_request, .{ .schema_validation_submit = schema_install }));
    try std.testing.expectError(error.NotLeader, previous_scope_source.systemCatalog(tmp, retirement_request, validation_work));
    var next_source = retirement_adapter.TestDriver.workerSource(scope_peer, scope_owner, retirement_request);
    _ = try next_source.systemCatalog(tmp, retirement_request, validation_work);
    try std.testing.expectError(error.NotLeader, previous_scope_source.systemCatalog(tmp, retirement_request, .{
        .scope_retirement_submit = .{ .admission = .{ .nonce = @splat(59), .head = 0 }, .operation = .{
            .drain = .{ .lookup = scope_work.head.lookup, .expected_revision = scope_work.head.progress.revision },
        } },
    }));
    try std.testing.expectEqual(scope_owner.generation, (try scope_peer.readCut()).index);
    var retirement_sql: retirement_adapter.TestDriver.SqlState = .{};
    for (0..24) |_| {
        try retirement_adapter.maintenanceHost(scope_peer, null).execute(.scope_retirement, &retirement_sql, scope_owner);
        const state = try client.readSystemCatalog(peer_uri, query, 5000, null);
        defer state.deinit(a);
        const retirement_view = try std.json.parseFromSliceLeaky(ReceiptView, tmp, state.body, .{ .ignore_unknown_fields = true });
        if (retirement_view.current) |current| {
            if (std.mem.eql(u8, current.progress.phase, "published")) break;
        }
    } else return error.ScopeRetirementDidNotPublish;
    try std.testing.expectError(error.CatalogNotFound, client.readSystemCatalog(peer_uri, .{
        .read = .{ .kind = .database, .name = "tenant_current" },
    }, 5000, null));

    phase.* = "restore activation";
    // Activate restore support before admitting the plan, then exercise the
    // separate decoder gate for the metadata planner's hidden roster.
    const restore_id: [16]u8 = @splat(83);
    const restore_node = 100;
    const unassigned_restore_node = 1001;
    const restore_group = 701;
    const RestoreAuthorityRequest = @typeInfo(@TypeOf(antfly.metadata.http_client.MetadataHttpClient.fetchRestoreStagingAuthority)).@"fn".param_types[2].?;
    const restore_authority: RestoreAuthorityRequest = .{ .node_id = restore_node, .plan_id = restore_id, .owner_group = restore_group };
    const restore_command = try std.json.Stringify.valueAlloc(tmp, .{
        .id = restore_id,
        .action = "reserve",
        .record_reservation_outcome = true,
        .plan = .{
            .id = restore_id,
            .expected_incarnation = profile.incarnation,
            .cohort_digest = @as([32]u8, @splat(9)),
            .targets = .{.{
                .source_table_id = @as(u64, 1),
                .table = antfly.metadata.TableRecord{ .table_id = 701, .name = "restore_authority_fixture", .schema_json = "{}", .desired_replica_count = 3, .requires_statement_timeline = true },
                .ranges = &[_]antfly.metadata.RangeRecord{.{
                    .table_id = 701,
                    .group_id = restore_group,
                    .range_id = restore_group,
                    .doc_identity_shard_id = restore_group,
                    .doc_identity_range_id = restore_group,
                    .start_key = "",
                }},
                .source_artifacts = .{.{
                    .target_group_id = @as(u64, restore_group),
                    .source_namespace = .{ .table_id = @as(u64, 1), .shard_id = @as(u64, 41), .range_id = @as(u64, 41) },
                    .format = "portable",
                    .snapshot_path = "restore-fixture.afb",
                    .artifact_size_bytes = @as(u64, 1),
                    .artifact_sha256 = @as([32]u8, @splat(81)),
                }},
            }},
        },
    }, .{});
    const reserve_restore: CatalogCall = .{ .restore_coordinator_apply = restore_command };
    const prior_floor = try survivor.store.topologyActivation(group);
    const prior_restore_cut = try survivor.readCut();
    const definition =
        \\{"labels":[{"name":"Receipt","table":"sql_receipt"}],"relationships":[]}
    ;
    const graph_create: ScopeMutation = .{ .kind = .graph, .action = .create, .name = "receipts", .source_json = definition };
    const create_call: CatalogCall = .{ .mutate = .{ .mutation = graph_create } };
    // Voter zero is offline. Its decoder version is unknown and neither
    // activation may commit. Only the live, older voter below proves a
    // protocol upgrade is required.
    try std.testing.expectError(error.MetadataMutationNotApplied, client.forwardSystemCatalog(follower_uri, create_call, forwarding, create_call.requiresAdministrativeGrant()));
    try std.testing.expectError(error.MetadataMutationNotApplied, client.forwardSystemCatalog(follower_uri, reserve_restore, forwarding, true));
    try std.testing.expectEqualDeep(prior_restore_cut, try survivor.readCut());
    try std.testing.expectEqualDeep(prior_floor, try survivor.store.topologyActivation(group));

    locks[0] = try runtime.lockMetadataRoot(a, io, roots[0], .quepaxa);
    var recovery_profile = profile;
    recovery_profile.mode = .recover;
    hosts[0] = try Server.Host.open(a, io, recovery_profile, peers[0].node_id, &peers, roots[0], key, null);
    const recovered_voter = &hosts[0].?.voter.catalog;
    const restore_decoder = antfly.metadata.quepaxa_catalog.restore_activation_decoder_version;
    CatalogProbe.decoder(recovered_voter.peer, restore_decoder - 1);
    const local: Server.Address = .{ .host = "127.0.0.1", .port = 0 };
    servers[0] = try Server.start(a, io, hosts[0].?, local, local, credentials, .control_only);
    for (hosts) |host| {
        for (peers, servers) |peer, server| {
            try host.?.resolver.upsert(group, peer.node_id, &.{.{ .protocol = .http, .address = server.?.peer_listener.base_uri }});
        }
    }
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, client.forwardSystemCatalog(follower_uri, reserve_restore, forwarding, true));
    try std.testing.expectEqualDeep(prior_floor, try survivor.store.topologyActivation(group));
    try std.testing.expect((try survivor.store.loadRestoreStagingProgress(tmp, group, restore_id)) == null);
    CatalogProbe.decoder(recovered_voter.peer, restore_decoder);
    const original_restore_owner = try survivor.claimWork(scope_owner.generation);
    const restore_peer = &hosts[2].?.voter.catalog;
    const current_decoder = restore_peer.peer.config.decoder_version;
    const restore_owner = try restore_peer.claimWork(original_restore_owner.generation);
    var owned_reservation: CatalogCall = .{ .restore_worker_apply = .{
        .owner = original_restore_owner,
        .command_json = restore_command,
    } };
    try std.testing.expectError(error.NotLeader, client.forwardSystemCatalog(follower_uri, owned_reservation, forwarding, true));
    try std.testing.expectError(error.NotLeader, client.forwardSystemCatalog(peer_uri, owned_reservation, forwarding, true));
    _ = try survivor.readCut();
    try std.testing.expect((try survivor.store.loadRestoreStagingProgress(tmp, group, restore_id)) == null);
    owned_reservation.restore_worker_apply.owner = restore_owner;
    const admitted_restore = try client.forwardSystemCatalog(peer_uri, owned_reservation, forwarding, true);
    defer a.free(admitted_restore);
    _ = try survivor.readCut();
    const restore_floor = antfly.metadata.quepaxa_catalog.restore_topology_version;
    try std.testing.expectEqualDeep(survivor.topologyActivation(restore_floor), (try survivor.store.topologyActivation(group)).?);

    // After decoder activation another voter can rename the graph while
    // preserving both the physical table binding and definition revision.
    const GraphRead = struct {
        resources: []const struct {
            kind: @FieldType(ScopeMutation, "kind"),
            id: u64,
            name: []const u8,
            graph_revision: u64 = 0,
            graph_tables: []const struct { table_id: u64, storage_name: []const u8 } = &.{},
            source_json: []const u8 = "",
        },
    };
    var graph_id: ?u64 = null;
    for ([_]ScopeMutation{
        graph_create,
        .{ .kind = .graph, .action = .rename, .name = "receipts", .new_name = "ledger" },
        .{ .kind = .graph, .action = .drop, .name = "ledger" },
    }) |change| {
        const call: CatalogCall = .{ .mutate = .{ .mutation = change } };
        errdefer std.debug.print("graph catalog {s} failed\n", .{@tagName(change.action)});
        const rename = change.action == .rename;
        const result = try client.forwardSystemCatalog(if (rename) peer_uri else follower_uri, call, forwarding, call.requiresAdministrativeGrant());
        defer a.free(result);
        const observer = if (rename) follower_uri else peer_uri;
        if (change.action != .create)
            try std.testing.expectError(error.CatalogNotFound, client.readSystemCatalog(observer, .{ .read = .{ .kind = .graph, .name = change.name } }, 5000, null));
        if (change.action == .drop) continue;
        const name = change.new_name orelse change.name;
        const read = try client.readSystemCatalog(observer, .{ .read = .{ .kind = .graph, .name = name } }, 5000, null);
        defer read.deinit(a);
        const view = try std.json.parseFromSliceLeaky(GraphRead, tmp, read.body, .{ .ignore_unknown_fields = true });
        const graph = for (view.resources) |candidate| {
            if (candidate.kind == .graph and std.mem.eql(u8, candidate.name, name)) break candidate;
        } else return error.CatalogResourceMissing;
        if (graph_id) |id| try std.testing.expectEqual(id, graph.id) else graph_id = graph.id;
        try std.testing.expectEqual(@as(u64, 1), graph.graph_revision);
        try std.testing.expectEqualStrings(definition, graph.source_json);
        try std.testing.expectEqual(@as(usize, 1), graph.graph_tables.len);
        try std.testing.expectEqual(mutation.table_id, graph.graph_tables[0].table_id);
        try std.testing.expectEqualStrings(mutation.storage_name, graph.graph_tables[0].storage_name);
    }

    try std.testing.expectError(error.RestoreStagingScopeChanged, client.fetchRestoreStagingAuthority(peer_uri, restore_authority, null));
    try std.testing.expectEqual(null, try restore_peer.reconcileInitialPlacements(null, .quepaxa, .{ .metadata_work = restore_owner }));
    _ = try survivor.readCut();
    try std.testing.expect((try survivor.store.quepaxaPlacementGenesis(tmp, group, restore_group)) == null);
    CatalogProbe.decoder(recovered_voter.peer, antfly.metadata.quepaxa_catalog.restore_placement_decoder_version);
    phase.* = "restore placement reservation fence";
    var retained_restore = (try survivor.store.loadRestoreStaging(tmp, group, restore_id)) orelse return error.RestoreAuthorityFixtureNotAdmitted;
    defer retained_restore.deinit();
    var forged_placements: [3]antfly.raft.reconciler.PlacementIntent = undefined;
    const restore_voters = [3]u64{ 100, 101, 102 };
    for (&forged_placements, restore_voters, 1..) |*intent, node, replica_id| {
        intent.* = .{
            .record = .{ .group_id = restore_group, .replica_id = @intCast(replica_id), .local_node_id = node, .bootstrap_mode = .quepaxa_genesis },
            .store_id = node,
            .peer_node_ids = &restore_voters,
        };
    }
    var forged_digest = retained_restore.value.plan_digest;
    forged_digest[0] ^= 1;
    const forged = try std.json.Stringify.valueAlloc(tmp, .{
        .group_id = @as(u64, restore_group),
        .table_id = @as(u64, 701),
        .placements = &forged_placements,
        .restore_reservation = .{ .plan_id = restore_id, .plan_digest = forged_digest },
    }, .{});
    const forged_cut = try restore_peer.readWorkCut(restore_owner);
    const forged_receipt = try restore_peer.publishWorkAfter(restore_owner, forged_cut, 1301, .{ .apply_initial_placements = forged });
    _ = try restore_peer.waitForApplied(forged_receipt);
    _ = try survivor.readCut();
    try std.testing.expect((try survivor.store.quepaxaPlacementGenesis(tmp, group, restore_group)) == null);
    phase.* = "restore placement full enrollment";
    try survivor.ensureRestorePlacementReady();
    servers[0].?.deinit(shutdown.afterMilliseconds(5000));
    servers[0] = null;
    CatalogProbe.decoder(restore_peer.peer, restore_decoder);
    try std.testing.expectError(error.ApplicationDecoderUnavailable, survivor.ensureRestorePlacementReady());
    phase.* = "restore placement surviving quorum";
    CatalogProbe.decoder(restore_peer.peer, antfly.metadata.quepaxa_catalog.restore_placement_decoder_version);
    try survivor.ensureRestorePlacementReady();
    // The two surviving voters can now decode cancellation too. This is
    // insufficient to enroll it. Previously enrolled placement must remain
    // available without writing a new capability on just these two votes.
    phase.* = "restore placement without cancellation enrollment";
    const before_optional = try survivor.readCut();
    CatalogProbe.decoder(restore_peer.peer, antfly.metadata.quepaxa_catalog.restore_cancel_placement_decoder_version);
    try survivor.ensureRestorePlacementReady();
    try std.testing.expectEqualDeep(before_optional, try survivor.readCut());
    CatalogProbe.decoder(restore_peer.peer, antfly.metadata.quepaxa_catalog.restore_placement_decoder_version);
    phase.* = "restore placement reconciliation";
    for (0..8) |_| {
        _ = try restore_peer.reconcileInitialPlacements(null, .quepaxa, .{ .metadata_work = restore_owner });
        _ = try survivor.readCut();
        if (try survivor.store.quepaxaPlacementGenesis(tmp, group, restore_group)) |found| {
            var restore_genesis = found;
            defer restore_genesis.deinit();
            try std.testing.expectEqual(3, restore_genesis.value.members.len);
            try std.testing.expectEqual(restore_id, restore_genesis.value.restore_reservation.?.plan_id);
            try std.testing.expectEqual(retained_restore.value.plan_digest, restore_genesis.value.restore_reservation.?.plan_digest);
            break;
        }
    } else return error.RestorePlacementMissing;
    phase.* = "restore placement admission";
    const replica_admission = try survivor.store.quepaxaReplicaAdmissionJson(tmp, group, .{
        .group_id = restore_group,
        .node_id = restore_node,
        .store_id = restore_node,
    });
    try std.testing.expectEqualStrings("null", replica_admission);
    const wire_restore_admission = try client.readSystemCatalog(peer_uri, .{ .quepaxa_replica_admission = .{
        .group_id = restore_group,
        .node_id = restore_node,
        .store_id = restore_node,
        .restore = true,
    } }, 5000, null);
    defer wire_restore_admission.deinit(a);
    const admitted_owner = (try std.json.parseFromSliceLeaky(?antfly.metadata.QuePaxaReplicaAdmission, tmp, wire_restore_admission.body, .{})) orelse
        return error.RestorePlacementMissing;
    const restored_scope = admitted_owner.restore_owner orelse return error.RestorePlacementMissing;
    try std.testing.expectEqualStrings("restore_authority_fixture", restored_scope.table_name);
    try std.testing.expectEqual(restore_group, restored_scope.scope.target_namespace.shard_id);
    try std.testing.expect(!restored_scope.published);
    try std.testing.expect(admitted_owner.genesis.matchesPlacement(admitted_owner.intent));
    phase.* = "restore placement retry";
    // With voter zero offline both survivors must decode the reserved
    // document timeline, including a retry of the same restore plan.
    CatalogProbe.decoder(restore_peer.peer, current_decoder);
    const retried_restore = try client.forwardSystemCatalog(peer_uri, reserve_restore, forwarding, true);
    defer a.free(retried_restore);
    try std.testing.expectEqualStrings(admitted_restore, retried_restore);
    try client.createTable(follower_uri, "after_restore_activation", "{}");
    var new_store = registration;
    new_store.node_id = unassigned_restore_node;
    new_store.store_id = unassigned_restore_node;
    new_store.replica_root_incarnation = restore_node + 100;
    new_store.replica_root_public_key = @splat(87);
    new_store.api_url = "http://data.local:8081";
    try client.upsertNode(follower_uri, try std.json.Stringify.valueAlloc(tmp, new_store, .{}));
    const restore_state = (try survivor.store.loadRestoreStagingProgress(tmp, group, restore_id)) orelse
        return error.RestoreAuthorityFixtureNotAdmitted;
    try std.testing.expectEqual(.importing, restore_state.state);
    var compact_restore = try client.fetchRestoreStagingAuthority(peer_uri, restore_authority, null);
    defer compact_restore.deinit();
    try std.testing.expectEqual(.importing, compact_restore.value.progress.?.state);
    try std.testing.expect(compact_restore.value.job_json == null);
    var full_restore = try client.fetchRestoreStagingAuthority(follower_uri, .{
        .node_id = restore_node,
        .plan_id = restore_id,
        .owner_group = restore_group,
        .include_plan = true,
        .receipt = .{ .state = .importing, .owner_group = restore_group },
    }, null);
    defer full_restore.deinit();
    try std.testing.expectEqualDeep(compact_restore.value.progress, full_restore.value.progress);
    try std.testing.expect(full_restore.value.receipt == null);
    const restored_plan = try std.json.parseFromSliceLeaky(struct {
        plan: struct { id: [16]u8, targets: []const struct { table: struct { requires_statement_timeline: bool } } },
    }, tmp, full_restore.value.job_json.?, .{ .ignore_unknown_fields = true });
    try std.testing.expectEqual(restore_id, restored_plan.plan.id);
    try std.testing.expectEqual(1, restored_plan.plan.targets.len);
    try std.testing.expect(restored_plan.plan.targets[0].table.requires_statement_timeline);

    phase.* = "restore provisioning snapshot";
    var assigned_projection = try client.fetchProvisioningSnapshot(peer_uri, restore_node, null);
    defer assigned_projection.deinit();
    const projection_head = try client.fetchLinearizableHead(peer_uri);
    try std.testing.expectEqual(restore_node, assigned_projection.value.node_id);
    try std.testing.expectEqual(projection_head.metadata_group_id, assigned_projection.value.metadata_group_id);
    try std.testing.expectEqual(projection_head.metadata_incarnation.?, assigned_projection.value.metadata_incarnation);
    try std.testing.expectEqual(projection_head.metadata_epoch, assigned_projection.value.metadata_epoch);
    try std.testing.expectEqual(1, assigned_projection.value.catalog.jobs_json.len);
    try std.testing.expectEqualStrings(full_restore.value.job_json.?, assigned_projection.value.catalog.jobs_json[0]);
    try std.testing.expect(for (assigned_projection.value.catalog.ranges) |range| {
        if (range.group_id == restore_group) break true;
    } else false);
    var unassigned_projection = try client.fetchProvisioningSnapshot(peer_uri, unassigned_restore_node, null);
    defer unassigned_projection.deinit();
    try std.testing.expectEqual(0, unassigned_projection.value.catalog.jobs_json.len);
    for (unassigned_projection.value.catalog.ranges) |range| try std.testing.expect(range.group_id != restore_group);
    var public_projection = try client.fetchLinearizableTableRoutingSnapshot(peer_uri, "restore_authority_fixture", null);
    defer public_projection.deinit();
    try std.testing.expectEqual(0, public_projection.value.tables.len);
    try std.testing.expectError(error.RestoreStagingScopeChanged, client.fetchRestoreStagingAuthority(peer_uri, .{
        .node_id = restore_node,
        .plan_id = restore_id,
        .owner_group = restore_group + 1,
    }, null));

    const assigned_placements = try survivor.store.listLocalPlacementIntents(tmp, group, restore_node);
    defer survivor.store.freePlacementIntents(tmp, assigned_placements);
    const restore_placement = for (assigned_placements) |intent| {
        if (intent.record.group_id == restore_group) break intent;
    } else return error.RestorePlacementMissing;
    phase.* = "restore placement withdrawal";
    const removed_restore_owner = try survivor.propose(1303, .{ .remove_replica_intent = .{
        .group_id = restore_group,
        .local_node_id = restore_node,
        .expected_metadata_version = restore_placement.record.metadata_version,
    } });
    _ = try survivor.waitForApplied(removed_restore_owner);
    var removed_projection = try client.fetchProvisioningSnapshot(peer_uri, restore_node, null);
    defer removed_projection.deinit();
    // Compare the actual scope. Placement changes are not table or range
    // catalog revisions and need not advance the catalog head.
    try std.testing.expectEqual(0, removed_projection.value.catalog.jobs_json.len);
    try std.testing.expectEqual(0, removed_projection.value.catalog.ranges.len);
    try std.testing.expectEqual(0, removed_projection.value.catalog.tables.len);
    const withdrawn_admission = try survivor.store.quepaxaReplicaAdmissionJson(tmp, group, .{
        .group_id = restore_group,
        .node_id = restore_node,
        .store_id = restore_node,
        .restore = true,
    });
    try std.testing.expectEqualStrings("null", withdrawn_admission);

    const cancel_intents = [_]struct { action: []const u8, revision: u64 }{
        .{ .action = "begin_cancel", .revision = 1 },
        .{ .action = "canceled", .revision = 2 },
        .{ .action = "finish_cancel", .revision = 2 },
    };
    var restore_progress: antfly.metadata.restore_dispatch.Listener = .{ .io = std.testing.io };
    phase.* = "restore cancellation receipts";
    try restore_progress.attach(survivor.store);
    defer restore_progress.detach(survivor.store);
    for (cancel_intents, 1304..) |cancel, nonce| {
        const bytes = try std.json.Stringify.valueAlloc(tmp, .{
            .id = restore_id,
            .action = cancel.action,
            .expected_revision = cancel.revision,
            .receipt = if (std.mem.eql(u8, cancel.action, "canceled"))
                @as(?struct { group_id: u64, range_id: u64, plan_digest: [32]u8, completion_digest: [32]u8 }, .{
                    .group_id = restore_group,
                    .range_id = restore_group,
                    .plan_digest = retained_restore.value.plan_digest,
                    .completion_digest = @splat(91),
                })
            else
                null,
        }, .{});
        const restore_epoch = &restore_progress.progress.generation;
        const before_receipt = restore_epoch.load(.acquire);
        const ack = try survivor.propose(nonce, .{ .apply_restore_staging = bytes });
        _ = try survivor.waitForApplied(ack);
        const after_receipt = restore_epoch.load(.acquire);
        try std.testing.expect(after_receipt > before_receipt);
        // A duplicate owner receipt under a fresh proposal is a no-op.
        if (std.mem.eql(u8, cancel.action, "canceled")) {
            const duplicate = try survivor.propose(5305, .{ .apply_restore_staging = bytes });
            _ = try survivor.waitForApplied(duplicate);
            try std.testing.expectEqual(after_receipt, restore_epoch.load(.acquire));
        }
    }
    phase.* = "restore placement cancellation";
    const canceled_restore = (try survivor.store.loadRestoreStagingProgress(tmp, group, restore_id)) orelse
        return error.RestoreAuthorityFixtureNotAdmitted;
    try std.testing.expectEqual(.canceled, canceled_restore.state);
    _ = try restore_peer.reconcileInitialPlacements(null, .quepaxa, .{ .metadata_work = restore_owner });
    _ = try survivor.readCut();
    for (restore_voters) |node| {
        const remaining = try survivor.store.listLocalPlacementIntents(tmp, group, node);
        for (remaining) |intent| try std.testing.expect(intent.record.group_id != restore_group);
    }
    var canceled_genesis = (try survivor.store.quepaxaPlacementGenesis(tmp, group, restore_group)) orelse
        return error.RestorePlacementMissing;
    defer canceled_genesis.deinit();
    try std.testing.expectEqual(restore_id, canceled_genesis.value.restore_reservation.?.plan_id);

    const source_table: antfly.metadata.TableRecord = .{ .table_id = 901, .name = "rewrite_donor_fixture", .schema_json = "{\"version\":1,\"storage_mode\":\"document\"}", .min_ranges = 1, .desired_replica_count = 3, .requires_statement_timeline = true };
    const source_range: antfly.metadata.RangeRecord = .{ .group_id = 902, .table_id = source_table.table_id, .range_id = 902, .start_key = "" };
    var destination = source_table;
    destination.table_id = 903;
    const destination_range: antfly.metadata.RangeRecord = .{ .group_id = 904, .table_id = destination.table_id, .range_id = 904, .doc_identity_shard_id = 904, .doc_identity_range_id = 904, .start_key = "" };
    phase.* = "restore source table placement";
    const source_create = try survivor.proposeAfter(try survivor.readCut(), 1310, .{ .apply_table_topology = .{ .create = .{
        .expected_transition_generation = 0,
        .table = source_table,
        .ranges = &.{source_range},
    } } });
    _ = try survivor.waitForApplied(source_create);
    const source_placement = placement: {
        for (0..20) |_| {
            _ = try restore_peer.reconcileInitialPlacements(null, .quepaxa, .{ .metadata_work = restore_owner });
            _ = try survivor.readCut();
            const intents = try survivor.store.listPlacementIntents(tmp, group);
            for (intents) |intent| {
                if (intent.record.group_id == source_range.group_id) break :placement intent;
            }
        }
        return error.RestorePlacementMissing;
    };
    phase.* = "restore donor";
    const donor_id: [16]u8 = .{ 8, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0 };
    const Donor = @typeInfo(@FieldType(RestoreAuthorityRequest, "rewrite_donor")).optional.child;
    const donor_scope: @typeInfo(@FieldType(Donor, "scope")).optional.child = .{
        .fence = .{
            .role = .rewrite_source,
            .transition_id = 8,
            .attempt = 1,
            .admission_epoch = 1,
            .owner_group_id = source_range.group_id,
            .peer_group_id = destination_range.group_id,
            .namespace = .{ .table_id = source_table.table_id, .shard_id = source_range.group_id, .range_id = source_range.range_id },
            .catalog_digest = @splat(4),
        },
        .receiver_namespace = .{ .table_id = destination.table_id, .shard_id = destination_range.group_id, .range_id = destination_range.range_id },
        .consumer_epoch = 1,
        .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
    };
    const draft = try std.json.Stringify.valueAlloc(tmp, .{
        .id = donor_id,
        .action = "reserve",
        .plan = .{
            .id = donor_id,
            .expected_incarnation = profile.incarnation,
            .cohort_digest = @as([32]u8, @splat(7)),
            .preparing_sources = true,
            .targets = .{.{
                .source_table_id = source_table.table_id,
                .table = destination,
                .ranges = &.{destination_range},
                .replace = .{ .table = source_table, .ranges = &.{source_range}, .fences = &.{donor_scope.fence} },
                .rewrite_sources = &.{donor_scope},
                .rewrite = .{
                    .preserve_document = true,
                    .target_schema = destination.schema_json,
                    .source_schemas = &.{source_table.schema_json},
                    .program_digest = @as([32]u8, @splat(6)),
                },
                .generation_handoffs = &.{.{
                    .source_group_id = source_range.group_id,
                    .target_group_id = destination_range.group_id,
                    .source_namespace = donor_scope.fence.namespace,
                    .admissions = &.{},
                    .admissions_digest = try antfly.portable_backup.sourceGenerationAdmissionSummaryDigest(donor_scope.fence.namespace, &.{}),
                    .retired_digest = @as([32]u8, @splat(8)),
                    .retired_count = @as(u64, 0),
                }},
            }},
        },
    }, .{});
    const admitted_donor = try client.forwardSystemCatalog(peer_uri, .{ .restore_worker_apply = .{
        .owner = restore_owner,
        .command_json = draft,
    } }, forwarding, true);
    defer a.free(admitted_donor);

    var donor_authority: RestoreAuthorityRequest = .{
        .node_id = source_placement.record.local_node_id,
        .plan_id = donor_id,
        .owner_group = source_range.group_id,
        .rewrite_donor = .{ .scope = donor_scope, .worker = restore_owner, .placement_version = source_placement.record.metadata_version, .action = .admit },
    };
    var donor_proof = try client.fetchRestoreStagingAuthority(follower_uri, donor_authority, null);
    defer donor_proof.deinit();
    try std.testing.expectEqual(.preparing_sources, donor_proof.value.progress.?.state);
    try std.testing.expect(donor_proof.value.job_json == null);
    const donor_authority_uri = try std.fmt.allocPrint(tmp, "{s}/internal/v1/catalog/restore-staging-authority", .{follower_uri});
    var unsigned_donor = try transport.executor().execute(a, .{
        .method = .POST,
        .uri = donor_authority_uri,
        .body = try std.json.Stringify.valueAlloc(tmp, donor_authority, .{}),
        .content_type = "application/json",
    });
    defer unsigned_donor.deinit(a);
    try std.testing.expectEqual(403, unsigned_donor.status);
    var invalid_donor = donor_authority;
    invalid_donor.rewrite_donor.?.scope.?.fence.catalog_digest[0] ^= 1;
    try std.testing.expectError(error.RestoreStagingScopeChanged, client.fetchRestoreStagingAuthority(peer_uri, invalid_donor, null));
    invalid_donor = donor_authority;
    invalid_donor.rewrite_donor.?.placement_version += 1;
    try std.testing.expectError(error.RestoreStagingScopeChanged, client.fetchRestoreStagingAuthority(peer_uri, invalid_donor, null));
    invalid_donor = donor_authority;
    invalid_donor.rewrite_donor.?.action = .release;
    try std.testing.expectError(error.RestoreStagingScopeChanged, client.fetchRestoreStagingAuthority(peer_uri, invalid_donor, null));

    invalid_donor = donor_authority;
    invalid_donor.node_id = 9999;
    try std.testing.expectError(error.RestoreStagingScopeChanged, client.fetchRestoreStagingAuthority(peer_uri, invalid_donor, null));

    const successor = try survivor.claimWork(restore_owner.generation);
    try std.testing.expectError(error.RestoreStagingScopeChanged, client.fetchRestoreStagingAuthority(follower_uri, donor_authority, null));
    donor_authority.rewrite_donor.?.worker = successor;
    var successor_proof = try client.fetchRestoreStagingAuthority(peer_uri, donor_authority, null);
    defer successor_proof.deinit();
    try std.testing.expectEqualDeep(donor_proof.value.progress, successor_proof.value.progress);
    var importing_donor = donor_authority.rewrite_donor.?;
    importing_donor.action = .begin_fence;
    var checkpoint: struct {
        job_id: u64 = 8,
        staging_attempt_id: u64 = 1,
        source_kind: []const u8 = "schema_rewrite",
        phase: []const u8 = "running",
        rewrite_progress: struct { phase: []const u8 } = .{ .phase = "snapshot" },
    } = .{};
    try std.testing.expectError(error.RestoreStagingScopeChanged, importing_donor.requireImportCheckpoint(tmp, try std.json.Stringify.valueAlloc(tmp, checkpoint, .{}), donor_id));
    checkpoint.rewrite_progress.phase = "fencing";
    try importing_donor.requireImportCheckpoint(tmp, try std.json.Stringify.valueAlloc(tmp, checkpoint, .{}), donor_id);
    checkpoint.staging_attempt_id += 1;
    try std.testing.expectError(error.RestoreStagingScopeChanged, importing_donor.requireImportCheckpoint(tmp, try std.json.Stringify.valueAlloc(tmp, checkpoint, .{}), donor_id));
    // Exercise the exact topology payload checks on the existing durable
    // plan independently of the worker checkpoint and phase transition.
    var retained_donor = (try survivor.store.loadRestoreStaging(tmp, group, donor_id)) orelse return error.RestoreAuthorityFixtureNotAdmitted;
    defer retained_donor.deinit();
    var cutover_donor = retained_donor.value;
    cutover_donor.state = .cutover;
    try std.testing.expectError(error.RestoreStagingScopeChanged, importing_donor.requireJob(tmp, cutover_donor, donor_id));
    importing_donor.handoff_plan_digest = cutover_donor.plan_digest;
    try importing_donor.requireJob(tmp, cutover_donor, donor_id);
    importing_donor.handoff_plan_digest.?[0] ^= 1;
    try std.testing.expectError(error.RestoreStagingScopeChanged, importing_donor.requireJob(tmp, cutover_donor, donor_id));

    var sealing_donor = donor_authority.rewrite_donor.?;
    sealing_donor.action = .seal_handoff;
    const handoff = cutover_donor.plan.targets[0].generation_handoffs[0];
    sealing_donor.handoff_seal = .{
        .plan_digest = cutover_donor.plan_digest,
        .admissions_digest = handoff.admissions_digest,
        .retired_digest = handoff.retired_digest,
        .retired_count = handoff.retired_count,
    };
    try sealing_donor.requireJob(tmp, cutover_donor, donor_id);
    sealing_donor.handoff_seal.?.retired_count += 1;
    try std.testing.expectError(error.RestoreStagingScopeChanged, sealing_donor.requireJob(tmp, cutover_donor, donor_id));
    const cancel_draft = try std.json.Stringify.valueAlloc(tmp, .{
        .id = donor_id,
        .action = "begin_cancel",
        .expected_revision = successor_proof.value.progress.?.revision,
    }, .{});
    const canceled_draft = try client.forwardSystemCatalog(follower_uri, .{ .restore_worker_apply = .{
        .owner = successor,
        .command_json = cancel_draft,
    } }, forwarding, true);
    defer a.free(canceled_draft);
    try std.testing.expectError(error.RestoreStagingScopeChanged, client.fetchRestoreStagingAuthority(peer_uri, donor_authority, null));
    donor_authority.rewrite_donor.?.action = .release;
    var cleanup_proof = try client.fetchRestoreStagingAuthority(peer_uri, donor_authority, null);
    defer cleanup_proof.deinit();
    try std.testing.expectEqual(.canceling, cleanup_proof.value.progress.?.state);

    {
        const resolver_table_name = "resolver_catalog_test";
        try client.createTable(follower_uri, resolver_table_name, "{}");
        const resolver_query: CatalogCall = .{ .resolver_catalog_read = .{
            .table_name = resolver_table_name,
            .projection_names = &.{},
            .authority_admission = true,
        } };
        const resolver_before = try client.readSystemCatalog(follower_uri, resolver_query, 5000, null);
        defer resolver_before.deinit(a);
        const ResolverPage = struct {
            revision: u64,
            table: antfly.metadata.TableRecord,
            admission: ?struct { native: bool } = null,
        };
        const resolver_parse_options: std.json.ParseOptions = .{ .ignore_unknown_fields = true };
        const resolver_page = try std.json.parseFromSliceLeaky(ResolverPage, tmp, resolver_before.body, resolver_parse_options);
        try std.testing.expect(resolver_page.admission == null);
        const resolver_physical = (try survivor.store.tableByName(tmp, group, resolver_table_name)) orelse return error.TableNotFound;
        const resolver_indexes_json = try std.json.Stringify.valueAlloc(tmp, resolver_physical.indexes_json, .{});
        var resolver_fingerprint: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(resolver_indexes_json, &resolver_fingerprint, .{});
        const resolver_activated = try client.forwardSystemCatalog(follower_uri, .{ .resolver_authority_mutate = .{
            .table_id = resolver_page.table.table_id,
            .catalog_revision = resolver_page.revision,
            .schema = try antfly.metadata.quepaxa_catalog_http.TestDriver.resolverSchemaFingerprint(tmp, resolver_physical),
            .bootstrap = .{ .expected_indexes = resolver_fingerprint },
        } }, forwarding, false);
        defer a.free(resolver_activated);
        const resolver_receipt = try std.json.parseFromSliceLeaky(struct { receipt: bool, stamp: antfly.metadata_api.CatalogMutationStamp }, tmp, resolver_activated, resolver_parse_options);
        try std.testing.expect(resolver_receipt.receipt);
        try std.testing.expectEqual(group, resolver_receipt.stamp.metadata_group_id);
        try std.testing.expect(resolver_receipt.stamp.index > 0);
        const resolver_after = try client.readSystemCatalog(peer_uri, resolver_query, 5000, null);
        defer resolver_after.deinit(a);
        const resolver_published = try std.json.parseFromSliceLeaky(ResolverPage, tmp, resolver_after.body, resolver_parse_options);
        try std.testing.expect(resolver_published.admission.?.native);

        const template = "concept/{{uslug _entity.text}}";
        const redirect = try std.json.parseFromSliceLeaky(std.json.Value, tmp,
            \\{"key":"concept/alpha","target":"concept/beta"}
        , .{});
        const origin = try std.json.parseFromSliceLeaky(std.json.Value, tmp,
            \\{"key":"concept/alpha","target":"concept/beta","origin":{"origin":"manual","actor":"","reason":"","created_at_ms":1797566797862,"revision":1,"proposal_id":null,"cascade_from":null}}
        , .{});
        const correction: CatalogCall = .{ .resolver_authority_mutate = .{
            .table_id = resolver_page.table.table_id,
            .catalog_revision = resolver_published.revision,
            .schema = try antfly.metadata.quepaxa_catalog_http.TestDriver.resolverSchemaFingerprint(tmp, resolver_physical),
            .owned_templates = &.{template},
            .patches = &.{.{
                .expected_revision = 0,
                .next = .{ .key_template = template, .revision = 1, .adoption_revision = resolver_published.revision },
                .edits = &.{
                    .{ .kind = .redirect, .id = "concept/alpha", .value = redirect },
                    .{ .kind = .redirect_origin, .id = "concept/alpha", .value = origin },
                },
            }},
        } };
        const corrected = try client.forwardSystemCatalog(peer_uri, correction, forwarding, false);
        defer a.free(corrected);
        const correction_receipt = try std.json.parseFromSliceLeaky(struct { receipt: bool, definition_changed: bool }, tmp, corrected, resolver_parse_options);
        try std.testing.expect(correction_receipt.receipt and correction_receipt.definition_changed);
        try std.testing.expectError(error.NotLeader, survivor.reconcileResolverNamespaces(restore_owner));
        const repair = antfly.metadata.quepaxa_catalog_http;
        var cursor: repair.TestDriver.CertificationState = .{};
        const namespace_worker = repair.maintenanceHost(survivor, null);
        try std.testing.expectError(error.NotLeader, namespace_worker.execute(.resolver_namespace, &cursor, restore_owner));
        try namespace_worker.execute(.resolver_namespace, &cursor, successor);
        for (0..64) |_| {
            if (!try survivor.reconcileResolverNamespaces(successor)) break;
        } else return error.ResolverNamespaceReconciliationStalled;
        const consumers = try client.readSystemCatalog(follower_uri, .{ .resolver_catalog_read = .{
            .table_name = resolver_table_name,
            .mode = .consumers,
            .key = "concept/alpha",
            .compact_consumers = true,
            .consumer_limit = 1,
        } }, 5000, null);
        defer consumers.deinit(a);
        const consumer_page = try std.json.parseFromSliceLeaky(struct { indexed: bool }, tmp, consumers.body, resolver_parse_options);
        try std.testing.expect(consumer_page.indexed);
    }
    {
        const lake_write: CatalogCall = .{ .lake_index_lifecycle_mutate = .{
            .table_id = 0,
            .expected_revision = 0,
            .mutation = .{ .retain_query_store = .{
                .binding = .{ .identity = @splat(4), .locator = .{ .protocol = .filesystem, .bucket = "indexes", .prefix = "", .root = "/artifacts" } },
                .until_ms = 100,
            } },
        } };
        const lake_retained = try client.forwardSystemCatalog(follower_uri, lake_write, forwarding, true);
        defer a.free(lake_retained);
        try std.testing.expectError(error.CatalogGenerationChanged, client.forwardSystemCatalog(peer_uri, lake_write, forwarding, true));
        const lake_work = try client.readSystemCatalog(peer_uri, .{ .lake_index_lifecycle_work = null }, 5000, null);
        defer lake_work.deinit(a);
        const LakeWork = struct { item: struct { table_id: u64, state: struct { stores: []const struct { query_until_ms: u64 } } } };
        const lake_page = try std.json.parseFromSliceLeaky(LakeWork, tmp, lake_work.body, .{ .ignore_unknown_fields = true });
        try std.testing.expectEqual(@as(u64, 0), lake_page.item.table_id);
        try std.testing.expectEqual(@as(u64, 100), lake_page.item.state.stores[0].query_until_ms);
    }

    phase.* = "quorum loss";
    servers[2].?.deinit(shutdown.afterMilliseconds(5000));
    servers[2] = null;
    const admin_uri = try std.fmt.allocPrint(tmp, "{s}/internal/v1/catalog/linearizable-snapshot", .{follower_uri});
    var no_quorum = try antfly.public_api.internal_service_auth.executeRequest(a, transport.executor(), .{
        .method = .POST,
        .uri = admin_uri,
        .body = "{}",
        .content_type = "application/json",
    }, credentials.primary);
    defer no_quorum.deinit(a);
    try std.testing.expectEqual(503, no_quorum.status);
    const restore_authority_uri = try std.fmt.allocPrint(tmp, "{s}/internal/v1/catalog/restore-staging-authority", .{follower_uri});
    var no_restore_quorum = try antfly.public_api.internal_service_auth.executeRequest(a, transport.executor(), .{
        .method = .POST,
        .uri = restore_authority_uri,
        .body = try std.json.Stringify.valueAlloc(tmp, restore_authority, .{}),
        .content_type = "application/json",
    }, credentials.primary);
    defer no_restore_quorum.deinit(a);
    try std.testing.expectEqual(503, no_restore_quorum.status);
    var no_donor_quorum = try antfly.public_api.internal_service_auth.executeRequest(a, transport.executor(), .{
        .method = .POST,
        .uri = donor_authority_uri,
        .body = try std.json.Stringify.valueAlloc(tmp, donor_authority, .{}),
        .content_type = "application/json",
    }, credentials.primary);
    defer no_donor_quorum.deinit(a);
    try std.testing.expect(no_donor_quorum.status == 503 or no_donor_quorum.status == 504);
    const provision_uri = try std.fmt.allocPrint(tmp, "{s}/internal/v1/catalog/provisioning", .{follower_uri});
    var no_provision_quorum = try antfly.public_api.internal_service_auth.executeRequest(a, transport.executor(), .{
        .method = .POST,
        .uri = provision_uri,
        .body = try std.json.Stringify.valueAlloc(tmp, .{ .node_id = @as(u64, restore_node) }, .{}),
        .content_type = "application/json",
    }, credentials.primary);
    defer no_provision_quorum.deinit(a);
    try std.testing.expectEqual(503, no_provision_quorum.status);
    try std.testing.expectError(error.NotLeader, client.readSystemCatalog(follower_uri, lock_discovery, 5000, null));
    try std.testing.expectError(error.RemoteUnavailable, client.readSystemCatalog(follower_uri, schema_receipt, 5000, null));
    try std.testing.expectError(error.NotLeader, client.readSystemCatalog(follower_uri, fk_prepare, 5000, null));
    try std.testing.expectError(error.RemoteUnavailable, client.readSystemCatalog(follower_uri, .{ .table_retirement_queue = 0 }, 5000, null));
}

// Match the document worker's persisted outer job and inner run record.
// The billing principal stays fixed while successive attempts hold the lease.
fn jobRow(alloc: std.mem.Allocator, attempt: u8, revision: u64, result_id: ?[]const u8) ![]u8 {
    const runs = antfly.readers.document_runs;
    const terminal = result_id != null;
    const run: runs.Record = .{
        .run_id = "quepaxa-owner",
        .owner = "alice",
        .identity = .{ .request = @splat(1), .sources = @splat(2), .definition = @splat(3), .models = @splat(4), .runtime = @splat(5) },
        .inputs = &.{},
        .limits = .{},
        .attempt = attempt,
        .revision = revision,
        .nonce = @splat(attempt),
        .state = if (terminal) .succeeded else .running,
        .lease_until_ms = if (terminal) 0 else @as(u64, attempt) * 100,
        .result = if (result_id) |value| .{ .id = value, .bytes = value.len, .sha256 = antfly.metadata.job_state.digest(value) } else null,
    };
    const request = try std.json.Stringify.valueAlloc(alloc, run, .{ .emit_null_optional_fields = false });
    defer alloc.free(request);
    const outer: antfly.public_api.research_jobs.Record = .{
        .job_id = run.run_id,
        .owner = run.owner,
        .request = request,
        .state = if (terminal) .succeeded else .running,
        .phase = "document",
        .attempt = run.attempt,
        .advances = run.revision,
        .lease_until_ms = run.lease_until_ms,
        .created_at_ms = 1,
        .updated_at_ms = revision,
        .expires_at_ms = 0,
    };
    return std.json.Stringify.valueAlloc(alloc, outer, .{});
}

test "QuePaxa HTTP metadata job handoff fences delayed publications through reopen" {
    const id = 41;
    var cluster: Cluster = undefined;
    try cluster.init(id);
    defer cluster.deinit();
    var rng = std.Random.DefaultPrng.init(331);
    const key = "documents/quepaxa-owner";
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const first = try jobRow(arena.allocator(), 1, 2, null);
    const second = try jobRow(arena.allocator(), 2, 3, null);
    const third = try jobRow(arena.allocator(), 3, 4, null);
    const stale = try jobRow(arena.allocator(), 1, 3, "stale-result");
    const done = try jobRow(arena.allocator(), 3, 5, "current-result");
    const digest = antfly.metadata.job_state.digest;
    const Case = struct { expected: []const u8, write: []const u8, observed: []const u8 };
    const cases = [_]Case{
        .{ .expected = "", .write = first, .observed = first },
        .{ .expected = &digest(first), .write = second, .observed = second },
        .{ .expected = &digest(first), .write = stale, .observed = second },
        .{ .expected = &digest(second), .write = third, .observed = third },
        .{ .expected = &digest(first), .write = stale, .observed = third },
        .{ .expected = &digest(third), .write = done, .observed = done },
        .{ .expected = &digest(first), .write = stale, .observed = done },
    };
    for (cases, 0..) |case, i| {
        const command = try antfly.metadata.encodeTransitionCommand(a, .{ .compare_and_set_job_state = .{ .key = key, .expected_hash = case.expected, .value = case.write } });
        defer a.free(command);
        const index: u64 = i + 1;
        const proposer = if (i == 0) &cluster.peers[0] else &cluster.peers[1];
        try std.testing.expectEqual(index, try proposer.submit(index, command, rng.random(), 64));
        if (i == 0) cluster.stop(0);
    }
    // The backup recovered the unannounced first slot. Let the other survivor
    // learn the whole prefix backwards before applying either metadata store.
    for (0..cases.len) |i| try cluster.peers[1].announce(2, cases.len - i);
    for (1..3) |i| {
        const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/metadata-{d}", .{ cluster.dir.sub_path, i });
        defer a.free(root);
        cluster.stop(i);
        for (0..3) |pass| {
            if (pass == 1) try cluster.recover(i);
            var store = try MetadataStore.init(a, .{ .root_dir = root });
            defer store.deinit();
            const JobGroup = antfly.metadata.quepaxa_jobs.Group(@import("http_cluster.zig").Group);
            try std.testing.expectError(error.WrongJobApplication, JobGroup.init(&cluster.peers[i], &store));
            var machine = sm.MetadataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = store.snapshotBuilder() };
            var sink = antfly.quepaxa.Apply{ .machine = machine.stateMachine(), .cursor_ctx = &store, .read_cursor = metadataApplied };
            const start: usize = switch (pass) {
                0 => 0,
                1 => 2,
                else => cases.len,
            };
            const end: usize = if (pass == 0) 2 else cases.len;
            try std.testing.expectEqual(@as(u64, start), try sink.appliedIndex(id));
            for (cases[start..end], start + 1..) |case, cursor| {
                try std.testing.expect(try cluster.peers[i].applyOne(&sink));
                try std.testing.expectEqual(@as(u64, cursor), try sink.appliedIndex(id));
                const current = try store.getJobState(a, id, key) orelse return error.MissingJobState;
                defer a.free(current);
                try std.testing.expectEqualStrings(case.observed, current);
            }
            if (pass != 0) {
                try std.testing.expect(!try cluster.peers[i].applyOne(&sink));
                const final = try store.getJobState(a, id, key) orelse return error.MissingJobState;
                defer a.free(final);
                try std.testing.expectEqualStrings(done, final);
            }
        }
    }
}

test "QuePaxa HTTP research worker publication uses the persisted group owner generation" {
    const group = 41;
    const fixture = @import("http_cluster.zig");
    const Authority = antfly.metadata.quepaxa_jobs.Group(fixture.Group);
    const research = antfly.public_api.research_jobs;
    var cluster: Cluster = undefined;
    try cluster.initWithApplication(group, antfly.metadata.quepaxa_jobs.history_application_id);
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const work = arena.allocator();
    const path_a = try std.fmt.allocPrint(work, ".zig-cache/tmp/{s}/jobs-a", .{cluster.dir.sub_path});
    const path_b = try std.fmt.allocPrint(work, ".zig-cache/tmp/{s}/jobs-b", .{cluster.dir.sub_path});
    var store_b = try MetadataStore.init(a, .{ .root_dir = path_b });
    defer store_b.deinit();
    var b = try Authority.init(&cluster.peers[1], &store_b);
    const id = "rsj_quepaxa";
    var generation: u64 = undefined;

    {
        var store = try MetadataStore.init(a, .{ .root_dir = path_a });
        defer store.deinit();
        var first = try Authority.init(&cluster.peers[0], &store);
        try std.testing.expectEqual(null, try first.owner());
        try first.provisionIncarnation("0123456789abcdef0123456789abcdef".*);
        const grant = try first.claim(0);
        try std.testing.expectEqual(grant, try first.claim(0));
        var worker = research.Store.init(a, .{});
        defer worker.deinit();
        try worker.attachReplicatedWithAuthority(first.persistence(), first.workAuthority());
        try worker.prepareReplicatedLeadership(grant.generation);
        a.free(try worker.createDelegated(a, id, "alice", "question", "{}", null, .{ .principal = "api-key:1", .username = "alice", .instance = "00", .tables = &.{"docs"} }));
        const scheduled = try worker.nextDue(work) orelse return error.ExpectedQueuedJob;
        try std.testing.expectEqualStrings(id, scheduled.job_id);
        const attempt = try worker.begin(work, id, "alice", std.time.ms_per_day) orelse return error.ExpectedQueuedJob;
        try std.testing.expect(attempt == .started);
        const claimed = attempt.started;
        try std.testing.expectEqual(grant.generation, claimed.lease_term);
        const token = claimed.lease_token orelse return error.MissingWorkToken;
        try std.testing.expectEqual(try first.workAuthority().acquire(), token);
        try std.testing.expectError(error.NotLeader, first.persistence().compareExchange("documents/agents:research:bare", null, "{}", token.generation));
        const prefix = (try store.latestCheckpoint(group) orelse return error.MissingCheckpoint).commit_index;

        // Pause an authorized mutation immediately after checking its prefix.
        // The handoff commits on a different proposer before the old send.
        const deferred_write = try antfly.metadata.encodeTransitionCommand(work, .{ .compare_and_set_job_state = .{ .key = "documents/delayed", .expected_hash = "", .value = "{\"owner\":\"alice\",\"state\":\"queued\"}" } });
        cluster.stop(0);
        const successor = try b.claim(grant.generation);
        try std.testing.expectEqual(prefix + 1, successor.generation);
        try std.testing.expectEqual(prefix, cluster.logs[0].committed);
        // A missed announcement leaves the old worker's local cut looking
        // current. A publication from that cut must lose the occupied slot.
        const late_key = "documents/agents:research:delayed";
        const late_row = "{\"owner\":\"alice\",\"state\":\"queued\"}";
        try std.testing.expectError(error.NotLeader, first.workAuthority().publish(token, late_key, null, late_row));
        try std.testing.expectEqual(null, try store.getJobState(work, group, late_key));
        var rng = std.Random.DefaultPrng.init(491);
        try std.testing.expectError(error.PrefixChanged, cluster.peers[0].submitAfter(prefix, 81, deferred_write, rng.random(), 128));
        const terminal: research.Outcome = .{ .state = .succeeded, .phase = "done", .request = claimed.request, .result = "\"stale\"" };
        try std.testing.expectError(error.NotLeader, worker.finish(work, claimed, terminal));
        try std.testing.expectError(error.JobOwnerChanged, first.claim(0));

        // B deliberately leaves the job row untouched. Its revision and the
        // original attempt still match when A regains the same principal.
        const returned = try first.claim(successor.generation);
        generation = returned.generation;
        try std.testing.expectEqual(grant.node, returned.node);
        try std.testing.expect(returned.generation > successor.generation);
        try std.testing.expectError(error.NotLeader, first.workAuthority().publish(
            token,
            "documents/agents:research:late",
            null,
            "{}",
        ));
        try worker.prepareReplicatedLeadership(returned.generation);
        try std.testing.expectError(error.NotLeader, worker.finish(work, claimed, terminal));
        try std.testing.expectEqual(null, try store.getJobState(work, group, "documents/delayed"));
        const row = try worker.load(work, id, "alice") orelse return error.MissingRunningJob;
        try std.testing.expect(row.state == .running and row.result == null);
        try std.testing.expectEqual(grant.generation, row.lease_term);
    }
    try cluster.recover(0);
    // Claims and CAS effects live in the job projection. Reopening the
    // owner must not rebuild a permanent request index for those commands.
    try std.testing.expectEqual(0, cluster.logs[0].indexedRequestCount());
    const returned_owner = try cluster.logs[0].committedPosition(generation);
    try std.testing.expect(try cluster.logs[0].matchesCommittedSlotBound(generation, returned_owner.value));
    {
        var store = try MetadataStore.init(a, .{ .root_dir = path_a });
        defer store.deinit();
        var restored = try Authority.init(&cluster.peers[0], &store);
        try std.testing.expectEqual(generation, (try restored.owner() orelse return error.MissingRestoredOwner).generation);
        var worker = research.Store.init(a, .{});
        defer worker.deinit();
        try worker.attachReplicatedWithAuthority(restored.persistence(), restored.workAuthority());
        try worker.prepareReplicatedLeadership(generation);
        // The native due index retains the old lease deadline across handoff.
        // A request for the known job can reclaim it immediately by generation.
        try std.testing.expectEqual(null, try worker.nextDue(work));
        const attempt = try worker.begin(work, id, "alice", 120_000) orelse return error.MissingRestoredJob;
        try std.testing.expect(attempt == .started);
        const reclaimed = attempt.started;
        try std.testing.expectEqual(@as(u64, 2), reclaimed.attempt);
        try std.testing.expectEqual(generation, reclaimed.lease_term);
        _ = try worker.finish(work, reclaimed, .{ .state = .succeeded, .phase = "done", .request = reclaimed.request, .result = "\"current\"" });
        const published = try worker.load(work, id, "alice") orelse return error.MissingPublishedJob;
        try std.testing.expectEqualStrings("\"current\"", published.result orelse return error.MissingPublishedResult);
        try std.testing.expectEqual(null, try worker.load(work, id, "mallory"));
        try std.testing.expectError(error.InvalidDocumentCheckpoint, restored.persistence().compareExchange("quepaxa/job-owner-v1", null, "override", generation));

        // B recovers A's final result from the quorum, promotes its own worker
        // and observes the same terminal row, even with A's listener down.
        const last = try b.claim(generation);
        var observer = research.Store.init(a, .{});
        defer observer.deinit();
        try observer.attachReplicatedWithAuthority(b.persistence(), b.workAuthority());
        try observer.prepareReplicatedLeadership(last.generation);
        const loaded = try observer.load(work, id, "alice") orelse return error.MissingRecoveredJob;
        try std.testing.expect(loaded.state == .succeeded);
        try std.testing.expectEqualStrings("\"current\"", loaded.result orelse return error.MissingRecoveredResult);
        const key = "documents/disposable";
        const inactive = "{\"owner\":\"alice\",\"state\":\"cancelled\"}";
        const active = "{\"owner\":\"alice\",\"state\":\"running\"}";
        const cap = b.persistence();
        try std.testing.expect(try cap.compareExchange(key, null, active, last.generation));
        try std.testing.expect(!try cap.remove(key, &antfly.metadata.job_state.digest(active), last.generation));
        try std.testing.expect(try cap.compareExchange(key, &antfly.metadata.job_state.digest(active), inactive, last.generation));
        try std.testing.expect(try cap.remove(key, &antfly.metadata.job_state.digest(inactive), last.generation));
        try std.testing.expect(try cap.remove(key, &antfly.metadata.job_state.digest(inactive), last.generation));
        cluster.stop(2);
        try std.testing.expectError(error.QuorumUnavailable, b.claim(last.generation));
        try std.testing.expectError(error.ReadUnavailable, b.workAuthority().acquire());
        try std.testing.expectEqual(0, cluster.logs[1].indexedRequestCount());
    }
}

test "QuePaxa HTTP membership cut revokes inherited worker grants on a retained node" {
    const fixture = @import("http_cluster.zig");
    const jobs = antfly.metadata.quepaxa_jobs;
    const Authority = jobs.Group(fixture.Group);
    const group = 42;
    var old: Cluster = undefined;
    try old.initGroups(group, jobs.application_id, true, fixture.members, null);
    defer old.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const work = arena.allocator();
    const path = try std.fmt.allocPrint(work, ".zig-cache/tmp/{s}/metadata", .{old.dir.sub_path});
    // Reuse the actual durable projection on the member retained across epochs.
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var first = try Authority.init(&old.peers[0], &store);
    const grant = try first.claim(0);
    const key = "documents/handoff";
    const active = "{\"owner\":\"alice\",\"state\":\"running\"}";
    const done = "{\"owner\":\"alice\",\"state\":\"succeeded\"}";
    try std.testing.expect(try first.persistence().compareExchange(key, null, active, grant.generation));
    const members = [3]u64{ fixture.members[0], 25, 26 };
    var rng = std.Random.DefaultPrng.init(89);
    const cut = try old.peers[0].reconfigure(&members, rng.random(), 32);
    for (1..cut + 1) |index| try old.peers[0].announce(1, index);
    old.stop(0);
    try old.recover(0);
    var fresh: Cluster = undefined;
    try fresh.initGroups(group, jobs.application_id, true, members, &old.peers[1]);
    defer fresh.deinit();
    var second = try Authority.init(&fresh.peers[0], &store);
    try std.testing.expectEqual(null, try second.owner());
    try std.testing.expectEqual(0, fresh.logs[0].indexedRequestCount());
    const hash = antfly.metadata.job_state.digest(active);
    try std.testing.expectError(error.NotLeader, second.persistence().compareExchange(key, &hash, done, grant.generation));
    const current = try second.claim(0);
    try std.testing.expectEqual(cut + 1, current.generation);
    try std.testing.expectEqual(grant.node, current.node);
    try std.testing.expectError(error.NotLeader, second.persistence().compareExchange(key, &hash, done, grant.generation));
    try std.testing.expect(try second.persistence().compareExchange(key, &hash, done, current.generation));
    try std.testing.expectEqualStrings(done, (try second.persistence().get(work, key)) orelse return error.MissingJob);
    try std.testing.expectEqual(0, fresh.logs[0].indexedRequestCount());
}

test "QuePaxa HTTP metadata equal generations in different incarnations reject a delayed worker" {
    const jobs = antfly.metadata.quepaxa_jobs;
    const Group = jobs.Group(@import("http_cluster.zig").Group);
    var old: Cluster = undefined;
    try old.initWithApplication(41, jobs.history_application_id);
    defer old.deinit();
    var fresh: Cluster = undefined;
    try fresh.initWithApplication(41, jobs.history_application_id);
    defer fresh.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const work = arena.allocator();
    const path = try std.fmt.allocPrint(work, ".zig-cache/tmp/{s}/jobs", .{old.dir.sub_path});
    const fork = try std.fmt.allocPrint(work, ".zig-cache/tmp/{s}/jobs", .{fresh.dir.sub_path});
    var old_store = try MetadataStore.init(a, .{ .root_dir = path });
    defer old_store.deinit();
    var fresh_store = try MetadataStore.init(a, .{ .root_dir = fork });
    defer fresh_store.deinit();
    var one = try Group.init(&old.peers[0], &old_store);
    var two = try Group.init(&fresh.peers[0], &fresh_store);
    try one.provisionIncarnation("00000000000000000000000000000001".*);
    try two.provisionIncarnation("00000000000000000000000000000002".*);
    try std.testing.expectError(error.ConflictingIncarnation, two.provisionIncarnation("00000000000000000000000000000001".*));
    try std.testing.expectEqual(try one.claim(0), try two.claim(0));
    // Both histories reached the same index and elected the same owner.
    // Even before a worker acquires a token, reject a cross-wired projection.
    try std.testing.expectError(error.WrongApplicationHistory, Group.init(&old.peers[0], &fresh_store));
    try std.testing.expectError(error.WrongApplicationHistory, Group.init(&fresh.peers[0], &old_store));
    const foreign_snapshot = try one.exportSnapshot(work);
    try std.testing.expectError(error.WrongApplicationHistory, two.installSnapshot(foreign_snapshot));
    const original = try one.workAuthority().acquire();
    const replacement = try two.workAuthority().acquire();
    const key = "documents/agents:research:same";
    const row = "{\"owner\":\"alice\",\"state\":\"queued\"}";
    try std.testing.expectError(error.NotLeader, two.workAuthority().publish(original, key, null, row));
    var wrong = replacement;
    wrong.engine = .raft;
    try std.testing.expectError(error.NotLeader, two.workAuthority().publish(wrong, key, null, row));
    try std.testing.expectEqual(null, try fresh_store.getJobState(work, 41, key));
    // Restore the exact running row under the new identity. Its attempt,
    // owner, lease term and deadline all still match the paused worker.
    const research = antfly.public_api.research_jobs;
    var before = research.Store.init(a, .{});
    defer before.deinit();
    try before.attachReplicatedWithAuthority(one.persistence(), one.workAuthority());
    try before.prepareReplicatedLeadership(original.generation);
    a.free(try before.createDelegated(a, "same", "alice", "question", "{}", null, .{ .principal = "api-key:1", .username = "alice", .instance = "00", .tables = &.{"docs"} }));
    const claimed = (try before.begin(work, "same", "alice", std.time.ms_per_day)).?.started;
    const running = (try one.persistence().get(work, key)).?;
    try std.testing.expect(try two.workAuthority().publish(replacement, key, null, running));
    var after = research.Store.init(a, .{});
    defer after.deinit();
    try after.attachReplicatedWithAuthority(two.persistence(), two.workAuthority());
    try after.prepareReplicatedLeadership(replacement.generation);
    const large = try work.alloc(u8, 300 * 1024);
    @memset(large, 'x');
    large[0] = '"';
    large[large.len - 1] = '"';
    const outcome: research.Outcome = .{ .state = .succeeded, .phase = "done", .request = claimed.request, .result = large };
    try std.testing.expectError(error.NotLeader, after.checkpoint(work, claimed, outcome, 1));
    try std.testing.expectError(error.NotLeader, after.finish(work, claimed, outcome));
    var compact: [43]u8 = undefined;
    const encoded = std.base64.url_safe_no_pad.Encoder.encode(&compact, &antfly.metadata.job_state.digest(large));
    const chunk = try std.fmt.allocPrint(work, "{s}:{s}:0", .{ key, encoded });
    try std.testing.expectEqual(null, try two.persistence().get(work, chunk));
    try std.testing.expectEqualStrings(running, (try two.persistence().get(work, key)).?);
    const reclaimed = (try after.begin(work, "same", "alice", std.time.ms_per_day)).?.started;
    try std.testing.expectEqual(replacement, reclaimed.lease_token.?);
    try std.testing.expectEqual(claimed.attempt + 1, reclaimed.attempt);
    _ = try after.finish(work, reclaimed, outcome);
    try std.testing.expect((try two.persistence().get(work, chunk)) != null);
    try std.testing.expectEqualStrings(large, (try after.load(work, "same", "alice")).?.result.?);
}

test "QuePaxa HTTP metadata legacy and history checkpoints require matching application profiles" {
    const jobs = antfly.metadata.quepaxa_jobs;
    const Group = jobs.Group(@import("http_cluster.zig").Group);
    const group = 41;
    var legacy: Cluster = undefined;
    try legacy.initWithApplication(group, jobs.fenced_application_id);
    defer legacy.deinit();
    var current: Cluster = undefined;
    try current.initWithApplication(group, jobs.history_application_id);
    defer current.deinit();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/jobs", .{legacy.dir.sub_path});
    defer a.free(path);
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var old = try Group.init(&legacy.peers[0], &store);
    try old.provisionIncarnation("00000000000000000000000000000001".*);
    _ = try old.claim(0);
    const grant = try old.workAuthority().acquire();
    try std.testing.expectError(error.WrongApplicationHistory, Group.init(&current.peers[0], &store));
    try std.testing.expectEqual(grant, try old.workAuthority().acquire());

    const fresh_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/jobs", .{current.dir.sub_path});
    defer a.free(fresh_path);
    var fresh_store = try MetadataStore.init(a, .{ .root_dir = fresh_path });
    defer fresh_store.deinit();
    var fresh = try Group.init(&current.peers[0], &fresh_store);
    try fresh.provisionIncarnation(grant.incarnation);
    _ = try fresh.claim(0);
    try std.testing.expectError(error.WrongApplicationHistory, Group.init(&legacy.peers[0], &fresh_store));

    // Simulate a stale apply after another storage transaction advanced the
    // projection. Neither the job row nor its checkpoint may be published.
    const cp = (try fresh_store.latestCheckpoint(group)).?;
    const key = "documents/agents:research:retry";
    const value = "{\"owner\":\"alice\",\"state\":\"queued\"}";
    const command = try antfly.metadata.encodeTransitionCommand(a, .{ .compare_and_set_job_state = .{ .key = key, .expected_hash = "", .value = value } });
    defer a.free(command);
    const batch = try sm.encodeCommittedEntries(a, &.{.{ .term = 1, .index = cp.commit_index + 1, .data = command }});
    defer a.free(batch);
    var stale = cp.quepaxa_prefix.?;
    stale[0] ^= 1;
    try std.testing.expectError(error.WrongApplicationHistory, fresh_store.applyQuePaxaEntry(group, cp.commit_index + 1, batch, stale, @splat(1)));
    try std.testing.expectEqualDeep(cp, (try fresh_store.latestCheckpoint(group)).?);
    try std.testing.expectEqual(null, try fresh_store.getJobState(a, group, key));
    const authority = fresh.workAuthority();
    try std.testing.expect(try authority.publish(try authority.acquire(), key, null, value));
}

test "QuePaxa HTTP metadata snapshot restores an authenticated cut and fences its superseded worker" {
    const jobs = antfly.metadata.quepaxa_jobs;
    const Group = jobs.Group(@import("http_cluster.zig").Group);
    const id = 41;
    var cluster: Cluster = undefined;
    try cluster.initWithApplication(id, jobs.history_application_id);
    defer cluster.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const donor_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/donor", .{cluster.dir.sub_path});
    const successor_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/successor", .{cluster.dir.sub_path});
    const restored_path = try std.fmt.allocPrint(tmp, ".zig-cache/tmp/{s}/restored", .{cluster.dir.sub_path});
    var donor_store = try MetadataStore.init(a, .{ .root_dir = donor_path });
    defer donor_store.deinit();
    var donor = try Group.init(&cluster.peers[0], &donor_store);
    try donor.provisionIncarnation("00000000000000000000000000000001".*);
    _ = try donor.claim(0);
    const worker = try donor.workAuthority().acquire();
    const key = "documents/agents:research:restore";
    const queued = "{\"owner\":\"alice\",\"state\":\"queued\"}";
    const done = "{\"owner\":\"alice\",\"state\":\"succeeded\"}";
    try std.testing.expect(try donor.workAuthority().publish(worker, key, null, queued));
    const cut = (try donor_store.latestCheckpoint(id)).?;
    const snapshot = try donor.exportSnapshot(a);
    defer a.free(snapshot);
    for (1..cut.commit_index + 1) |index| try cluster.peers[0].announce(2, index);

    cluster.stop(0);
    var next_store = try MetadataStore.init(a, .{ .root_dir = successor_path });
    defer next_store.deinit();
    var next = try Group.init(&cluster.peers[1], &next_store);
    const handoff = try next.claim(worker.generation);
    const digest = antfly.metadata.job_state.digest(queued);
    try std.testing.expect(try next.workAuthority().publish(try next.workAuthority().acquire(), key, &digest, done));
    {
        var store = try MetadataStore.init(a, .{ .root_dir = restored_path });
        defer store.deinit();
        var receiver = try Group.init(&cluster.peers[0], &store);
        for ([_]usize{ 0, snapshot.len - 33, snapshot.len - 1 }) |offset| {
            snapshot[offset] ^= 1;
            try std.testing.expectError(error.InvalidMetadataSnapshot, receiver.installSnapshot(snapshot));
            snapshot[offset] ^= 1;
        }
        try std.testing.expectEqual(0, (try store.latestCheckpoint(id)).?.commit_index);
        try receiver.installSnapshot(snapshot);
        try receiver.installSnapshot(snapshot);
        const restored = (try store.latestCheckpoint(id)).?;
        try std.testing.expectEqual(.snapshot, restored.input_kind);
        try std.testing.expectEqual(cut.commit_index, restored.commit_index);
        try std.testing.expectEqual(cut.quepaxa_prefix.?, restored.quepaxa_prefix.?);
        try std.testing.expectEqualStrings(queued, (try store.getJobState(tmp, id, key)).?);
        try std.testing.expectEqual(1, try store.getJobOwnerCount(tmp, id, "alice"));
    }
    try cluster.recover(0);
    var store = try MetadataStore.init(a, .{ .root_dir = restored_path });
    defer store.deinit();
    var receiver = try Group.init(&cluster.peers[0], &store);
    // The restored voter is the paused worker's own node. Its on-disk row
    // and assignment still match. Publication itself must discover the cut.
    try std.testing.expectEqual(worker.node, receiver.peer.log.config.node);
    try std.testing.expectError(error.NotLeader, receiver.workAuthority().publish(worker, key, &digest, done));
    try std.testing.expectEqual(handoff, (try receiver.owner()).?);
    const mine = try receiver.claim(handoff.generation);
    try std.testing.expectEqual(worker.node, mine.node);
    try std.testing.expect(mine.generation > handoff.generation);
    try std.testing.expectError(error.NotLeader, receiver.workAuthority().publish(worker, key, &digest, done));
    // Replaying the installation receipt after the WAL suffix applied must
    // leave the current row, owner quota and worker generation in place.
    try receiver.installSnapshot(snapshot);
    try std.testing.expectEqual(mine, (try receiver.owner()).?);
    try std.testing.expectEqualStrings(done, (try receiver.persistence().get(tmp, key)).?);
    try std.testing.expectEqual(0, try store.getJobOwnerCount(tmp, id, "alice"));

    // Advance an existing, lagging projection, then refuse a different older
    // snapshot even though it is authentic and its WAL prefix still exists.
    const latest = try receiver.exportSnapshot(a);
    defer a.free(latest);
    try donor.installSnapshot(latest);
    try std.testing.expectError(error.InvalidMetadataSnapshot, donor.installSnapshot(snapshot));
    try std.testing.expectEqual(mine, (try donor.owner()).?);
    try std.testing.expectEqualStrings(done, (try donor.persistence().get(tmp, key)).?);
}

test "QuePaxa HTTP metadata enrollment fences writers at genesis and after reopen" {
    const jobs = antfly.metadata.quepaxa_jobs;
    const Group = jobs.Group(@import("http_cluster.zig").Group);
    const id = 41;
    var cluster: Cluster = undefined;
    try cluster.initWithApplication(id, jobs.history_application_id);
    defer cluster.deinit();
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/jobs", .{dir.sub_path});
    defer a.free(path);
    const foreign_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/foreign", .{dir.sub_path});
    defer a.free(foreign_path);
    const key = "documents/agents:research:ownership";
    const value = "{\"owner\":\"alice\",\"state\":\"queued\"}";
    const command = antfly.metadata.TransitionCommand{ .compare_and_set_job_state = .{ .key = key, .expected_hash = "", .value = value } };
    {
        var store = try MetadataStore.init(a, .{ .root_dir = foreign_path });
        defer store.deinit();
        try store.applyStandaloneCommand(id, command);
        try std.testing.expectError(error.WrongApplicationHistory, Group.init(&cluster.peers[0], &store));
        const encoded = try antfly.metadata.encodeTransitionCommand(a, command);
        defer a.free(encoded);
        const batch = try sm.encodeCommittedEntries(a, &.{.{ .term = 1, .index = 1, .data = encoded }});
        defer a.free(batch);
        const prefix = antfly.metadata.job_state.digest(batch);
        try std.testing.expectError(error.WrongApplicationHistory, store.applyQuePaxaEntry(id, 1, batch, @splat(0), prefix));
        const image = try store.snapshotBuilder().buildSnapshot(a, id);
        defer a.free(image);
        try std.testing.expectError(error.WrongApplicationHistory, store.installQuePaxaSnapshot(a, id, 1, image, null, prefix));
        try std.testing.expectEqual(null, try store.latestCheckpoint(id));
        const row = (try store.getJobState(a, id, key)).?;
        defer a.free(row);
        try std.testing.expectEqualStrings(value, row);
        try std.testing.expectEqual(0, cluster.peers[0].log.committed);
    }
    for (0..3) |pass| {
        var store = try MetadataStore.init(a, .{ .root_dir = path });
        defer store.deinit();
        if (pass == 0) {
            try store.applyStandaloneCommand(id + 1, command);
        } else {
            // The role must survive a restart even before the first ballot.
            try std.testing.expectError(error.WrongApplicationHistory, store.applyStandaloneCommand(id, command));
        }
        var group = try Group.init(&cluster.peers[0], &store);
        const before = try store.latestCheckpoint(id);
        try std.testing.expectError(error.WrongApplicationHistory, store.applyStandaloneCommand(id, command));
        try std.testing.expectError(error.WrongApplicationHistory, store.updateStandaloneCatalog(id, 0, .{}));
        try std.testing.expectError(error.WrongApplicationHistory, store.snapshotBuilder().applyBatch(.{ .group_id = id, .commit_index = before.?.commit_index, .entries_bytes = "" }));
        try std.testing.expectEqualDeep(before, try store.latestCheckpoint(id));
        if (pass < 2) try std.testing.expectEqual(0, before.?.commit_index);
        if (pass == 0) continue;
        if (pass == 1) {
            try std.testing.expectEqual(null, try store.getJobState(a, id, key));
            try group.provisionIncarnation("00000000000000000000000000000001".*);
            _ = try group.claim(0);
            const authority = group.workAuthority();
            try std.testing.expect(try authority.publish(try authority.acquire(), key, null, value));
        }
        const row = (try group.persistence().get(a, key)).?;
        defer a.free(row);
        try std.testing.expectEqualStrings(value, row);
        const neighbor = (try store.getJobState(a, id + 1, key)).?;
        defer a.free(neighbor);
        try std.testing.expectEqualStrings(value, neighbor);
    }
}

test "QuePaxa HTTP metadata ownership refreshes publication races without reusing a prior token" {
    const Token = antfly.metadata.job_state.WorkToken;
    const Group = struct {
        peer: struct {
            log: struct {
                config: struct { node: u64 = 1, members: []const u64 = &.{1} } = .{},
            } = .{},

            pub fn probeVoter(_: @This(), _: u64) anyerror!void {
                return error.TestUnexpectedResult;
            }
        } = .{},
        reads: usize = 0,
        failures: []const anyerror = &.{},

        pub fn readOwnership(self: *@This()) !TokenView {
            defer self.reads += 1;
            if (self.reads < self.failures.len) return self.failures[self.reads];
            return .{};
        }

        const TokenView = struct {
            pub fn current(_: @This()) ?Token {
                return .{ .engine = .quepaxa, .node = 1, .group = 7, .generation = 31, .incarnation = @splat('a') };
            }
        };

        pub fn workToken(_: *@This(), owner: Token) Token {
            return owner;
        }

        pub fn claimWork(_: *@This(), _: u64) !Token {
            return error.TestUnexpectedResult;
        }
    };
    var coordinator: antfly.metadata.quepaxa_catalog.WorkCoordinator = .{};
    var group = Group{ .failures = &.{ error.PrefixChanged, error.CatalogPublicationProofPending } };
    const token = (try coordinator.step(&group, 0)).?;
    try std.testing.expectEqual(@as(u64, 31), token.generation);
    try std.testing.expectEqual(@as(usize, 3), group.reads);

    // A restore persistence lookup has no coordinator. It must take
    // a fresh quorum observation even when called from a DELETE handler.
    const observe = antfly.metadata.quepaxa_catalog.observeOwnership;
    group = .{ .failures = &.{error.CatalogPublicationProofPending} };
    try std.testing.expectEqual(token, (try observe(&group, null)).current().?);
    try std.testing.expectEqual(@as(usize, 2), group.reads);
    group = .{ .failures = &.{error.NotLeader} };
    try std.testing.expectError(error.NotLeader, observe(&group, null));
    try std.testing.expectEqual(@as(usize, 1), group.reads);
    group = .{ .failures = &.{ error.CatalogPublicationProofPending, error.CatalogPublicationProofPending, error.CatalogPublicationProofPending } };
    try std.testing.expectError(error.CatalogPublicationProofPending, observe(&group, null));
    try std.testing.expectEqual(@as(usize, 3), group.reads);

    group = .{ .failures = &.{error.QuorumUnavailable} };
    try std.testing.expectError(error.QuorumUnavailable, coordinator.step(&group, 1));
    try std.testing.expectEqual(@as(usize, 1), group.reads);
    group = .{ .failures = &.{ error.PrefixChanged, error.PrefixChanged, error.PrefixChanged } };
    try std.testing.expectError(error.PrefixChanged, coordinator.step(&group, 2));
    try std.testing.expectEqual(@as(usize, 3), group.reads);
}

test "QuePaxa HTTP shared peer listener preserves the Raft route and headers" {
    const t = antfly.raft.transport;
    const Probe = struct {
        fn execute(_: *anyopaque, _: std.mem.Allocator, req: t.HttpRequest) !t.HttpResponse {
            if (std.mem.eql(u8, req.uri, t.Routes.quepaxa_peer)) return .{ .status = 202 };
            if (!std.mem.eql(u8, req.uri, t.Routes.raft_batch)) return .{ .status = 404 };
            if (!std.mem.eql(u8, req.header("x-antfly-raft-group-id") orelse "", "17") or
                !std.mem.eql(u8, req.header("x-antfly-raft-term") orelse "", "9") or
                !std.mem.eql(u8, req.header("x-antfly-raft-from-node-id") orelse "", "1") or
                !std.mem.eql(u8, req.header("x-antfly-raft-to-node-id") orelse "", "2")) return .{ .status = 400 };
            return .{ .status = 200 };
        }
    };
    var probe: Probe = .{};
    var listener = try t.HttpxRuntime.start(a, std.testing.io, .{ .ptr = &probe, .vtable = &.{ .execute = Probe.execute } });
    defer listener.deinit();
    var client = t.StdHttpExecutor.init(a, .{ .request_timeout_ms = 5000 });
    defer client.deinit();
    var wire: t.AbsoluteHttpExecutor = .{ .alloc = a, .base_uri = listener.base_uri, .inner = client.executor() };
    var raft = try wire.executor().execute(a, .{
        .method = .POST,
        .uri = t.Routes.raft_batch,
        .headers = &.{
            .{ .name = "x-antfly-raft-group-id", .value = "17" },
            .{ .name = "x-antfly-raft-term", .value = "9" },
            .{ .name = "x-antfly-raft-from-node-id", .value = "1" },
            .{ .name = "x-antfly-raft-to-node-id", .value = "2" },
        },
    });
    defer raft.deinit(a);
    try std.testing.expectEqual(@as(u16, 200), raft.status);
    var peer = try wire.executor().execute(a, .{ .method = .POST, .uri = t.Routes.quepaxa_peer });
    defer peer.deinit(a);
    try std.testing.expectEqual(@as(u16, 202), peer.status);
    try std.testing.expectEqual(@as(u64, 2), listener.requestCount());
    try std.testing.expectEqual(@as(u32, 32), listener.stats().max_connections);
}
