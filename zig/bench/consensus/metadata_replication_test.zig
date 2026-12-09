// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const antfly = @import("antfly");
const sm = antfly.raft.state_machine;
const Cluster = @import("http_cluster.zig").Cluster;
const a = std.testing.allocator;
const MetadataStore = antfly.metadata.ApplyStore;

fn metadataApplied(ctx: *anyopaque, id: u64) !u64 {
    const store: *MetadataStore = @ptrCast(@alignCast(ctx));
    return if (try store.latestCheckpoint(id)) |checkpoint| checkpoint.commit_index else 0;
}

test "QuePaxa HTTP catalog retries only proven non-application with the original command" {
    const retryUnapplied = antfly.metadata.quepaxa_catalog_http.TestDriver.retry;
    const Fake = struct {
        cut: ?u64 = 1,
        calls: usize = 0,
        failures: []const anyerror,
        prior_submission: bool = false,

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

    for ([_]bool{ false, true }) |prior_submission| {
        submitted = prior_submission;
        session = .{ .failures = &(@as([4]anyerror, @splat(error.MetadataMutationNotApplied))), .prior_submission = prior_submission };
        try std.testing.expectError(error.MetadataMutationNotApplied, retryUnapplied(&session, request, Fake.submit, .{ request, &command }));
        try std.testing.expectEqual(@as(usize, 4), session.calls);
        try std.testing.expectEqual(prior_submission, submitted);
    }
}

test "QuePaxa HTTP metadata recovers the table and range lifecycle on a surviving quorum" {
    const fixture = @import("http_cluster.zig");
    const catalog = antfly.metadata.quepaxa_catalog;
    const Catalog = catalog.Group(fixture.Group);
    const group = 41;
    const incarnation: antfly.metadata.MetadataClusterIncarnation = "11111111111111111111111111111111".*;
    const table: antfly.metadata.TableRecord = .{ .table_id = 7, .name = "docs", .min_ranges = 1 };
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
    const created_at = blk: {
        var store = try MetadataStore.init(a, .{ .root_dir = source_path });
        defer store.deinit();
        const proposer = &cluster.peers[0];
        try std.testing.expectError(error.MissingMetadataCheckpoint, Catalog.open(proposer, &store, .recover));
        var mounted = try Catalog.open(proposer, &store, .enroll);
        try std.testing.expectError(error.CatalogGenerationChanged, mounted.propose(1, create));
        try mounted.activate();
        try mounted.activate();
        try std.testing.expectError(error.ReservedCatalogActivation, mounted.propose(0, create));
        const cut = try mounted.readCut();
        const receipt = try mounted.proposeAfter(cut, 1, create);
        try std.testing.expectEqual(2, receipt.index);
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
        try std.testing.expectEqual(2, (try mounted.waitForApplied(created_at.receipt)).applied_index);
        const cut = try mounted.readCut();
        try std.testing.expectEqual(2, cut.index);
        try std.testing.expectEqualDeep(incarnation, (try store.getMetadataIncarnation(group)).?);
        const created = (try store.getTable(tmp, group, table.table_id)) orelse return error.MissingTable;
        try std.testing.expectEqualStrings(table.name, created.name);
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
        try std.testing.expectEqual(3, (try mounted.waitForApplied(receipt)).applied_index);
        break :blk receipt;
    };
    cluster.stop(1);
    try cluster.recover(1);
    var store = try MetadataStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var mounted = try Catalog.open(peer, &store, .recover);
    try std.testing.expectEqualDeep(drop_receipt, try mounted.propose(2, drop));
    try std.testing.expectEqual(3, (try mounted.waitForApplied(drop_receipt)).applied_index);
    try std.testing.expectError(error.RequestConflict, mounted.propose(2, create));
    var crossed = drop_receipt;
    crossed.prefix[0] ^= 1;
    try std.testing.expectError(error.WrongCatalogReceipt, mounted.waitForApplied(crossed));
    crossed = drop_receipt;
    crossed.incarnation[0] = '2';
    try std.testing.expectError(error.WrongCatalogReceipt, mounted.waitForApplied(crossed));
    try std.testing.expectEqual(3, (try store.latestCheckpoint(group)).?.commit_index);
    try std.testing.expectEqual(null, try store.getTable(tmp, group, table.table_id));
    try std.testing.expectEqual(null, try store.getRange(tmp, group, range_id));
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
    const cut = try mounted.readCut();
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
    try std.testing.expectError(error.WrongCatalogCut, mounted.propose(1, command));
    const Set = struct {
        fn decoder(peer: *fixture.Group, version: u16) void {
            peer.mutex.lockUncancelable(peer.io);
            defer peer.mutex.unlock(peer.io);
            peer.config.decoder_version = version;
        }
    };
    for (cluster.peers[0..2]) |*peer| Set.decoder(peer, catalog.hidden_placement_decoder_version);
    try std.testing.expectError(error.ApplicationDecoderUnavailable, mounted.proposeAfter(cut, 1, command));
    try std.testing.expectEqualDeep(cut, try mounted.readCut());

    Set.decoder(&cluster.peers[2], catalog.hidden_placement_decoder_version);
    const receipt = try mounted.proposeAfter(cut, 1, command);
    _ = try mounted.waitForApplied(receipt);
    // A decoder quorum grants no placement authority by itself.
    try std.testing.expect((try store.quepaxaPlacementGenesis(a, group, shard)) == null);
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

    const command: antfly.metadata.TransitionCommand = .{ .upsert_table = .{ .table_id = 7, .name = "owned" } };
    try std.testing.expectError(error.NotLeader, first.acquireWork());
    const initial = try first.claimWork(0);
    try std.testing.expectEqualDeep(initial, try first.claimWork(0));
    try std.testing.expectEqualDeep(initial, try first.acquireWork());
    const successor = try second.claimWork(initial.generation);
    try std.testing.expectError(error.NotLeader, first.publishWork(initial, 1, command));
    try std.testing.expectError(error.NotLeader, second.publishWork(initial, 1, command));
    const handback = try first.claimWork(successor.generation);
    try std.testing.expectEqual(initial.node, handback.node);
    try std.testing.expect(initial.generation < successor.generation and successor.generation < handback.generation);
    try std.testing.expectError(error.CatalogOwnerChanged, first.claimWork(0));
    try std.testing.expectError(error.NotLeader, first.publishWork(initial, 1, command));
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

    const command: antfly.metadata.TransitionCommand = .{ .upsert_table = .{ .table_id = 7, .name = "durable" } };
    var receipt: catalog.CommittedReceipt = undefined;
    for ([_]Voter.Genesis.Mode{ .provision, .recover }) |mode| {
        var genesis = try Voter.openDirectory(io, dir.dir, "replica", cfg, mode);
        defer genesis.deinit();
        try std.testing.expectError(error.ReplicaAlreadyOpen, Voter.openDirectory(io, dir.dir, "replica", cfg, .recover));
        var journal = try Wal.open(wal_path.ptr, .{ .backend = .lsm });
        defer journal.close();
        var log = try genesis.openLog(a, &journal);
        defer log.deinit();
        const peer_cfg: Peer.Config = .{ .key = @splat(71), .max_frame_bytes = 1 << 20, .request_timeout_ms = 2000 };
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
        if (mode == .provision) {
            try voter.catalog.activate();
            receipt = try voter.catalog.propose(1, command);
            try std.testing.expectEqual(null, try store.getTable(tmp, group, 7));
        } else {
            try std.testing.expectEqual(receipt.index, (try voter.catalog.waitForApplied(receipt)).applied_index);
            const row = (try store.getTable(tmp, group, 7)) orelse return error.MissingTable;
            try std.testing.expectEqualStrings("durable", row.name);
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
    const receipt = try source.publishWork(token, 1, .{ .apply_table_topology = .{ .create = .{
        .expected_transition_generation = 0,
        .table = .{ .table_id = 7, .name = "hosted", .min_ranges = 1 },
        .ranges = &.{.{ .group_id = 301, .range_id = 301, .table_id = 7, .start_key = "" }},
    } } });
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
    var admission = try client.fetchDecisionAdmission(uri, .{ .table_id = 7, .table_name = "hosted" }, null);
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
    hosts[0] = try Host.openOnRouter(a, io, profile, addresses[0].node_id, &addresses, roots[0], key, null, &cluster.routers[0]);
    try std.testing.expectEqual(receipt.index, (try hosts[0].?.voter.catalog.waitForApplied(receipt)).applied_index);
    try std.testing.expectEqualDeep(token, try hosts[0].?.voter.catalog.acquireWork());

    const name = "through-http";
    const definition = "{\"num_shards\":2}";
    try client.createTable(uri, name, definition);
    var first = try client.fetchLinearizableTableRoutingSnapshot(uri, name, null);
    defer first.deinit();
    try std.testing.expectEqual(1, first.value.tables.len);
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
    try std.testing.expectEqual(2, recreated.value.ranges.len);
    for (first.value.ranges) |prior| for (recreated.value.ranges) |current| {
        try std.testing.expect(prior.group_id != current.group_id);
    };
}

test "QuePaxa HTTP catalog runtime serves signed requests with an exclusive engine root" {
    const runtime = antfly.metadata.quepaxa_catalog_runtime;
    const Server = runtime.Server;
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
    var locks: [3]?std.Io.File = @splat(null);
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
        hosts[i] = try Server.Host.open(a, io, profile, peer.node_id, &peers, roots[i], key, null);
        const local: Server.Address = .{ .host = "127.0.0.1", .port = 0 };
        servers[i] = try Server.start(a, io, hosts[i].?, local, local, credentials);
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
        var socket = try @import("httpx").Socket.connect(peer.server.boundAddress().?, io);
        defer socket.close();
        try socket.setRecvTimeout(5000);
        const maximum = hosts[0].?.voter.catalog.peer.config.max_frame_bytes;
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
    const head = try client.fetchHeadWithBudget(leader_uri, null);
    try std.testing.expectEqual(group, head.metadata_group_id);
    try std.testing.expectEqualDeep(@as(?[32]u8, profile.incarnation), head.metadata_incarnation);
    var absent = try client.fetchLinearizableTableRoutingSnapshot(leader_uri, "signed", null);
    defer absent.deinit();
    try std.testing.expectEqual(0, absent.value.tables.len);
    try client.createTable(leader_uri, "signed", "{}");
    const wire = antfly.metadata.topology_protocol;
    try std.testing.expectEqual(wire.privacy_version, try client.storeRootActivatedVersion(leader_uri));
    try std.testing.expect(try client.storeRootSigningReadiness(leader_uri));
    try std.testing.expect(try client.schemaReaderReadiness(leader_uri));
    var registration: antfly.metadata.table_manager.StoreRecord = .{
        .store_id = 99,
        .node_id = 99,
        .reporter_incarnation = 8,
        .replica_root_incarnation = 17,
        .replica_root_public_key = @splat(7),
        .api_url = "http://data.local:8080",
        .failure_domain = "rack-1",
    };
    try client.upsertNode(leader_uri, try std.json.Stringify.valueAlloc(tmp, registration, .{}));
    const catalog = &hosts[0].?.voter.catalog;
    var conflict = registration;
    conflict.replica_root_public_key[0] ^= 1;
    const before_conflict = try catalog.readCut();
    try std.testing.expectError(error.InvalidNodeRegistrationRequest, client.upsertNode(leader_uri, try std.json.Stringify.valueAlloc(tmp, conflict, .{})));
    try std.testing.expectEqual(before_conflict.index, (try catalog.readCut()).index);
    const shutdown_node = try catalog.propose(101, .{ .request_node_shutdown = .{ .node_id = 99 } });
    _ = try catalog.waitForApplied(shutdown_node);
    registration.reporter_incarnation += 1;
    try client.upsertNode(leader_uri, try std.json.Stringify.valueAlloc(tmp, registration, .{}));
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
    const CatalogCall = @typeInfo(@TypeOf(antfly.metadata.http_client.MetadataHttpClient.readSystemCatalog)).@"fn".param_types[2].?;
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
    _ = client.withSettingAuthority(credentials.setting_authority_secret, credentials.setting_authority_issuer);
    try std.testing.expectError(error.GenerationPublicationNotFound, client.readSystemCatalog(follower_uri, parent_decision, 5000, null));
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
    progress = try client.reportNodeBaseline(leader_uri, registration.store_id, try std.json.Stringify.valueAlloc(tmp, baseline, .{}));
    try std.testing.expect(progress.activated);
    try std.testing.expectEqualDeep(replacement, progress.cursor);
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
    const capabilities = try client.fetchCapabilities(follower_uri, null);
    try std.testing.expect(capabilities.supportsCatalogRouting(antfly.metadata_api.catalog_routing_protocol_current));
    try std.testing.expectError(error.UnsupportedOperation, client.readSystemCatalog(follower_uri, .snapshot, 5000, null));
    var observed_route = try client.fetchTableRoutingSnapshot(follower_uri, "signed", null);
    defer observed_route.deinit();
    try std.testing.expectEqual(1, observed_route.value.tables.len);
    var compatibility = try client.fetchSnapshot(follower_uri);
    defer compatibility.deinit();
    try std.testing.expectEqual(1, compatibility.value.tables.len);
    var privacy_binding = try client.fetchPrivacyPolicyBinding(follower_uri, "signed", null);
    defer privacy_binding.deinit();
    try std.testing.expectEqualDeep(@as(?[32]u8, profile.incarnation), privacy_binding.value.metadata_incarnation);
    var projected = try client.fetchLinearizableTableRoutingSnapshot(follower_uri, "signed", null);
    defer projected.deinit();
    try std.testing.expectEqual(1, projected.value.tables.len);
    var admin = try client.fetchPagedSnapshot(follower_uri, true, false, null);
    defer admin.deinit();
    try std.testing.expectEqual(1, admin.value.tables.len);
    try std.testing.expectEqual(1, admin.value.ranges.len);
    try std.testing.expectEqual(projected.value.tables[0].table_id, admin.value.tables[0].table_id);
    try std.testing.expectEqual(group, admin.value.status.metadata_group_id);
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
    try std.testing.expectEqual(3, admin.value.stores[0].group_statuses[0].raft_term);
    try std.testing.expectEqualDeep(@as(?@TypeOf(replacement), replacement), try hosts[1].?.voter.catalog.store.reportCursor(group, registration.store_id));
    group_facts[0].raft_term = 4;
    try client.reportNodeHeartbeat(follower_uri, try std.json.Stringify.valueAlloc(tmp, report, .{}));
    const refreshed = (try hosts[1].?.voter.catalog.store.readStoreGroupFacts(a, group, registration.store_id)).?;
    defer antfly.metadata.table_manager.freeStore(a, refreshed);
    try std.testing.expectEqual(4, refreshed.group_statuses[0].raft_term);
    const readiness_cut = try hosts[1].?.voter.catalog.readCut();
    try std.testing.expectEqual(wire.privacy_version, try client.storeRootActivatedVersion(follower_uri));
    try std.testing.expectEqual(readiness_cut.index, (try hosts[1].?.voter.catalog.readCut()).index);
    try client.dropTable(follower_uri, "signed");

    try client.createTable(follower_uri, "placed", "{}");
    const survivor = &hosts[1].?.voter.catalog;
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
            if ((try survivor.reconcileInitialPlacements(null, .quepaxa)) == null)
                try std.testing.expect((try survivor.reconcileInitialPlacements(null, .quepaxa)) != null);
            try std.testing.expect((try survivor.store.relationReconciliationWork(group)).foreign_key_backfill == null);
            var unplaced = try client.fetchLinearizableSnapshot(follower_uri, null);
            defer unplaced.deinit();
            try std.testing.expectEqual(0, unplaced.value.placement_intents.len);
        }
    }
    const before_placement = try survivor.readCut();
    try std.testing.expectEqual(null, try survivor.reconcileInitialPlacements(null, .quepaxa));
    const after_placement = try survivor.readCut();
    try std.testing.expectEqual(before_placement.index + 1, after_placement.index);
    const peer_uri = try servers[2].?.baseUri(tmp);
    var placed = try client.fetchLinearizableSnapshot(peer_uri, null);
    defer placed.deinit();
    try std.testing.expectEqual(1, placed.value.ranges.len);
    try std.testing.expectEqual(3, placed.value.placement_intents.len);
    const shard = placed.value.ranges[0].group_id;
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
    try std.testing.expectEqual(after_placement.index, (try hosts[2].?.voter.catalog.reconcileInitialPlacements(null, .quepaxa)).?);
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
    try std.testing.expectEqual(after_removals.index, (try survivor.reconcileInitialPlacements(null, .raft)).?);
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

    // Reconcile from either survivor after the original voter has stopped.
    // The receiving voter may need several bounded local proof slices before
    // it can durably apply the same publication.
    var prefer_gc = false;
    const live_peer = &hosts[2].?.voter.catalog;
    for (0..64) |round| {
        const now = @as(u64, @intCast(std.Io.Clock.awake.now(io).nanoseconds));
        const worker = if (round % 2 == 0) survivor else live_peer;
        _ = worker.reconcileRelations(&prefer_gc, now) catch |err| switch (err) {
            error.CatalogPublicationProofPending => continue,
            else => return err,
        };
        const work = try worker.store.relationReconciliationWork(group);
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
        const successor = try b.claim(grant.generation);
        try std.testing.expectEqual(prefix + 1, successor.generation);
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
    cluster.stop(0);
    try cluster.recover(0);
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
    const hash = antfly.metadata.job_state.digest(active);
    try std.testing.expectError(error.NotLeader, second.persistence().compareExchange(key, &hash, done, grant.generation));
    const current = try second.claim(0);
    try std.testing.expectEqual(cut + 1, current.generation);
    try std.testing.expectEqual(grant.node, current.node);
    try std.testing.expectError(error.NotLeader, second.persistence().compareExchange(key, &hash, done, grant.generation));
    try std.testing.expect(try second.persistence().compareExchange(key, &hash, done, current.generation));
    try std.testing.expectEqualStrings(done, (try second.persistence().get(work, key)) orelse return error.MissingJob);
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
