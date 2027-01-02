// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const antfly = @import("antfly");
const fixture = @import("http_cluster.zig");
const Cluster = fixture.Cluster;
const transport = antfly.raft.transport;
const sm = antfly.raft.state_machine;
const Log = fixture.Log;
const Group = fixture.Group;
const members = fixture.members;
const group_id = 162;
const a = std.testing.allocator;

fn applied(ctx: *anyopaque, id: u64) !u64 {
    const store: *antfly.data.RaftApplyStore = @ptrCast(@alignCast(ctx));
    return if (try store.latestBatch(id)) |batch| batch.commit_index else 0;
}

fn expectRejected(http: *transport.StdHttpExecutor, endpoint: []const u8, key: [32]u8, from: u64, to: u64, status: u16) !void {
    const wire = Log.PeerProtocol;
    const frame = try wire.encode(a, &key, 4096, .{
        .from = from,
        .to = to,
        .slot = .{ .group = group_id, .configuration = 1, .index = 1 },
        .message = .lookup,
    });
    defer a.free(frame);
    var reply = try http.executor().execute(a, .{ .method = .POST, .uri = endpoint, .body = frame });
    defer reply.deinit(a);
    try std.testing.expectEqual(status, reply.status);
}

test "QuePaxa HTTP peer startup unwinds each allocation failure" {
    const Check = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var executor: transport.StdHttpExecutor = undefined;
            try antfly.replication.transport.initPeerExecutor(&executor, alloc, 1 << 20);
            defer executor.deinit();
            try std.testing.expect(executor.cfg.resolve_before_connect);
            try std.testing.expectEqual(1 << 20, executor.cfg.max_response_bytes);
        }
    };
    try std.testing.checkAllAllocationFailures(a, Check.run, .{});
}

test "QuePaxa HTTP peers reuse independent connections across cancellation without replay" {
    const http = transport.http_common;
    const App = struct {
        entered: std.Io.Event = .unset,
        release: std.Io.Event = .unset,

        fn execute(ptr: *anyopaque, allocator: std.mem.Allocator, req: http.HttpRequest) !http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (std.mem.eql(u8, req.body, "slow")) {
                self.entered.set(std.testing.io);
                try self.release.waitTimeout(std.testing.io, .{ .duration = .{ .raw = .fromSeconds(15), .clock = .awake } });
            }
            return .{ .status = 200, .body = try allocator.dupe(u8, req.body) };
        }

        fn submit(executor: http.RequestExecutor, uri: []const u8, body: []const u8, cancel: ?*const http.RequestCancellation, tracker: ?*http.RequestDeliveryTracker) !void {
            var reply = try executor.execute(a, .{ .uri = uri, .method = .POST, .body = body, .cancellation = cancel, .delivery_tracker = tracker, .timeout_ms = 5000 });
            defer reply.deinit(a);
            try std.testing.expectEqual(200, reply.status);
            try std.testing.expectEqualStrings(body, reply.body);
        }
    };
    var app = App{};
    var listener = try antfly.quepaxa.PeerListener.start(a, std.testing.io, .{ .ptr = &app, .vtable = &.{ .execute = App.execute } });
    defer listener.deinit();
    defer app.release.set(std.testing.io);
    const uri = try std.mem.concat(a, u8, &.{ listener.base_uri, antfly.quepaxa.peer_route });
    defer a.free(uri);
    var owner: transport.StdHttpExecutor = undefined;
    try antfly.replication.transport.initPeerExecutor(&owner, a, 1 << 20);
    defer owner.deinit();
    const executor = owner.executor();
    try std.testing.expect(executor.supportsConcurrentRequests());
    try App.submit(executor, uri, "first", null, null);
    try App.submit(executor, uri, "second", null, null);
    const pool = &owner.resolved_client.pool;
    try std.testing.expectEqual(1, pool.idleCount());

    var cancellation: http.RequestCancellation = .{};
    var tracker: http.RequestDeliveryTracker = .{};
    var pending = try std.testing.io.concurrent(App.submit, .{ executor, uri, "slow", &cancellation, &tracker });
    defer _ = pending.cancel(std.testing.io) catch {};
    try app.entered.waitTimeout(std.testing.io, .{ .duration = .{ .raw = .fromSeconds(3), .clock = .awake } });
    try App.submit(executor, uri, "independent", null, null);
    try std.testing.expectEqual(1, pool.activeCount());
    try std.testing.expectEqual(1, pool.idleCount());
    cancellation.cancel();
    try std.testing.expectError(error.Cancelled, pending.await(std.testing.io));
    try std.testing.expectEqual(http.RequestDeliveryTracker.State.may_have_been_sent, tracker.load());
    try std.testing.expectEqual(0, pool.activeCount());
    try std.testing.expectEqual(1, pool.idleCount());
    app.release.set(std.testing.io);
    try App.submit(executor, uri, "next", null, null);
    try std.testing.expectEqual(5, listener.requestCount());
}

test "QuePaxa HTTP timed peer call reclaims its worker budget after timeout and cancellation" {
    const Slow = struct {
        entered: std.Io.Event = .unset,
        release: std.Io.Event = .unset,

        fn execute(ptr: *anyopaque, _: std.mem.Allocator, _: transport.http_common.HttpRequest) !transport.http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.entered.set(std.testing.io);
            try self.release.waitTimeout(std.testing.io, .{ .duration = .{ .raw = .fromSeconds(10), .clock = .awake } });
            return .{ .status = 204 };
        }
    };
    var cluster: Cluster = undefined;
    try cluster.init(group_id);
    defer cluster.deinit();
    var executor: transport.StdHttpExecutor = undefined;
    try antfly.replication.transport.initPeerExecutor(&executor, a, 1 << 20);
    defer executor.deinit();
    // One controller, one HTTPX request and its watchdog. A stranded
    // task would prevent the next probe from using the same budget.
    executor.io_impl.concurrent_limit = .limited(3);
    const peer = &cluster.peers[0];
    peer.transport = executor.executor();
    try std.testing.expectEqual(0, try peer.probeVoter(members[1]));

    var slow: Slow = .{};
    var listener = transport.StdHttpListener.init(a, .{ .serve_in_connection_threads = true }, .{ .ptr = &slow, .vtable = &.{ .execute = Slow.execute } });
    defer listener.deinit();
    defer slow.release.set(std.testing.io);
    try listener.start();
    const uri = try listener.baseUri(a);
    defer a.free(uri);
    peer.config.endpoints[2] = uri;
    peer.config.request_timeout_ms = 500;
    try std.testing.expectError(error.Timeout, peer.probeVoter(members[2]));
    try std.testing.expect(slow.entered.isSet());
    try std.testing.expectEqual(0, try peer.probeVoter(members[1]));

    slow.entered.reset();
    peer.config.request_timeout_ms = 5000;
    var pending = try std.testing.io.concurrent(Group.probeVoter, .{ peer, members[2] });
    defer _ = pending.cancel(std.testing.io) catch {};
    try slow.entered.waitTimeout(std.testing.io, .{ .duration = .{ .raw = .fromSeconds(3), .clock = .awake } });
    try std.testing.expectError(error.Canceled, pending.cancel(std.testing.io));
    try std.testing.expectEqual(0, try peer.probeVoter(members[1]));
}

test "QuePaxa HTTP decoder activation requires every protected voter" {
    var cluster: Cluster = undefined;
    try cluster.init(group_id);
    defer cluster.deinit();

    const setVersion = struct {
        fn run(peer: *Group, version: u16) void {
            peer.mutex.lockUncancelable(peer.io);
            defer peer.mutex.unlock(peer.io);
            peer.config.decoder_version = version;
        }
    }.run;
    setVersion(&cluster.peers[0], 45);
    setVersion(&cluster.peers[1], 45);
    setVersion(&cluster.peers[2], 43);
    try cluster.peers[0].requireDecoderVersion(43);
    try std.testing.expectEqual(.incompatible, try cluster.peers[0].decoderSupport(45));
    // The old quorum is current, but replacing the second voter would leave
    // the only other retained voter below the decoder floor.
    const retained = [_]u64{ members[0], members[2] };
    try cluster.peers[0].requireDecoderQuorum(45);
    try std.testing.expectEqual(.incompatible, try cluster.peers[0].decoderQuorumSupportAmong(45, &retained));
    try std.testing.expectError(error.ApplicationDecoderUnavailable, cluster.peers[0].requireDecoderQuorumAmong(45, &retained));
    try std.testing.expectError(error.ApplicationDecoderUnavailable, cluster.peers[0].requireDecoderVersion(45));
    setVersion(&cluster.peers[2], 45);
    try std.testing.expectEqual(.supported, try cluster.peers[0].decoderSupport(45));
    try cluster.peers[0].requireDecoderVersion(45);
    cluster.stop(1);
    try std.testing.expectEqual(.unavailable, try cluster.peers[0].decoderSupport(45));
    try std.testing.expectEqual(.supported, try cluster.peers[0].decoderQuorumSupportAmong(45, &retained));
    try std.testing.expectEqual(.unavailable, try cluster.peers[0].decoderQuorumSupportAmong(45, members[0..2]));
    try std.testing.expectError(error.ApplicationDecoderUnavailable, cluster.peers[0].requireDecoderVersion(45));
    // A known incompatibility is conclusive even when a different
    // member cannot be reached. The result must not depend on voter order.
    setVersion(&cluster.peers[2], 43);
    try std.testing.expectEqual(.incompatible, try cluster.peers[0].decoderSupport(45));
    try std.testing.expectEqual(.incompatible, try cluster.peers[0].decoderQuorumSupportAmong(45, &members));
    setVersion(&cluster.peers[2], 45);
    setVersion(&cluster.peers[0], 43);
    try std.testing.expectEqual(.incompatible, try cluster.peers[2].decoderSupport(45));
}

test "QuePaxa HTTP repeats a truncated capability probe within budget but never replays a vote" {
    const H = transport.http_common;
    const Link = struct {
        inner: H.RequestExecutor,
        key: [32]u8,
        calls: [members.len]usize = @splat(0),
        mode: enum { deliver, truncate_twice, expire, reject } = .deliver,
        frames: [2][32]u8 = undefined,
        timeouts: [2]u32 = undefined,

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: H.HttpRequest) !H.HttpResponse {
            const link: *@This() = @ptrCast(@alignCast(ptr));
            const frame = try Log.PeerProtocol.decode(&link.key, 1 << 20, req.body);
            const voter = std.mem.indexOfScalar(u64, &members, frame.to) orelse return error.UnknownVoter;
            // Each voter has one worker. Its retry runs inline, and all workers
            // join before this fixture is inspected or reused.
            const attempt = link.calls[voter];
            link.calls[voter] += 1;
            if (link.mode == .reject) return .{ .status = 503 };
            if (link.mode == .expire) {
                try std.testing.io.sleep(.fromMilliseconds(3), .awake);
                return error.UpstreamResponseTruncated;
            }
            if (voter != 1) return link.inner.execute(alloc, req);
            if (attempt < link.frames.len) {
                std.crypto.hash.sha2.Sha256.hash(req.body, &link.frames[attempt], .{});
                link.timeouts[attempt] = req.timeout_ms.?;
            }
            var response = try link.inner.execute(alloc, req);
            if (attempt != 0 and link.mode != .truncate_twice) return response;
            response.deinit(alloc);
            return error.UpstreamResponseTruncated;
        }

        fn concurrent(_: *const anyopaque) bool {
            return true;
        }

        fn expectProbeRetry(link: *const @This()) !void {
            try std.testing.expectEqualSlices(usize, &.{ 0, 2, 1 }, &link.calls);
            try std.testing.expectEqualSlices(u8, &link.frames[0], &link.frames[1]);
            try std.testing.expect(link.timeouts[1] > 0 and link.timeouts[1] <= link.timeouts[0]);
        }
    };

    var cluster: Cluster = undefined;
    try cluster.init(group_id);
    defer cluster.deinit();
    for (&cluster.peers) |*member| {
        member.mutex.lockUncancelable(member.io);
        defer member.mutex.unlock(member.io);
        member.config.decoder_version = 45;
    }
    const peer = &cluster.peers[0];
    const upstream = peer.transport;
    const initial: Link = .{ .inner = upstream, .key = peer.log.config.peerKey(peer.config.key) };
    var link = initial;
    peer.transport = .{ .ptr = &link, .vtable = &.{ .execute = Link.execute, .supports_concurrent_requests = Link.concurrent } };
    defer peer.transport = upstream;

    try peer.requireDecoderVersion(45);
    try link.expectProbeRetry();
    link = initial;
    link.mode = .truncate_twice;
    try std.testing.expectError(error.ApplicationDecoderUnavailable, peer.requireDecoderVersion(45));
    try link.expectProbeRetry();
    link = initial;
    link.mode = .reject;
    try std.testing.expectError(error.ApplicationDecoderUnavailable, peer.requireDecoderVersion(45));
    try std.testing.expectEqualSlices(usize, &.{ 0, 1, 1 }, &link.calls);
    link = initial;
    link.mode = .expire;
    peer.config.request_timeout_ms = 1;
    try std.testing.expectError(error.ApplicationDecoderUnavailable, peer.requireDecoderVersion(45));
    try std.testing.expectEqualSlices(usize, &.{ 0, 1, 1 }, &link.calls);

    peer.config.request_timeout_ms = 2000;
    link = initial;
    var rng = std.Random.DefaultPrng.init(41);
    var proposal = try peer.log.proposeWithPayload(1, Log.digest(1, "value"), 1, "value");
    try std.testing.expectError(error.UpstreamResponseTruncated, peer.vote(1, try proposal.request(1, rng.random())));
    try std.testing.expectEqualSlices(usize, &.{ 0, 1, 0 }, &link.calls);
}

test "QuePaxa HTTP context activation requires fresh capability evidence from every voter" {
    var cluster: Cluster = undefined;
    try cluster.init(group_id);
    defer cluster.deinit();

    const table = antfly.data.quepaxa_table;
    const setCapabilities = struct {
        fn run(peer: *Group, mask: u64) void {
            peer.mutex.lockUncancelable(peer.io);
            defer peer.mutex.unlock(peer.io);
            peer.config.decoder_version = table.generation_successor_decoder_version;
            peer.config.read_capabilities = mask;
        }
    }.run;
    const installed = table.linked_storage_capabilities;
    const proposer = &cluster.peers[0];
    for (&cluster.peers) |*peer| setCapabilities(peer, installed);
    try std.testing.expectError(error.ReadCapabilityUnavailable, proposer.requireAllCapabilities(0));
    try proposer.requireAllCapabilities(installed);
    const guarded = table.guarded_vector_capability | table.model_rotation_capability | table.ordered_repair_capability;
    for (&cluster.peers) |*peer| {
        // A voter can support the newest snapshot codec yet lack one apply
        // capability. Neither a previous success nor a majority is sufficient.
        for ([_]u64{ table.context_capability, table.model_rotation_capability, table.ordered_repair_capability, table.guarded_vector_capability }) |missing| {
            const required = if (missing == table.context_capability) installed else guarded;
            setCapabilities(peer, installed & ~missing);
            try proposer.requireDecoderVersion(table.generation_successor_decoder_version);
            try std.testing.expectError(error.ReadCapabilityUnavailable, proposer.requireAllCapabilities(required));
            setCapabilities(peer, installed);
            try proposer.requireAllCapabilities(required);
            if (missing == table.context_capability) try proposer.requireAllCapabilities(table.context_capability);
        }
    }
    cluster.stop(2);
    try proposer.requireDecoderQuorum(table.generation_successor_decoder_version);
    try std.testing.expectError(error.ReadCapabilityUnavailable, proposer.requireAllCapabilities(table.context_capability));
    try std.testing.expectError(error.ReadCapabilityUnavailable, proposer.requireAllCapabilities(guarded));
}

test "QuePaxa HTTP excludes voters preparing to drain from overlapping maintenance" {
    var cluster: Cluster = undefined;
    try cluster.init(group_id);
    defer cluster.deinit();
    for (&cluster.peers) |*peer| {
        peer.mutex.lockUncancelable(peer.io);
        peer.config.decoder_version = 45;
        peer.mutex.unlock(peer.io);
    }

    const draining = &cluster.peers[0];
    const contender = &cluster.peers[1];
    try draining.beginMaintenanceDrain();
    try std.testing.expectError(error.MaintenanceDrainInProgress, draining.beginMaintenanceDrain());
    try std.testing.expectError(error.ApplicationDecoderUnavailable, contender.beginMaintenanceDrain());

    // Both remain able to vote, and failure clears the contender's mark.
    try contender.requireDecoderVersion(45);
    var rng = std.Random.DefaultPrng.init(35);
    try std.testing.expectEqual(@as(u64, 1), try contender.submit(71, "before drain", rng.random(), 64));
    cluster.stop(0);
    try std.testing.expectError(error.ApplicationDecoderUnavailable, contender.beginMaintenanceDrain());
    try std.testing.expectEqual(@as(u64, 2), try contender.submit(72, "during drain", rng.random(), 64));
    try std.testing.expectError(error.ApplicationDecoderUnavailable, cluster.peers[2].beginMaintenanceDrain());
}

test "QuePaxa HTTP finishes a voter snapshot after the donor replaces its generation" {
    const io = std.testing.io;
    const http = transport.http_common;
    var cluster: Cluster = undefined;
    try cluster.initGroups(group_id, 31, true, members, null);
    defer cluster.deinit();
    const donor = &cluster.peers[0];
    const receiver = &cluster.peers[1];
    const full = donor.log;
    try full.catchUp(members[2], try full.slot(1), Log.digest(1, "first"), 1, "first");
    try full.catchUp(members[2], try full.slot(2), Log.digest(2, "second"), 2, "second");

    var old = std.testing.tmpDir(.{});
    defer old.cleanup();
    var newer = std.testing.tmpDir(.{});
    defer newer.cleanup();
    const Snapshot = struct {
        const image_name = Group.compaction_snapshot_name;
        fn stage(dir: std.Io.Dir, sub_path: []const u8, original: *Log, index: u64, image: []const u8, key: [32]u8, journal: *antfly.wal.WAL) !Log {
            try dir.writeFile(std.testing.io, .{ .sub_path = image_name, .data = image });
            const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/wal", .{sub_path}, 0);
            defer a.free(path);
            journal.* = try antfly.wal.WAL.open(path, .{ .backend = .lsm });
            errdefer journal.close();
            const anchor: @FieldType(Log.Compaction, "snapshot") = .{ .index = index, .hash = try original.prefixHash(index) };
            const compaction: Log.Compaction = .{ .snapshot = anchor, .key = key };
            const cut = try original.writeCompactedVoter(a, journal, compaction);
            var log = try Log.recoverCompactedVoter(a, journal, original.config, cut, compaction);
            errdefer log.deinit();
            try log.confirmCompactedApplication(anchor);
            return log;
        }
    };
    const bytes: [512]u8 = @splat(91);
    const replacement: [512]u8 = @splat(73);
    const key = full.config.peerKey(donor.config.key);
    var old_wal: antfly.wal.WAL = undefined;
    var old_log = try Snapshot.stage(old.dir, &old.sub_path, full, 1, &bytes, key, &old_wal);
    defer old_wal.close();
    defer old_log.deinit();
    var newer_wal: antfly.wal.WAL = undefined;
    var newer_log = try Snapshot.stage(newer.dir, &newer.sub_path, full, 2, &replacement, key, &newer_wal);
    defer newer_wal.close();
    defer newer_log.deinit();

    donor.mutex.lockUncancelable(io);
    donor.log = &old_log;
    donor.voter_snapshot_dir = old.dir;
    donor.mutex.unlock(io);
    defer {
        donor.closeVoterSnapshotTransfers();
        donor.mutex.lockUncancelable(io);
        donor.log = full;
        donor.voter_snapshot_dir = null;
        donor.mutex.unlock(io);
    }

    const Rotate = struct {
        transport: http.RequestExecutor,
        donor: *Group,
        old: std.Io.Dir,
        replacement_dir: std.Io.Dir,
        replacement_log: *Log,
        rotated: bool = false,
        key: [32]u8,
        shortened_expiry: ?i96 = null,
        renewed_expiry: ?i96 = null,
        replayed: bool = false,

        fn request(ptr: *anyopaque, alloc: std.mem.Allocator, req: http.HttpRequest) !http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var reply = try self.transport.execute(alloc, req);
            errdefer reply.deinit(alloc);
            const transfer = &self.donor.voter_snapshot_transfers[1];
            transfer.mutex.lockUncancelable(std.testing.io);
            defer transfer.mutex.unlock(std.testing.io);
            if (!self.rotated and reply.status == 200) {
                self.donor.mutex.lockUncancelable(std.testing.io);
                self.donor.log = self.replacement_log;
                self.donor.voter_snapshot_dir = self.replacement_dir;
                self.donor.mutex.unlock(std.testing.io);
                try self.old.deleteFile(std.testing.io, Snapshot.image_name);
                // Model time passing during a long transfer without sleeping.
                transfer.image.?.expires_ns -= 30 * std.time.ns_per_s;
                self.shortened_expiry = transfer.image.?.expires_ns;
                self.rotated = true;
            } else if (self.renewed_expiry == null) {
                try std.testing.expect(transfer.image.?.expires_ns > self.shortened_expiry.?);
                self.renewed_expiry = transfer.image.?.expires_ns;
                // The next attempt must resume at the first unconfirmed byte.
                return error.HandoffUnavailable;
            } else if (!self.replayed) {
                const frame = try Log.PeerProtocol.decode(&self.key, Log.PeerProtocol.handoff_piece_overhead + 64, req.body);
                try std.testing.expectEqual(@as(u64, 64), frame.message.voter_snapshot_chunk.offset);
                try std.testing.expectEqual(self.renewed_expiry.?, transfer.image.?.expires_ns);
                try std.testing.expectEqual(@as(u64, 128), transfer.image.?.sent_until);
                self.replayed = true;
            }
            return reply;
        }
    };
    var offer = (try receiver.voterSnapshotDonor(a, members[0], .{})) orelse return error.MissingApplicationSnapshot;
    try std.testing.expectEqual(1, offer.snapshot.index);
    var rotate: Rotate = .{
        .transport = offer.history.transfer.transport,
        .donor = donor,
        .old = old.dir,
        .replacement_dir = newer.dir,
        .replacement_log = &newer_log,
        .key = offer.history.transfer.key,
    };
    offer.history.transfer.transport = .{ .ptr = &rotate, .vtable = &.{ .execute = Rotate.request } };
    offer.history.transfer.max_bytes = Log.PeerProtocol.handoff_piece_overhead + 64;
    var recipient = std.testing.tmpDir(.{});
    defer recipient.cleanup();
    var generation = std.testing.tmpDir(.{});
    defer generation.cleanup();
    try std.testing.expectError(error.HandoffUnavailable, offer.stageSnapshot(a, io, recipient.dir, generation.dir));
    try std.testing.expectError(error.FileNotFound, generation.dir.access(io, Snapshot.image_name, .{}));
    try offer.stageSnapshot(a, io, recipient.dir, generation.dir);
    const file = try generation.dir.openFile(io, Snapshot.image_name, .{});
    defer file.close(io);
    try std.testing.expect(rotate.rotated and rotate.replayed);
    var received: [bytes.len]u8 = undefined;
    try std.testing.expectEqual(bytes.len, try file.readPositionalAll(io, &received, 0));
    try std.testing.expectEqualSlices(u8, &bytes, &received);
    const other = try cluster.peers[2].voterHistoryClient(members[0], offer.snapshot.index, .{});
    try std.testing.expect(!try other.downloadSnapshot(a, io, file));
    const selected = (try receiver.voterSnapshotDonor(a, members[0], .{})) orelse return error.MissingApplicationSnapshot;
    try std.testing.expectEqual(2, selected.snapshot.index);
    const transfer = &donor.voter_snapshot_transfers[1];
    transfer.mutex.lockUncancelable(io);
    transfer.image.?.expires_ns = 0;
    transfer.mutex.unlock(io);
    donor.pruneVoterSnapshotTransfers();
    try std.testing.expect(transfer.image == null);
}

test "QuePaxa HTTP voter repair resumes only a matching checkpoint and enrollment" {
    const io = std.testing.io;
    const http = transport.http_common;
    const Wire = Log.PeerProtocol;
    const Donor = struct {
        const key: [32]u8 = @splat(11);
        const limit = 1024;
        image: [32]u8 = @splat(22),
        offsets: [16]u64 = undefined,
        count: usize = 0,
        interrupt: bool = true,

        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const frame = try Wire.decode(&key, limit, request.body);
            const chunk = frame.message.voter_snapshot_chunk;
            self.offsets[self.count] = chunk.offset;
            self.count += 1;
            const unavailable = chunk.image_id != null and !std.meta.eql(chunk.image_id.?, self.image);
            if (chunk.offset != 0 and !unavailable and self.interrupt) return error.HandoffUnavailable;
            return .{ .status = 200, .body = try Wire.encode(alloc, &key, limit, .{
                .from = frame.to,
                .to = frame.from,
                .slot = frame.slot,
                .correlation = try Wire.tag(request.body),
                .message = if (unavailable) .handoff_snapshot_unavailable else .{ .handoff_snapshot_piece = .{
                    .image_id = self.image,
                    .total = 64,
                    .offset = chunk.offset,
                    .bytes = &self.image,
                } },
            }) };
        }
    };
    var remote: Donor = .{};
    var offer: Group.VoterSnapshotDonor = .{
        .snapshot = .{ .index = 7, .hash = @splat(1) },
        .history = .{
            .upper = 7,
            .config = .{ .node = members[0], .group = group_id, .epoch = 1, .members = members, .application = 31, .ordered_membership = true, .incarnation = @splat(1) },
            .transfer = .{
                .group = group_id,
                .epoch = 1,
                .donor = members[0],
                .receiver = members[1],
                .key = Donor.key,
                .endpoint = "http://donor.test",
                .transport = .{ .ptr = &remote, .vtable = &.{ .execute = Donor.execute } },
                .max_bytes = Donor.limit,
                .timeout_ms = 5000,
            },
        },
    };
    var root = std.testing.tmpDir(.{});
    defer root.cleanup();
    var target = std.testing.tmpDir(.{});
    defer target.cleanup();
    // Neither a different prefix at the same index nor a new incarnation
    // can consume partial bytes from the previous attempt.
    for (0..3) |i| {
        if (i == 1) offer.snapshot.hash = @splat(2);
        if (i == 2) offer.history.config.incarnation = @splat(2);
        remote.count = 0;
        try std.testing.expectError(error.HandoffUnavailable, offer.stageSnapshot(a, io, root.dir, target.dir));
        try std.testing.expectEqualSlices(u64, &.{ 0, 32 }, remote.offsets[0..remote.count]);
        try std.testing.expectError(error.FileNotFound, target.dir.access(io, Group.compaction_snapshot_name, .{}));
    }
    offer.history.transfer.context.deadline_ns = 0;
    try std.testing.expectError(error.DeadlineExceeded, offer.stageSnapshot(a, io, root.dir, target.dir));
    offer.history.transfer.context = .{};
    // Another voter at the same cut can have different physical bytes.
    // It declines the old image ID and supplies an entirely new image.
    offer.history.config.node = members[2];
    offer.history.transfer.donor = members[2];
    remote.image = @splat(33);
    remote.interrupt = false;
    remote.count = 0;
    try offer.stageSnapshot(a, io, root.dir, target.dir);
    try std.testing.expectEqualSlices(u64, &.{ 32, 0, 32 }, remote.offsets[0..remote.count]);
    const file = try target.dir.openFile(io, Group.compaction_snapshot_name, .{});
    defer file.close(io);
    var received: [64]u8 = undefined;
    try std.testing.expectEqual(received.len, try file.readPositionalAll(io, &received, 0));
    try std.testing.expectEqualSlices(u8, &(remote.image ++ remote.image), &received);
}

test "QuePaxa HTTP streams compacted history to a voter in the same epoch" {
    var phase: []const u8 = "fixture setup";
    errdefer std.debug.print("voter history page test failed during {s}\n", .{phase});
    var cluster: Cluster = undefined;
    try cluster.initGroups(group_id, 31, true, members, null);
    defer cluster.deinit();
    const bound = Log.slotBoundRequest(1, 100);
    const chosen = Log.slotBoundDigest(bound, "prunable command");
    const boundary = Log.digest(101, "snapshot boundary");
    const donor = &cluster.peers[1];
    try donor.log.catchUp(members[2], try donor.log.slot(1), chosen, bound, "prunable command");
    try donor.log.catchUp(members[2], try donor.log.slot(2), boundary, 101, "snapshot boundary");
    const options: Log.Compaction = .{ .snapshot = .{ .index = 2, .hash = try donor.log.prefixHash(2) }, .key = @splat(29) };
    var compacted_dir = std.testing.tmpDir(.{});
    defer compacted_dir.cleanup();
    const compacted_path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/wal", .{compacted_dir.sub_path}, 0);
    defer a.free(compacted_path);
    var compacted_wal = try antfly.wal.WAL.open(compacted_path, .{ .backend = .lsm });
    defer compacted_wal.close();
    const cut = try donor.log.writeCompactedVoter(a, &compacted_wal, options);
    var compacted = try Log.recoverCompactedVoter(a, &compacted_wal, donor.log.config, cut, options);
    defer compacted.deinit();
    try compacted.confirmCompactedApplication(cut);
    const tail_storage: [128]u8 = @splat('t');
    const tail_body = tail_storage[0..];
    const tail = Log.digest(102, tail_body);
    try compacted.catchUp(members[2], try compacted.slot(3), tail, 102, tail_body);
    for (4..34) |index| {
        const id = 100 + index;
        try compacted.catchUp(members[2], try compacted.slot(index), Log.digest(id, "after the snapshot"), id, "after the snapshot");
    }
    const full_log = donor.log;
    donor.mutex.lockUncancelable(donor.io);
    donor.log = &compacted;
    donor.mutex.unlock(donor.io);
    defer {
        donor.mutex.lockUncancelable(donor.io);
        donor.log = full_log;
        donor.mutex.unlock(donor.io);
    }

    cluster.stop(0);
    const receiver = &cluster.peers[0];
    const client = try receiver.voterHistoryClient(members[1], cut.index, .{});
    phase = "single-entry history";
    const archived = try client.compactedVoterHistoryEntry(a, 1);
    defer archived.deinit(a);
    try std.testing.expectEqual(.slot_bound, archived.payload.compacted);
    try std.testing.expectEqual(chosen, archived.value);
    try std.testing.expectError(error.WrongSlot, client.compactedVoterHistoryEntry(a, cut.index + 1));
    const wire = Log.PeerProtocol;
    phase = "mixed history page";
    var mixed = try receiver.voterHistoryClient(members[1], 3, .{});
    {
        var page = try mixed.transfer.voterHistoryRange(a, 1, 3);
        defer page.deinit(a);
        try std.testing.expectEqual(3, page.entries.count);
        const first = try page.next(group_id, 1);
        const second = try page.next(group_id, 2);
        const third = try page.next(group_id, 3);
        try std.testing.expectEqual(chosen, first.value);
        try std.testing.expectEqual(boundary, second.value);
        try std.testing.expectEqual(tail, third.value);
        try std.testing.expectEqual(.slot_bound, first.payload.compacted);
        try std.testing.expectEqualStrings("snapshot boundary", second.payload.command.bytes());
        try std.testing.expectEqualStrings(tail_body, third.payload.command.bytes());
    }
    // This budget fits a single command but omits its range-entry framing.
    phase = "byte-limited page and single-entry fallback";
    mixed.transfer.max_bytes = wire.range_frame_overhead + 55 + tail_body.len;
    try std.testing.expectError(error.HandoffHistoryEntryExceedsRange, mixed.transfer.voterHistoryRange(a, 3, 3));
    {
        var stream = mixed.stream();
        defer stream.deinit(a);
        try std.testing.expectEqual(chosen, (try stream.compactedVoterHistoryEntry(a, 1)).value);
        try std.testing.expectEqual(boundary, (try stream.compactedVoterHistoryEntry(a, 2)).value);
        const third = try stream.compactedVoterHistoryEntry(a, 3);
        defer third.deinit(a);
        try std.testing.expectEqual(tail, third.value);
        try std.testing.expectEqualStrings(tail_body, third.payload.command.bytes());
    }

    const key = donor.log.config.peerKey(donor.config.key);
    const Trace = struct {
        upstream: transport.http_common.RequestExecutor,
        key: [32]u8,
        reject: bool,
        pages: usize = 0,
        singles: usize = 0,

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: transport.http_common.HttpRequest) !transport.http_common.HttpResponse {
            const trace: *@This() = @ptrCast(@alignCast(ptr));
            const frame = try wire.decode(&trace.key, 1 << 20, req.body);
            switch (frame.message) {
                .voter_history_range => {
                    trace.pages += 1;
                    if (trace.reject) return .{ .status = 400 };
                },
                .voter_history_lookup => trace.singles += 1,
                else => return error.UnexpectedPeerMessage,
            }
            return trace.upstream.execute(alloc, req);
        }
    };
    phase = "rejected page does not downgrade to single lookups";
    for ([_]bool{ false, true }) |reject| {
        var traced = try receiver.voterHistoryClient(members[1], 33, .{});
        var trace: Trace = .{ .upstream = traced.transfer.transport, .key = key, .reject = reject };
        traced.transfer.transport = .{ .ptr = &trace, .vtable = &.{ .execute = Trace.execute } };
        var stream = traced.stream();
        defer stream.deinit(a);
        if (reject) {
            try std.testing.expectError(error.HandoffUnavailable, stream.compactedVoterHistoryEntry(a, 1));
            try std.testing.expectEqual(1, trace.pages);
            try std.testing.expectEqual(0, trace.singles);
            // A new attempt still uses ranges, starting at the same entry.
            trace.reject = false;
            trace.pages = 0;
        }
        for (1..34) |index| {
            const entry = try stream.compactedVoterHistoryEntry(a, index);
            defer entry.deinit(a);
            try std.testing.expectEqual(@as(u64, index), entry.slot.index);
            if (index >= 4) try std.testing.expectEqual(@as(u128, 100 + index), entry.request);
        }
        try std.testing.expectEqual(3, trace.pages);
        try std.testing.expectEqual(0, trace.singles);
    }

    phase = "membership authorization";
    const request = try wire.encode(a, &key, 4096, .{
        .from = 999,
        .to = members[1],
        .slot = try donor.log.slot(1),
        .message = .{ .voter_history_range = .{ .limit = 2, .max_bytes = 4096 } },
    });
    defer a.free(request);
    var rejected = try cluster.http.executor().execute(a, .{ .method = .POST, .uri = cluster.endpoints[1], .body = request });
    defer rejected.deinit(a);
    try std.testing.expectEqual(@as(u16, 403), rejected.status);

    phase = "WAL recovery from a paged donor";
    var staged_dir = std.testing.tmpDir(.{});
    defer staged_dir.cleanup();
    const staged_path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/wal", .{staged_dir.sub_path}, 0);
    defer a.free(staged_path);
    var staged = try antfly.wal.WAL.open(staged_path, .{ .backend = .lsm });
    defer staged.close();
    var stream = client.stream();
    defer stream.deinit(a);
    try receiver.log.writeCaughtUpVoter(a, &staged, &stream, options);
    var recovered = try Log.recoverCompactedVoter(a, &staged, receiver.log.config, cut, options);
    defer recovered.deinit();
    try std.testing.expectError(error.SnapshotRequired, recovered.readUpperBound());
    try recovered.confirmCompactedApplication(cut);
    try std.testing.expectEqual(null, try recovered.committedRequest(bound));
    try std.testing.expectEqual(chosen, (try recovered.executedCommand(1, "prunable command")).?.value);
    try std.testing.expectEqual(@as(?u64, 2), try recovered.receipt(101, boundary));
    try std.testing.expectEqual(cut.index, try recovered.readUpperBound());
}

test "QuePaxa HTTP identified writes remain retryable while the shard remounts" {
    var host: antfly.data.quepaxa_table.TableHost = .{
        .alloc = a,
        .io = std.testing.io,
        .node = 1,
        .metadata_group = 9,
        .metadata_incarnation = @splat('1'),
    };
    defer host.deinit();
    const fence: antfly.metadata_api.CatalogRouteFence = .{
        .metadata_group_id = host.metadata_group,
        .metadata_incarnation = host.metadata_incarnation,
        .catalog_revision = 1,
        .table_id = 41,
        .topology_epoch = 0,
        .route = .{ .group_id = group_id, .range_id = group_id, .identity_namespace = .{
            .table_id = 41,
            .shard_id = group_id,
            .range_id = group_id,
        } },
    };
    const request: antfly.db.types.BatchRequest = .{ .writes = &.{.{ .key = "row", .value = "{}" }} };
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, host.batchIdentified(a, fence, "rows", request, .none, 1));
}

test "QuePaxa HTTP parent retirement admits only isolated retire-only controls" {
    const mounted = antfly.data.quepaxa_table;
    var host: mounted.TableHost = .{
        .alloc = a,
        .io = std.testing.io,
        .node = 1,
        .metadata_group = 9,
        .metadata_incarnation = @splat('1'),
    };
    defer host.deinit();
    const route: antfly.metadata_api.CatalogRouteFence = .{
        .metadata_group_id = host.metadata_group,
        .metadata_incarnation = host.metadata_incarnation,
        .catalog_revision = 1,
        .table_id = 41,
        .topology_epoch = 0,
        .route = .{ .group_id = group_id, .range_id = group_id, .identity_namespace = .{
            .table_id = 41,
            .shard_id = group_id,
            .range_id = group_id,
        } },
    };
    const Request = antfly.db.types.BatchRequest;
    const Command = @typeInfo(@FieldType(Request, "relational_topology")).optional.child;
    const Transition = std.meta.Elem(@typeInfo(@FieldType(Command, "child_generations")).optional.child);
    var transitions = [_]Transition{.{
        .child_table_id = 51,
        .child_table_name = "children",
        .constraint_name = "fk",
        .expected_generation = @splat(5),
        .next_generation = null,
        .plan_id = @splat(4),
        .decision_digest = @splat(6),
    }};
    var request: Request = .{ .relational_topology = .{
        .action = .stage_child_generation,
        .sql_drop_control = true,
        .child_generations = &transitions,
        .fence = .{
            .role = .child_generation_parent,
            .transition_id = 11,
            .attempt = 1,
            .admission_epoch = 1,
            .peer_group_id = 51,
            .owner_group_id = group_id,
            .namespace = .{ .table_id = 41, .shard_id = group_id, .range_id = group_id },
            .catalog_digest = @splat(7),
        },
    } };
    // An authorized request reaches mount admission. Ordinary batches reject
    // the same command before checking whether the shard is hosted.
    try std.testing.expectError(error.UnsupportedTableCommand, host.batcher().batchGroupRoutedWithCancellation(a, route, "parents", request, .none));
    for ([_]@FieldType(Command, "action"){ .stage_child_generation, .activate_child_generation, .acknowledge_child_generation, .cancel }) |action| {
        request.relational_topology.?.action = action;
        try std.testing.expectError(error.GenerationAdmissionPending, host.retireSqlDrop(a, route, "parents", request, .none));
    }
    transitions[0].next_generation = @splat(8);
    try std.testing.expectError(error.InvalidBatchRequest, host.retireSqlDrop(a, route, "parents", request, .none));
    transitions[0].next_generation = null;
    request.sync_level = .propose;
    try std.testing.expectError(error.UnsupportedTableCommand, host.retireSqlDrop(a, route, "parents", request, .none));
}

test "QuePaxa HTTP first round reads the proposer payload once for all voters" {
    const qp = @import("quepaxa");
    const MeasuredLog = qp.ReplicaLog(3, qp.testing.MemoryWal);
    var cluster: Cluster = undefined;
    try cluster.init(group_id);
    defer cluster.deinit();
    cluster.stop(0);
    var wal = qp.testing.MemoryWal{ .allocator = a };
    defer wal.deinit();
    var log = try MeasuredLog.create(a, &wal, .{ .group = group_id, .epoch = 1, .members = members, .node = members[0] });
    defer log.deinit();
    var peer: antfly.quepaxa.Peer(MeasuredLog) = .{
        .alloc = a,
        .io = std.testing.io,
        .log = &log,
        .transport = cluster.http.executor(),
        .config = .{
            .key = cluster.peers[1].config.key,
            .endpoints = cluster.peers[1].config.endpoints,
            .max_frame_bytes = cluster.peers[1].config.max_frame_bytes,
            .request_timeout_ms = 2000,
        },
    };
    const bytes: [4096]u8 = @splat(0xa7);
    var rng = std.Random.DefaultPrng.init(17);
    try std.testing.expectEqual(1, try peer.submit(7, &bytes, rng.random(), 8));
    try std.testing.expectEqual(1, wal.reads);
    // The next majority can recover the bytes after the original proposer leaves.
    try std.testing.expectEqual(2, try cluster.peers[1].submit(8, "a different proposal", rng.random(), 32));
    const recovered = try cluster.logs[1].fetch(a, Log.digest(7, &bytes));
    defer recovered.deinit(a);
    try std.testing.expectEqualSlices(u8, &bytes, recovered.bytes());
}

test "QuePaxa HTTP retransmits a conditional proposal after losing its vote replies" {
    const Wire = Log.PeerProtocol;
    const Http = transport.http_common;
    const ReplyLoss = struct {
        inner: Http.RequestExecutor,
        key: [32]u8,
        initial: [members.len]?Log.Request = @splat(null),
        repeated: [members.len]bool = @splat(false),

        fn exchange(ptr: *anyopaque, alloc: std.mem.Allocator, req: Http.HttpRequest) !Http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const frame = try Wire.decode(&self.key, 1 << 20, req.body);
            if (frame.message == .record and frame.message.record.req.step == 4) {
                const voter = std.mem.indexOfScalar(u64, &members, frame.to) orelse return error.UnknownVoter;
                const request = frame.message.record.req;
                // A round runs at most one worker for each recorder and joins
                // them all before it retransmits.
                if (self.initial[voter]) |previous| {
                    self.repeated[voter] = std.meta.eql(request, previous);
                } else {
                    var reply = try self.inner.execute(alloc, req);
                    defer reply.deinit(alloc);
                    try std.testing.expectEqual(200, reply.status);
                    self.initial[voter] = request;
                    return error.ConnectionResetByPeer;
                }
            }
            return self.inner.execute(alloc, req);
        }

        fn concurrent(_: *const anyopaque) bool {
            return true;
        }
    };

    var cluster: Cluster = undefined;
    try cluster.initGroups(group_id, 0, true, members, null);
    defer cluster.deinit();
    const proposer = &cluster.peers[1];
    var link: ReplyLoss = .{ .inner = proposer.transport, .key = proposer.log.config.peerKey(proposer.config.key) };
    proposer.transport = .{ .ptr = &link, .vtable = &.{ .execute = ReplyLoss.exchange, .supports_concurrent_requests = ReplyLoss.concurrent } };
    var rng = std.Random.DefaultPrng.init(19);

    try std.testing.expectEqual(1, try proposer.submitAfter(0, 5, "conditional update", rng.random(), 32));
    try std.testing.expect(link.initial[0] != null);
    try std.testing.expect(link.initial[2] != null);
    try std.testing.expect(link.repeated[0] or link.repeated[2]);
    try std.testing.expectEqual(Log.digest(5, "conditional update"), (try proposer.log.decision(try proposer.log.slot(1))).?);
}

test "QuePaxa HTTP slot-bound retries recover by position and distinguish identical commands" {
    var cluster: Cluster = undefined;
    try cluster.initGroups(group_id, 0, true, members, null);
    defer cluster.deinit();
    const first = &cluster.peers[0];
    const second = &cluster.peers[1];
    var rng = std.Random.DefaultPrng.init(27);
    const random = rng.random();
    const command = "identical update";
    const losing_request = Log.slotBoundRequest(1, 12);
    var stale = try second.log.proposeWithPayload(1, Log.slotBoundDigest(losing_request, command), losing_request, command);
    cluster.stop(1);
    try std.testing.expectEqual(1, try first.submitSlotBoundAfter(0, 11, command, random, 32));
    try cluster.recover(1);
    try std.testing.expect(try second.catchUp(0, 1));
    cluster.stop(0);
    try std.testing.expectEqual(1, try second.submitSlotBoundAfter(0, 11, command, random, 32));
    try std.testing.expectError(error.PrefixChanged, second.submitSlotBoundAfter(0, 12, command, random, 32));
    try std.testing.expectEqual(2, try second.submitSlotBoundAfter(1, 12, command, random, 32));
    try std.testing.expectEqual(0, second.log.indexedRequestCount());
    try std.testing.expectEqual(Log.slotBoundDigest(Log.slotBoundRequest(2, 12), command), (try second.log.committedPosition(2)).value);
    cluster.stop(2);
    const stable = second.log.store.last_lsn;
    const first_choice = Log.slotBoundDigest(Log.slotBoundRequest(1, 11), command);
    try std.testing.expectEqualDeep(Log.Action{ .decide = first_choice }, try second.round(&stale, random));
    try std.testing.expectEqual(stable, second.log.store.last_lsn);
}

test "QuePaxa HTTP recovers scoped windowed writes and rejects expired retries" {
    const base = Log.retry_window_slots - 1;
    const incarnation: [32]u8 = @splat(21);
    var cluster: Cluster = undefined;
    try cluster.initImported(group_id, 31, incarnation, .{ .index = base, .hash = @splat(42) });
    defer cluster.deinit();
    const first = &cluster.peers[0];
    const second = &cluster.peers[1];
    var rng = std.Random.DefaultPrng.init(33);
    const random = rng.random();
    const expired: @import("quepaxa").WindowedKey = .{ .group = group_id, .incarnation = incarnation, .request = Log.windowedRequest(0, 23) };
    const live: @import("quepaxa").WindowedKey = .{ .group = group_id, .incarnation = incarnation, .request = Log.windowedRequest(base, 24) };
    const command = "conditional update";

    var wrong = live;
    wrong.incarnation[0] ^= 1;
    const before = first.log.store.last_lsn;
    try std.testing.expectError(error.WrongRequestScope, first.submitWindowedAfter(base, wrong, command, random, 32));
    try std.testing.expectEqual(before, first.log.store.last_lsn);
    try std.testing.expectEqual(base + 1, try first.submitWindowedAfter(base, expired, command, random, 32));
    try std.testing.expectEqual(base + 2, try first.submitWindowedAfter(base + 1, live, command, random, 32));

    cluster.stop(1);
    try cluster.recover(1);
    try std.testing.expect(try second.catchUp(0, base + 1));
    try std.testing.expect(try second.catchUp(0, base + 2));
    cluster.stop(0);
    try std.testing.expectError(error.RequestExpired, second.committedWindowedRequest(a, expired));
    const NoProbe = struct {
        pub fn commandResult(_: @This(), _: u64, _: u64, _: u256, _: [32]u8) !antfly.common.replicated_write.CommandResult {
            unreachable;
        }
    };
    try std.testing.expectError(error.RequestExpired, second.tryWindowedCommandResult(base + 1, expired, command, NoProbe{}));
    try std.testing.expectError(error.RequestExpired, second.submitWindowedAfter(base + 2, expired, command, random, 32));
    const original = (try second.committedWindowedRequest(a, live)).?;
    try std.testing.expectEqual(base + 2, original.index);
    try std.testing.expectEqual(Log.windowedDigest(live.request, command), original.value);
    try std.testing.expectEqual(base + 2, try second.submitWindowedAfter(base + 2, live, command, random, 32));
    try std.testing.expectError(error.RequestConflict, second.submitWindowedAfter(base + 2, live, "different update", random, 32));
}

test "QuePaxa HTTP refuses a conflicting predecessor before recording a vote and recovers the valid vote" {
    var cluster: Cluster = undefined;
    try cluster.initGroups(group_id, 0, true, members, null);
    defer cluster.deinit();
    const follower = &cluster.logs[1];
    const first = Log.digest(11, "insert");
    try follower.catchUp(members[0], try follower.slot(1), first, 11, "insert");
    const key = follower.config.peerKey(cluster.peers[1].config.key);
    const slot = try follower.slot(2);
    const value = Log.digest(12, "update");
    const prior_lsn = follower.store.last_lsn;
    for ([_]u256{ first ^ 1, first }, [_]u16{ 409, 200 }) |hint, expected| {
        const frame = try Log.PeerProtocol.encode(a, &key, 4096, .{
            .from = members[0],
            .to = members[1],
            .slot = slot,
            .message = .{ .record = .{
                .req = .{ .slot = slot, .step = 4, .proposal = .{ .priority = 1, .value = value } },
                .content = .{ .request = 12, .value = value, .bytes = "update" },
                .predecessor = hint,
            } },
        });
        defer a.free(frame);
        var response = try cluster.http.executor().execute(a, .{ .method = .POST, .uri = cluster.endpoints[1], .body = frame });
        defer response.deinit(a);
        try std.testing.expectEqual(expected, response.status);
        if (expected == 409) {
            try std.testing.expectEqual(prior_lsn, follower.store.last_lsn);
            try std.testing.expectEqual(null, try follower.recordedValue(slot));
        }
    }
    cluster.stop(1);
    try cluster.recover(1);
    try std.testing.expectEqual(first, (try follower.decision(try follower.slot(1))).?);
    try std.testing.expectEqual(value, (try follower.recordedValue(slot)).?);
}

test "QuePaxa HTTP sends a predecessor hint with the next vote and retries without it on frame limits" {
    const Wire = Log.PeerProtocol;
    const Http = @import("antfly").raft.transport.http_common;
    const Trace = struct {
        inner: Http.RequestExecutor,
        key: [32]u8,
        limit_hint: bool = false,
        hinted: usize = 0,
        unhinted: usize = 0,
        learns: usize = 0,

        fn exchange(ptr: *anyopaque, alloc: std.mem.Allocator, req: Http.HttpRequest) !Http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const frame = try Wire.decode(&self.key, 1 << 20, req.body);
            // One healthy remote voter suffices, and only its worker updates these counts.
            if (frame.to == members[1]) switch (frame.message) {
                .record => |r| if (r.predecessor != null) {
                    self.hinted += 1;
                    if (self.limit_hint) return .{ .status = 413 };
                } else {
                    self.unhinted += 1;
                },
                .learn => self.learns += 1,
                else => {},
            };
            return self.inner.execute(alloc, req);
        }

        fn concurrent(_: *const anyopaque) bool {
            return true;
        }
    };
    var cluster: Cluster = undefined;
    try cluster.initGroups(group_id, 0, true, members, null);
    defer cluster.deinit();
    cluster.stop(2);
    const preferred = &cluster.peers[0];
    var trace = Trace{ .inner = preferred.transport, .key = preferred.log.config.peerKey(preferred.config.key) };
    preferred.transport = .{ .ptr = &trace, .vtable = &.{ .execute = Trace.exchange, .supports_concurrent_requests = Trace.concurrent } };
    var rng = std.Random.DefaultPrng.init(23);
    try std.testing.expectEqual(1, try preferred.submit(11, "insert", rng.random(), 8));
    try std.testing.expectEqual(0, cluster.logs[1].committed);
    try std.testing.expectEqual(2, try preferred.submit(12, "update", rng.random(), 8));
    try std.testing.expectEqual(1, cluster.logs[1].committed);
    try std.testing.expectEqual(1, trace.hinted);
    try std.testing.expectEqual(1, trace.unhinted);
    try std.testing.expectEqual(0, trace.learns);

    trace.limit_hint = true;
    try std.testing.expectEqual(3, try preferred.submit(13, "another update", rng.random(), 8));
    try std.testing.expectEqual(2, trace.hinted);
    try std.testing.expectEqual(3, trace.unhinted);
    try std.testing.expectEqual(1, trace.learns);
    cluster.stop(1);
    try cluster.recover(1);
    try std.testing.expectEqual(2, cluster.logs[1].committed);
    try std.testing.expectEqual(Log.digest(12, "update"), (try cluster.logs[1].decision(try cluster.logs[1].slot(2))).?);
}

test "QuePaxa HTTP cancellation finishes the current local application before the next slot" {
    var cluster: Cluster = undefined;
    try cluster.init(group_id);
    defer cluster.deinit();
    var rng = std.Random.DefaultPrng.init(42);
    const peer = &cluster.peers[0];
    _ = try peer.submit(1, "one", rng.random(), 8);
    _ = try peer.submit(2, "two", rng.random(), 8);
    const Sink = struct {
        entered: std.Io.Event = .unset,
        effects: u64 = 0,
        cursor: u64 = 0,

        pub fn appliedIndex(self: *@This(), group: u64) !u64 {
            try std.testing.io.checkCancel();
            try std.testing.expectEqual(group_id, group);
            return self.cursor;
        }

        pub fn applyEntry(self: *@This(), entry: Log.Entry) !void {
            const io = std.testing.io;
            self.effects += 1;
            if (self.cursor == 0) {
                // Deliver a real cancellation precisely between the application
                // effect and its checkpoint, then restore the caller's policy.
                const prior = io.swapCancelProtection(.unblocked);
                var gate: std.Io.Event = .unset;
                self.entered.set(io);
                gate.wait(io) catch io.recancel();
                _ = io.swapCancelProtection(prior);
                try io.checkCancel();
            }
            self.cursor = entry.slot.index;
        }

        fn run(self: *@This(), voter: *Group) !void {
            defer self.entered.set(std.testing.io);
            while (try voter.applyOne(self)) {}
        }

        fn through(self: *@This(), voter: *Group, target: u64) !void {
            defer self.entered.set(std.testing.io);
            try voter.applyThrough(target, self, 2);
        }
    };
    var sink: Sink = .{};
    var task = try std.testing.io.concurrent(Sink.run, .{ &sink, peer });
    sink.entered.waitUncancelable(std.testing.io);
    try std.testing.expectError(error.Canceled, task.cancel(std.testing.io));
    try std.testing.expectEqual(1, sink.cursor);
    try std.testing.expect(try peer.applyOne(&sink));
    try std.testing.expectEqual(2, sink.cursor);
    try std.testing.expectEqual(2, sink.effects);

    // A canceled waiter may already have completed its target under
    // protection. It must still stop before advancing a second slot.
    for ([_]u64{ 1, 2 }) |target| {
        var target_sink: Sink = .{};
        var through = try std.testing.io.concurrent(Sink.through, .{ &target_sink, peer, target });
        target_sink.entered.waitUncancelable(std.testing.io);
        const result = through.cancel(std.testing.io);
        if (target == 1) try result else try std.testing.expectError(error.Canceled, result);
        try std.testing.expectEqual(1, target_sink.cursor);
        try std.testing.expectEqual(1, target_sink.effects);
    }
}

test "QuePaxa HTTP transports quorum writes and recovers a shard through Antfly apply" {
    var cluster: Cluster = undefined;
    try cluster.init(group_id);
    defer cluster.deinit();
    const peers = &cluster.peers;
    try expectRejected(&cluster.http, cluster.endpoints[0], @splat(0), members[1], members[0], 403);
    try expectRejected(&cluster.http, cluster.endpoints[0], peers[1].config.key, 99, members[0], 403);
    try expectRejected(&cluster.http, cluster.endpoints[0], peers[1].config.key, members[1], members[2], 404);
    var rng = std.Random.DefaultPrng.init(117);
    const first = "put:doc:a=one";
    const second = "put:doc:b=two";
    try std.testing.expectEqual(@as(u64, 1), try peers[0].submit(5, first, rng.random(), 64));
    // Lose the preferred node before decision dissemination. A backup must
    // recover the first winner while proposing its own next command.
    cluster.stop(0);
    try std.testing.expectEqual(@as(u64, 2), try peers[1].submit(6, second, rng.random(), 64));
    try std.testing.expectEqual(@as(u64, 1), try peers[1].submit(5, first, rng.random(), 64));
    try std.testing.expectError(error.RequestConflict, peers[1].submit(5, second, rng.random(), 64));
    try peers[1].announce(2, 2);
    try std.testing.expectEqual(@as(u64, 0), cluster.logs[2].committed);
    try std.testing.expect(try peers[2].catchUp(1, 1));
    try std.testing.expect(!try peers[2].catchUp(1, 3));

    cluster.stop(1);
    try std.testing.expectError(error.QuorumUnavailable, peers[2].submit(7, "put:doc:c=three", rng.random(), 64));
    try std.testing.expectEqual(@as(u64, 2), cluster.logs[2].committed);
    try std.testing.expectEqual(null, try cluster.logs[2].receipt(7, Log.digest(7, "put:doc:c=three")));

    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/shard", .{cluster.dir.sub_path});
    defer a.free(root);
    cluster.stop(2);
    for (0..3) |pass| {
        if (pass == 1) {
            // Drop replica memory after applying the first command. Recover
            // the consensus WAL and the application cursor independently.
            try cluster.recover(2);
        }
        var store = try antfly.data.RaftApplyStore.init(a, .{ .root_dir = root });
        defer store.deinit();
        var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = store.snapshotBuilder() };
        var sink = antfly.quepaxa.Apply{ .machine = machine.stateMachine(), .cursor_ctx = &store, .read_cursor = applied };
        if (pass < 2) try std.testing.expect(try peers[2].applyOne(&sink));
        if (pass > 0) try std.testing.expect(!try peers[2].applyOne(&sink));
        const expected_rows: usize = if (pass == 0) 1 else 2;
        try std.testing.expectEqual(@as(u64, expected_rows), try applied(&store, group_id));
        const rows = try store.groupState(a, group_id);
        defer {
            for (rows) |row| {
                a.free(row.key);
                a.free(row.value);
            }
            a.free(rows);
        }
        try std.testing.expectEqual(expected_rows, rows.len);
        try std.testing.expectEqualStrings("doc:a", rows[0].key);
        try std.testing.expectEqualStrings("one", rows[0].value);
        if (pass > 0) {
            try std.testing.expectEqualStrings("doc:b", rows[1].key);
            try std.testing.expectEqualStrings("two", rows[1].value);
        }
    }
}

test "QuePaxa HTTP batches waiting reads without reusing an in-flight or completed proof" {
    const Http = transport.http_common;
    const Gate = struct {
        inner: Http.RequestExecutor,
        offline: std.atomic.Value(bool) = .init(false),
        entered: std.Io.Event = .unset,
        release: std.Io.Event = .unset,

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: Http.HttpRequest) !Http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.offline.load(.acquire)) return error.ConnectionRefused;
            var response = try self.inner.execute(alloc, request);
            errdefer response.deinit(alloc);
            self.entered.set(std.testing.io);
            try self.release.wait(std.testing.io);
            return response;
        }

        fn run(peer: *Group, sink: *antfly.quepaxa.Apply) anyerror!u64 {
            var rng = std.Random.DefaultPrng.init(81);
            return peer.readBarrier(sink, rng.random(), 0, 0);
        }
    };
    const io = std.testing.io;
    var cluster: Cluster = undefined;
    try cluster.init(group_id);
    defer cluster.deinit();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/queued-read", .{cluster.dir.sub_path});
    defer a.free(root);
    var store = try antfly.data.ApplyStore.init(a, .{ .root_dir = root });
    defer store.deinit();
    var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = store.snapshotBuilder() };
    var sink = antfly.quepaxa.Apply{ .machine = machine.stateMachine(), .cursor_ctx = &store, .read_cursor = applied };
    const peer = &cluster.peers[2];
    peer.config.batch_read_probes = true;
    var gate = Gate{ .inner = peer.transport };
    peer.transport = .{ .ptr = &gate, .vtable = &.{ .execute = Gate.execute } };
    defer peer.transport = gate.inner;
    var first = try io.concurrent(Gate.run, .{ peer, &sink });
    defer _ = first.cancel(io) catch {};
    defer gate.release.set(io);
    try gate.entered.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } });
    var second = try io.concurrent(Gate.run, .{ peer, &sink });
    defer _ = second.cancel(io) catch {};
    var third = try io.concurrent(Gate.run, .{ peer, &sink });
    defer _ = third.cancel(io) catch {};
    const start = std.Io.Clock.now(.awake, io);
    while (peer.read_probes.registered.load(.seq_cst) < 3) {
        if (start.durationTo(std.Io.Clock.now(.awake, io)).toMilliseconds() > 5000) return error.ReadNotQueued;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    gate.release.set(io);
    try std.testing.expectEqual(0, try first.await(io));
    try std.testing.expectEqual(0, try second.await(io));
    try std.testing.expectEqual(0, try third.await(io));
    try std.testing.expectEqual(2, peer.read_probes.rounds);
    gate.offline.store(true, .release);
    try std.testing.expectError(error.QuorumUnavailable, Gate.run(peer, &sink));
    try std.testing.expectEqual(3, peer.read_probes.rounds);
    gate.offline.store(false, .release);
    try std.testing.expectEqual(0, try Gate.run(peer, &sink));
    try std.testing.expectEqual(4, peer.read_probes.rounds);

    // A quorum already answered the in-flight read. Losing both remote
    // voters before the next probe must fail the queued reader.
    gate.entered.reset();
    gate.release.reset();
    var proven = try io.concurrent(Gate.run, .{ peer, &sink });
    defer _ = proven.cancel(io) catch {};
    defer gate.release.set(io);
    try gate.entered.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } });
    gate.offline.store(true, .release);
    var queued = try io.concurrent(Gate.run, .{ peer, &sink });
    defer _ = queued.cancel(io) catch {};
    const queued_start = std.Io.Clock.now(.awake, io);
    while (peer.read_probes.registered.load(.seq_cst) < 7) {
        if (queued_start.durationTo(std.Io.Clock.now(.awake, io)).toMilliseconds() > 5000) return error.ReadNotQueued;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    gate.release.set(io);
    try std.testing.expectEqual(0, try proven.await(io));
    try std.testing.expectError(error.QuorumUnavailable, queued.await(io));
    try std.testing.expectEqual(6, peer.read_probes.rounds);
}

test "QuePaxa HTTP read probes replace a stalled or failed preferred voter and join each losing call" {
    const Http = transport.http_common;
    const Gate = struct {
        inner: Http.RequestExecutor,
        target: []const u8,
        stall: bool = true,
        entered: std.Io.Event = .unset,
        canceled: std.Io.Event = .unset,

        fn concurrent(_: *const anyopaque) bool {
            return true;
        }

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: Http.HttpRequest) !Http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const io = std.testing.io;
            if (std.mem.eql(u8, request.uri, self.target)) {
                self.entered.set(io);
                if (!self.stall) return error.ConnectionRefused;
                // waitTimeout can report Timeout on a spurious wakeup,
                // including while the group is being canceled. Wait in a
                // cancellable sleep so only actual cancellation sets proof.
                io.sleep(.fromSeconds(5), .awake) catch |err| {
                    self.canceled.set(io);
                    return err;
                };
                return error.StalledProbeExpired;
            }
            const end = std.Io.Clock.Timestamp.fromNow(io, .{ .clock = .awake, .raw = .fromSeconds(5) });
            while (!self.entered.isSet()) {
                self.entered.waitTimeout(io, .{ .deadline = end }) catch |err| switch (err) {
                    error.Canceled => return err,
                    error.Timeout => if (end.compare(.lte, std.Io.Clock.Timestamp.now(io, .awake))) return err,
                };
            }
            return self.inner.execute(alloc, request);
        }
    };
    var cluster: Cluster = undefined;
    try cluster.init(group_id);
    defer cluster.deinit();
    const peer = &cluster.peers[0];
    peer.config.batch_read_probes = true;
    var rng = std.Random.DefaultPrng.init(124);
    var sink = struct {
        pub fn appliedIndex(_: *@This(), _: u64) !u64 {
            return 0;
        }
        pub fn applyEntry(_: *@This(), _: Log.Entry) !void {
            return error.UnexpectedApplication;
        }
    }{};
    try std.testing.expectEqual(0, try peer.readBarrier(&sink, rng.random(), 0, 0));
    const first = std.mem.indexOfScalar(bool, &peer.read_probes.preferred, true) orelse return error.MissingPreferredPeer;
    try std.testing.expect(first == 1 or first == 2);
    const second = 3 - first;
    var gate = Gate{ .inner = peer.transport, .target = peer.config.endpoints[first] };
    peer.transport = .{ .ptr = &gate, .vtable = &.{ .execute = Gate.execute, .supports_concurrent_requests = Gate.concurrent } };
    defer peer.transport = gate.inner;
    try std.testing.expectEqual(0, try peer.readBarrier(&sink, rng.random(), 0, 0));
    if (!gate.entered.isSet()) return error.PreferredProbeSkipped;
    if (!gate.canceled.isSet()) return error.StalledProbeNotCanceled;
    try std.testing.expectEqual(@as(?usize, second), std.mem.indexOfScalar(bool, &peer.read_probes.preferred, true));
    try std.testing.expectEqual(false, peer.read_probes.preferred[first]);
    gate.target = peer.config.endpoints[second];
    gate.stall = false;
    gate.entered.reset();
    try std.testing.expectEqual(0, try peer.readBarrier(&sink, rng.random(), 0, 0));
    if (!gate.entered.isSet()) return error.ReplacementProbeSkipped;
    try std.testing.expectEqual(@as(?usize, first), std.mem.indexOfScalar(bool, &peer.read_probes.preferred, true));
    // A failed member still blocks a request that needs all voters.
    for (&cluster.peers) |*voter| voter.config.read_capabilities = 1;
    try std.testing.expectError(error.ReadCapabilityUnavailable, peer.requireAllCapabilities(1));
}

test "QuePaxa HTTP read quorum recovers an unannounced write before serving a cold shard" {
    try exerciseColdRead(null);
}

test "QuePaxa HTTP cold repair and voting survive peer worker exhaustion" {
    try exerciseColdRead(.nothing);
    try exerciseColdRead(.limited(1));
}

fn exerciseColdRead(limit: ?std.Io.Limit) !void {
    var cluster: Cluster = undefined;
    try cluster.init(group_id);
    defer cluster.deinit();
    var rng = std.Random.DefaultPrng.init(92);
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/read-shard", .{cluster.dir.sub_path});
    defer a.free(root);
    var store = try antfly.data.RaftApplyStore.init(a, .{ .root_dir = root });
    defer store.deinit();
    var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = store.snapshotBuilder() };
    var sink = antfly.quepaxa.Apply{ .machine = machine.stateMachine(), .cursor_ctx = &store, .read_cursor = applied };
    const reader = &cluster.peers[2];
    try std.testing.expectEqual(@as(u64, 0), try reader.readBarrier(&sink, rng.random(), 0, 0));
    const retained = try reader.captureFrozenPrefix(&sink);
    _ = try reader.validateFrozenPrefix(&sink, retained);
    // Leave the reader with no local hint of either write.
    cluster.stop(2);
    for ([_][]const u8{ "put:r=one", "put:r=two" }, 1..) |bytes, index| {
        try std.testing.expectEqual(@as(u64, index), try cluster.peers[0].submit(index, bytes, rng.random(), 64));
    }
    cluster.stop(0);
    try cluster.recover(2);
    // The mounted HTTP transport has its own finite worker budget. Limit
    // only the cold reader's ability to fan out calls to that transport.
    var workers = std.Io.Threaded.init(a, .{ .concurrent_limit = limit orelse .unlimited });
    defer workers.deinit();
    const original = reader.io;
    if (limit != null) reader.io = workers.io();
    defer reader.io = original;
    try std.testing.expectEqual(@as(u64, 0), cluster.logs[2].committed);
    // The other survivor intersects the write quorum. Its vote must
    // invalidate the frozen proof without applying under a storage fence.
    try std.testing.expectEqualDeep(retained, try reader.captureFrozenPrefix(&sink));
    try std.testing.expectError(error.ReadUnavailable, reader.validateFrozenPrefix(&sink, retained));
    try std.testing.expectEqual(@as(u64, 0), cluster.logs[2].committed);
    try std.testing.expectEqual(@as(u64, 0), try sink.appliedIndex(group_id));
    try std.testing.expectError(error.ReadApplyBudgetExhausted, reader.readBarrier(&sink, rng.random(), 1, 64));
    try std.testing.expectEqual(@as(u64, 1), try sink.appliedIndex(group_id));
    // Validate the same pinned hash as a second entry is learned. Both
    // writer admission failures must leave the durable cursor unchanged.
    // Retrying the proof should apply the entry exactly once.
    const Contended = struct {
        inner: *antfly.quepaxa.Apply,
        attempts: usize = 0,

        pub fn appliedIndex(self: *const @This(), group: u64) !u64 {
            return self.inner.appliedIndex(group);
        }

        pub fn applyEntry(self: *@This(), entry: anytype) !void {
            self.attempts += 1;
            switch (self.attempts) {
                1 => return error.RaftApplyWriterUnavailable,
                2 => return error.StorageOwnerAdmissionPending,
                else => try self.inner.applyEntry(entry),
            }
        }
    };
    var contended: Contended = .{ .inner = &sink };
    for (0..2) |_| {
        try std.testing.expectError(error.ReadUnavailable, reader.validateRetainedPrefix(&contended, retained, rng.random(), 1, 64));
        try std.testing.expectEqual(@as(u64, 1), try sink.appliedIndex(group_id));
    }
    try reader.validateRetainedPrefix(&contended, retained, rng.random(), 1, 64);
    try std.testing.expectEqual(3, contended.attempts);
    try std.testing.expectEqual(@as(u64, 2), try sink.appliedIndex(group_id));
    try std.testing.expectEqual(@as(u64, 2), try reader.readBarrier(&sink, rng.random(), 1, 64));
    const rows = try store.groupState(a, group_id);
    defer {
        for (rows) |row| {
            a.free(row.key);
            a.free(row.value);
        }
        a.free(rows);
    }
    try std.testing.expectEqual(@as(usize, 1), rows.len);
    try std.testing.expectEqualStrings("r", rows[0].key);
    try std.testing.expectEqualStrings("two", rows[0].value);
    try reader.validateRetainedPrefix(&sink, retained, rng.random(), 0, 0);
    var wrong_prefix = retained;
    wrong_prefix.hash[0] ^= 1;
    try std.testing.expectError(error.SqlRelationOwnerChanged, reader.validateRetainedPrefix(&sink, wrong_prefix, rng.random(), 0, 0));
    // A later read always requires fresh evidence, including immediately
    // after a successful read with no local writes in between.
    if (limit != null) {
        try std.testing.expectEqual(3, try reader.submit(3, "put:r=three", rng.random(), 64));
        try std.testing.expectEqual(3, try reader.readBarrier(&sink, rng.random(), 1, 64));
    }
    const current = try reader.captureFrozenPrefix(&sink);
    _ = try reader.validateFrozenPrefix(&sink, current);
    reader.config.decoder_version = 1;
    reader.config.read_capabilities = 1;
    const other = &cluster.peers[1];
    other.mutex.lockUncancelable(other.io);
    other.config.decoder_version = 1;
    other.config.read_capabilities = 1;
    other.mutex.unlock(other.io);
    try reader.requireDecoderQuorum(1);
    try std.testing.expectError(error.ReadCapabilityUnavailable, reader.readBarrierWithCapabilities(&sink, rng.random(), 0, 0, 1));
    try std.testing.expectEqual(current.index, try reader.readActivated(&sink, rng.random(), 0, 0, 1));
    try std.testing.expectError(error.ApplicationDecoderUnavailable, reader.requireDecoderQuorumAmong(1, &.{ members[0], members[2] }));
    cluster.stop(1);
    try std.testing.expectError(error.ApplicationDecoderUnavailable, reader.requireDecoderQuorum(1));
    try std.testing.expectError(error.QuorumUnavailable, reader.validateFrozenPrefix(&sink, current));
    try std.testing.expectError(error.QuorumUnavailable, reader.readBarrier(&sink, rng.random(), 0, 0));
    try std.testing.expectError(error.QuorumUnavailable, reader.validateRetainedPrefix(&sink, retained, rng.random(), 0, 0));
}

test "QuePaxa HTTP read admission repairs a local vote that arrived before frozen capture" {
    var cluster: Cluster = undefined;
    try cluster.init(group_id);
    defer cluster.deinit();
    // Force the reader to be the other recorder in the write quorum.
    cluster.stop(2);
    const reader = &cluster.peers[1];
    var rng = std.Random.DefaultPrng.init(725);
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/local-vote", .{cluster.dir.sub_path});
    defer a.free(path);
    var store = try antfly.data.ApplyStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = store.snapshotBuilder() };
    var sink = antfly.quepaxa.Apply{ .machine = machine.stateMachine(), .cursor_ctx = &store, .read_cursor = applied };

    try std.testing.expectEqual(0, try reader.readBarrier(&sink, rng.random(), 0, 0));
    const previous = try reader.captureFrozenPrefix(&sink);
    try std.testing.expectEqual(1, try cluster.peers[0].submit(1, "put:r=one", rng.random(), 64));
    try std.testing.expectEqual(1, try reader.log.readUpperBound());
    // No announcement follows the vote. Repeated captures cannot
    // advance storage or certify the previously admitted prefix.
    for (0..4) |_| try std.testing.expectError(error.ReadUnavailable, reader.captureFrozenPrefix(&sink));
    try std.testing.expectEqual(0, reader.log.committed);
    try std.testing.expectEqual(0, try sink.appliedIndex(group_id));
    try std.testing.expectError(error.ReadUnavailable, reader.validateFrozenPrefix(&sink, previous));

    try std.testing.expectEqual(1, try reader.readBarrier(&sink, rng.random(), 1, 64));
    const current = try reader.captureFrozenPrefix(&sink);
    try std.testing.expectEqual(1, current.index);
    try std.testing.expectEqual(1, try reader.validateFrozenPrefix(&sink, current));
    try std.testing.expectError(error.ReadUnavailable, reader.validateFrozenPrefix(&sink, previous));
}

test "QuePaxa HTTP read quorum includes a voter blocked in projection without publishing its application" {
    const io = std.testing.io;
    const Sink = struct {
        cursor: u64 = 0,
        pause: bool = false,
        entered: std.Io.Event = .unset,
        release: std.Io.Event = .unset,

        pub fn appliedIndex(self: *@This(), group: u64) !u64 {
            try std.testing.expectEqual(group_id, group);
            return self.cursor;
        }

        pub fn applyEntry(self: *@This(), entry: Log.Entry) !void {
            try std.testing.expectEqual(self.cursor + 1, entry.slot.index);
            if (self.pause) {
                self.entered.set(io);
                try self.release.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(15), .clock = .awake } });
                return error.ApplyStorageFull;
            }
            self.cursor = entry.slot.index;
        }

        fn apply(peer: *Group, sink: *@This()) !bool {
            return peer.applyOne(sink);
        }
    };
    // The same unsealed upper bound must work for an all-voter
    // readiness probe from the storage callback and from a different
    // voter. Missing capabilities, a missing voter and a busy recorder
    // outside apply must still fail closed.
    {
        var ready: Cluster = undefined;
        try ready.init(group_id);
        defer ready.deinit();
        for (&ready.peers, [_]u64{ 3, 1, 3 }) |*p, features| {
            try p.mutex.lock(io);
            defer p.mutex.unlock(io);
            p.config.read_capabilities = features;
        }
        const applying = &ready.peers[1];
        const checking = &ready.peers[0];
        var entropy = std.Random.DefaultPrng.init(531);
        try std.testing.expectEqual(1, try applying.submit(1, "capability", entropy.random(), 64));
        var paused: Sink = .{ .pause = true };
        var task = try io.concurrent(Sink.apply, .{ applying, &paused });
        defer _ = task.cancel(io) catch {};
        defer paused.release.set(io);
        try paused.entered.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } });
        for ([_]*Group{ applying, checking }) |p| {
            try p.requireStorageReaders(1);
            try std.testing.expectError(error.ReadCapabilityUnavailable, p.requireStorageReaders(2));
        }
        ready.stop(2);
        try std.testing.expectError(error.ReadCapabilityUnavailable, applying.requireStorageReaders(1));
        paused.release.set(io);
        try std.testing.expectError(error.ApplyStorageFull, task.await(io));
        try std.testing.expectEqual(0, paused.cursor);
        try applying.mutex.lock(io);
        defer applying.mutex.unlock(io);
        try std.testing.expectError(error.ReadUnavailable, applying.requireStorageReaders(1));
    }
    var cluster: Cluster = undefined;
    try cluster.init(group_id);
    defer cluster.deinit();
    cluster.stop(2);
    const reader = &cluster.peers[0];
    const voter = &cluster.peers[1];
    var rng = std.Random.DefaultPrng.init(528);
    try std.testing.expectEqual(1, try reader.submit(1, "first", rng.random(), 64));
    try reader.announce(1, 1);
    try std.testing.expectEqual(2, try reader.submit(2, "second", rng.random(), 64));

    // The second vote is durable. The first entry is still inside the
    // storage callback. With one voter down both recorders must answer.
    var local: Sink = .{};
    var stalled: Sink = .{ .pause = true };
    var pending = try io.concurrent(Sink.apply, .{ voter, &stalled });
    defer _ = pending.cancel(io) catch {};
    defer stalled.release.set(io);
    try stalled.entered.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } });
    try std.testing.expectEqual(2, try reader.readBarrier(&local, rng.random(), 2, 64));
    try std.testing.expectEqual(2, local.cursor);
    try std.testing.expectEqual(2, try reader.probeVoter(members[1]));
    if (voter.mutex.tryLock()) {
        voter.mutex.unlock(io);
        return error.ProjectionLockReleased;
    }

    stalled.release.set(io);
    try std.testing.expectError(error.ApplyStorageFull, pending.await(io));
    try std.testing.expectEqual(0, stalled.cursor);
    // Even a failed projection must retire the observation before the
    // next mutation. A fresh request must see the third durable vote.
    try std.testing.expectEqual(3, try reader.submit(3, "third", rng.random(), 64));
    try std.testing.expectEqual(3, try reader.probeVoter(members[1]));
}

test "QuePaxa HTTP work discovery keeps one quorum and one apply budget while the writer opens" {
    const Sink = struct {
        index: u64 = 0,
        attempts: usize = 0,
        captured: ?u64 = null,

        pub fn appliedIndex(self: *@This(), _: u64) !u64 {
            return self.index;
        }

        pub fn applyEntry(self: *@This(), entry: anytype) !void {
            try std.testing.expectEqual(self.index + 1, entry.slot.index);
            self.attempts += 1;
            if (self.attempts == 1) return error.RaftApplyWriterUnavailable;
            if (self.attempts == 2) return error.StorageOwnerAdmissionPending;
            self.index = entry.slot.index;
        }

        pub fn open(self: *@This(), index: u64) !void {
            self.captured = index;
        }
    };
    var cluster: Cluster = undefined;
    try cluster.init(group_id);
    defer cluster.deinit();
    var rng = std.Random.DefaultPrng.init(512);
    const reader = &cluster.peers[0];
    reader.config.batch_read_probes = true;
    _ = try reader.submit(1, "first", rng.random(), 64);
    _ = try reader.submit(2, "second", rng.random(), 64);
    var sink: Sink = .{};
    try std.testing.expectError(error.RaftApplyWriterUnavailable, reader.readSnapshot(&sink, rng.random(), 2, 64, &sink));
    sink.attempts = 0;
    const rounds = reader.read_probes.rounds;
    try std.testing.expectError(error.ReadApplyBudgetExhausted, reader.readWorkSnapshot(&sink, rng.random(), 1, 64, &sink));
    try std.testing.expectEqual(rounds + 1, reader.read_probes.rounds);
    try std.testing.expectEqual(3, sink.attempts);
    try std.testing.expectEqual(1, sink.index);
    try std.testing.expectEqual(null, sink.captured);
    try std.testing.expectEqual(2, try reader.readWorkSnapshot(&sink, rng.random(), 1, 64, &sink));
    try std.testing.expectEqual(2, sink.captured.?);
}

test "QuePaxa HTTP follower resumes the same slot after apply admission is deferred" {
    const Sink = struct {
        index: u64 = 0,
        failure: ?anyerror = null,
        once: bool = false,
        attempts: usize = 0,
        retryable: bool = true,

        pub fn appliedIndex(self: *@This(), group: u64) !u64 {
            try std.testing.expectEqual(group_id, group);
            return self.index;
        }

        pub fn isApplyRetryable(self: *@This(), err: anyerror) bool {
            return self.retryable and (err == error.RaftApplyWriterUnavailable or err == error.StorageOwnerAdmissionPending or err == error.ApplyStorageFull);
        }

        pub fn applyEntry(self: *@This(), entry: anytype) !void {
            try std.testing.expectEqual(self.index + 1, entry.slot.index);
            self.attempts += 1;
            if (self.failure) |err| {
                if (self.once) self.failure = null;
                return err;
            }
            try std.testing.expectEqualStrings(if (entry.slot.index == 1) "first" else "second", entry.content.bytes());
            self.index = entry.slot.index;
        }
    };
    var cluster: Cluster = undefined;
    try cluster.init(group_id);
    defer cluster.deinit();
    var rng = std.Random.DefaultPrng.init(511);
    for ([_][]const u8{ "first", "second" }, 1..) |bytes, index| {
        try std.testing.expectEqual(@as(u64, index), try cluster.peers[0].submit(index, bytes, rng.random(), 64));
        try cluster.peers[0].announce(2, index);
    }
    const follower = &cluster.peers[2];
    var sink: Sink = .{};
    for ([_]anyerror{ error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending }) |err| {
        sink.failure = err;
        try std.testing.expectEqual(Group.FollowStatus.unavailable, try follower.followOnce(2, &sink, 8));
        try std.testing.expectEqual(@as(u64, 0), sink.index);
    }
    sink.failure = error.ApplicationRecoveryRequired;
    try std.testing.expectError(error.ApplicationRecoveryRequired, follower.followOnce(2, &sink, 8));
    try std.testing.expectEqual(@as(u64, 0), sink.index);

    sink.failure = null;
    try std.testing.expectEqual(Group.FollowStatus.idle, try follower.followOnce(2, &sink, 8));
    try std.testing.expectEqual(@as(u64, 2), sink.index);

    // Read repair may yield the writer without acquiring another quorum or
    // resetting the number of entries this request can durably apply.
    follower.config.batch_read_probes = true;
    const rounds = follower.read_probes.rounds;
    var repairing: Sink = .{ .failure = error.RaftApplyWriterUnavailable, .once = true };
    try std.testing.expectError(error.ReadApplyBudgetExhausted, follower.readBarrier(&repairing, rng.random(), 1, 0));
    try std.testing.expectEqual(1, repairing.index);
    try std.testing.expectEqual(2, repairing.attempts);
    try std.testing.expectEqual(rounds + 1, follower.read_probes.rounds);
    repairing.failure = error.StorageOwnerAdmissionPending;
    try std.testing.expectEqual(2, try follower.readBarrier(&repairing, rng.random(), 1, 0));
    try std.testing.expectEqual(4, repairing.attempts);
    try std.testing.expectEqual(rounds + 2, follower.read_probes.rounds);

    var busy: Sink = .{ .failure = error.RaftApplyWriterUnavailable };
    try std.testing.expectError(error.RaftApplyWriterUnavailable, follower.readBarrier(&busy, rng.random(), 1, 0));
    try std.testing.expectEqual(2, busy.attempts);
    busy.retryable = false;
    try std.testing.expectError(error.RaftApplyWriterUnavailable, follower.readBarrier(&busy, rng.random(), 1, 0));
    try std.testing.expectEqual(3, busy.attempts);
    try std.testing.expectEqual(0, busy.index);

    // A cold owner may need multiple yields to admit the same entry.
    // Even a large read budget cannot reset the writer retry bound or
    // collect another quorum. Recovery still starts at the first entry.
    const before = follower.read_probes.rounds;
    var cold: Sink = .{ .failure = error.StorageOwnerAdmissionPending };
    try std.testing.expectError(error.StorageOwnerAdmissionPending, follower.readBarrier(&cold, rng.random(), 64, 0));
    try std.testing.expectEqual(33, cold.attempts);
    try std.testing.expectEqual(0, cold.index);
    try std.testing.expectEqual(before + 1, follower.read_probes.rounds);
    cold.failure = null;
    try std.testing.expectEqual(2, try follower.readBarrier(&cold, rng.random(), 2, 0));
    try std.testing.expectEqual(35, cold.attempts);
    try std.testing.expectEqual(before + 2, follower.read_probes.rounds);

    // A full projection can resume in the follower, but a strong read
    // must fail without spending its writer-contention budget on ENOSPC.
    var full: Sink = .{ .failure = error.ApplyStorageFull };
    try std.testing.expectError(error.ApplyStorageFull, follower.readBarrier(&full, rng.random(), 64, 0));
    try std.testing.expectEqual(1, full.attempts);
    try std.testing.expectEqual(0, full.index);
    try std.testing.expect(follower.projection_retry_after_ns != null);
    // Pin the retry deadline to avoid depending on the network round time.
    follower.projection_retry_after_ns = std.math.maxInt(i96);
    try std.testing.expectEqual(Group.FollowStatus.unavailable, try follower.followOnce(2, &full, 8));
    try std.testing.expectError(error.ApplyStorageFull, follower.applyThrough(1, &full, 1));
    try std.testing.expectError(error.ApplyStorageFull, follower.readBarrier(&full, rng.random(), 64, 0));
    try std.testing.expectEqual(0, full.index);
    try std.testing.expectEqual(1, full.attempts);
    full.failure = null;
    follower.projection_retry_after_ns = 0;
    try std.testing.expectEqual(2, try follower.readBarrier(&full, rng.random(), 64, 0));
    try std.testing.expectEqual(3, full.attempts);
    try std.testing.expectEqual(null, follower.projection_retry_after_ns);
}

test "QuePaxa HTTP follower batches cold catch-up within the response budget and rejects invalid range requests" {
    try exerciseColdCatchUp(.follow);
}

test "QuePaxa HTTP cold strong reads repair a learned range within a fresh quorum bound" {
    try exerciseColdCatchUp(.strong_read);
}

fn exerciseColdCatchUp(comptime operation: enum { follow, strong_read }) !void {
    const qp = @import("quepaxa");
    const FollowerLog = qp.ReplicaLog(3, qp.testing.MemoryWal);
    const Follower = antfly.quepaxa.Peer(FollowerLog);
    const Wire = FollowerLog.PeerProtocol;
    const Http = transport.http_common;
    const Trace = struct {
        inner: Http.RequestExecutor,
        key: [32]u8,
        range_error: ?u16 = null,
        racing_follower: ?*Follower = null,
        fail_allocation: bool = false,
        limit_response: bool = false,
        online: bool = true,
        ranges: usize = 0,
        single: usize = 0,

        // Only the donor branch touches the counters. The injected catch-up
        // needs to issue a lookup while the candidate request is in flight.
        fn concurrent(_: *const anyopaque) bool {
            return true;
        }

        fn exchange(ptr: *anyopaque, alloc: std.mem.Allocator, req: Http.HttpRequest) !Http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const frame = try Wire.decode(&self.key, 1 << 20, req.body);
            if (!self.online or frame.to != members[0]) return .{ .status = 503 };
            switch (frame.message) {
                .lookup_range, .candidate_range => {
                    self.ranges += 1;
                    if (self.racing_follower) |follower| {
                        // The independent follower learns this slot during
                        // the read's candidate RPC. Lose that RPC's reply.
                        self.racing_follower = null;
                        if (!try follower.catchUp(0, frame.slot.index)) return error.ExpectedDecision;
                        return .{ .status = 503 };
                    }
                    if (self.fail_allocation) {
                        self.fail_allocation = false;
                        return error.OutOfMemory;
                    }
                    if (self.range_error) |status| {
                        self.range_error = null;
                        return .{ .status = status };
                    }
                },
                .lookup, .candidate => self.single += 1,
                .read_probe => {},
                else => return error.UnexpectedPeerMessage,
            }
            // Exercise the HTTP client's own size check without changing
            // the frame budget advertised to the donor.
            var bounded = req;
            if (self.limit_response and frame.message != .read_probe)
                bounded.max_response_bytes = Wire.content_frame_overhead + "payload".len;
            return self.inner.execute(alloc, bounded);
        }
    };
    const Sink = struct {
        index: u64 = 0,
        refuse_at: u64 = 1,
        refusals: usize = 0,
        failure: anyerror = error.RaftApplyWriterUnavailable,

        pub fn isApplyRetryable(_: *@This(), err: anyerror) bool {
            return err == error.RaftApplyWriterUnavailable or err == error.StorageOwnerAdmissionPending;
        }

        pub fn appliedIndex(self: *@This(), group: u64) !u64 {
            try std.testing.expectEqual(group_id, group);
            return self.index;
        }

        pub fn applyEntry(self: *@This(), entry: FollowerLog.Entry) !void {
            try std.testing.expectEqual(self.index + 1, entry.slot.index);
            try std.testing.expectEqual(@as(u128, self.index + 1), entry.content.request);
            try std.testing.expectEqualStrings("payload", entry.content.bytes());
            if (entry.slot.index == self.refuse_at and self.refusals > 0) {
                self.refusals -= 1;
                return self.failure;
            }
            self.index = entry.slot.index;
        }
    };
    var cluster: Cluster = undefined;
    try cluster.initGroups(group_id, 48, true, members, null);
    defer cluster.deinit();
    const donor = &cluster.peers[0];
    var rng = std.Random.DefaultPrng.init(7);
    for (1..6) |index| try std.testing.expectEqual(@as(u64, index), try donor.submit(index, "payload", rng.random(), 64));

    const cfg: FollowerLog.Config = .{ .node = members[2], .group = group_id, .epoch = 1, .members = members, .ordered_membership = true, .application = 48 };
    const Mode = enum { full, limited, oversized, local_limit, invalid, allocation_pressure, handoff, tail_handoff, single_handoff, persistent, uncertain, racing_follow };
    const modes: []const Mode = if (operation == .follow)
        &.{ .full, .limited, .oversized, .local_limit, .invalid, .allocation_pressure, .handoff, .tail_handoff, .single_handoff, .persistent, .uncertain }
    else
        &.{ .full, .limited, .oversized, .local_limit, .invalid, .racing_follow };
    for (modes) |mode| {
        var wal = qp.testing.MemoryWal{ .allocator = a };
        defer wal.deinit();
        var log = try FollowerLog.create(a, &wal, cfg);
        defer log.deinit();
        var trace: Trace = .{
            .inner = cluster.http.executor(),
            .key = cfg.peerKey(donor.config.key),
            .fail_allocation = mode == .allocation_pressure,
            .limit_response = mode == .local_limit or mode == .single_handoff,
            .range_error = switch (mode) {
                .oversized => 413,
                .invalid => 400,
                else => null,
            },
        };
        var follower: Follower = .{
            .alloc = a,
            .io = std.testing.io,
            .log = &log,
            .transport = .{ .ptr = &trace, .vtable = &.{ .execute = Trace.exchange, .supports_concurrent_requests = Trace.concurrent } },
            .config = .{
                .key = donor.config.key,
                .endpoints = donor.config.endpoints,
                .request_timeout_ms = 2000,
                .max_frame_bytes = if (mode == .limited)
                    Wire.range_frame_overhead + 2 * try Wire.Range.entrySize(.{ .value = 0, .request = 0, .bytes = "payload" })
                else
                    1 << 20,
            },
        };
        var sink: Sink = .{};
        const before_reads = wal.reads;
        if (mode == .handoff or mode == .tail_handoff or mode == .single_handoff) {
            sink.refuse_at = if (mode == .tail_handoff) 5 else 1;
            sink.refusals = 2;
        }
        if (mode == .persistent or mode == .uncertain) {
            sink.refusals = 4;
            sink.failure = if (mode == .persistent) error.StorageOwnerAdmissionPending else error.ApplicationRecoveryRequired;
            if (mode == .persistent) {
                try std.testing.expectEqual(.unavailable, try follower.followOnce(0, &sink, 12));
                try std.testing.expectEqual(1, sink.refusals);
            } else {
                try std.testing.expectError(error.ApplicationRecoveryRequired, follower.followOnce(0, &sink, 12));
                try std.testing.expectEqual(3, sink.refusals);
            }
            try std.testing.expectEqual(0, sink.index);
            try std.testing.expectEqual(1, log.committed);
            try std.testing.expectEqual(1, trace.ranges);
            continue;
        }
        if (mode == .racing_follow) trace.racing_follower = &follower;
        if (operation == .strong_read and mode == .invalid) {
            try std.testing.expectError(error.ReadSlotUnavailable, follower.readBarrier(&sink, rng.random(), 5, 0));
            try std.testing.expectEqual(0, log.committed);
            try std.testing.expectEqual(0, sink.index);
            continue;
        }
        if (mode == .invalid or mode == .allocation_pressure) {
            try std.testing.expectEqual(.unavailable, try follower.followOnce(0, &sink, 12));
            try std.testing.expectEqual(1, trace.ranges);
            try std.testing.expectEqual(0, trace.single);
            try std.testing.expectEqual(0, sink.index);
            try std.testing.expectEqual(0, log.committed);
            if (mode == .invalid) continue;
        }
        switch (operation) {
            .follow => try std.testing.expectEqual(.idle, try follower.followOnce(0, &sink, 12)),
            .strong_read => {
                try std.testing.expectEqual(5, try follower.readBarrier(&sink, rng.random(), 5, 0));
                trace.online = false;
                try std.testing.expectError(error.QuorumUnavailable, follower.readBarrier(&sink, rng.random(), 0, 0));
            },
        }
        try std.testing.expectEqual(5, sink.index);
        try std.testing.expectEqual(0, sink.refusals);
        // Only the independent follower's slot lacks a retained frame.
        // A retried local writer handoff still reuses its validated bytes.
        try std.testing.expectEqual(before_reads + @intFromBool(mode == .racing_follow), wal.reads);
        try std.testing.expectEqual(try donor.log.prefixHash(5), try log.prefixHash(5));
        const ranges: usize = switch (mode) {
            .full, .handoff, .tail_handoff => if (operation == .follow) 2 else 1,
            .limited => if (operation == .follow) 4 else 2,
            .oversized => if (operation == .follow) 3 else 2,
            .local_limit, .single_handoff => if (operation == .follow) 6 else 4,
            .allocation_pressure => 3,
            .racing_follow => 2,
            .invalid, .persistent, .uncertain => unreachable,
        };
        const singles: usize = switch (mode) {
            .full, .handoff, .tail_handoff => 0,
            .limited => if (operation == .follow) 0 else 1,
            .oversized => 1,
            .local_limit, .single_handoff => 5,
            .allocation_pressure => 0,
            .racing_follow => 1,
            .invalid, .persistent, .uncertain => unreachable,
        };
        try std.testing.expectEqual(ranges, trace.ranges);
        try std.testing.expectEqual(singles, trace.single);
    }
}

test "QuePaxa HTTP overlapping register reads and writes admit a linearization with preferred replica down" {
    var cluster: Cluster = undefined;
    try cluster.init(group_id);
    defer cluster.deinit();
    cluster.stop(0);
    try @import("read_history.zig").run(Group, &cluster.peers, group_id, cluster.dir);
}

test "QuePaxa HTTP conditional append binds both the application profile and predecessor" {
    var cluster: Cluster = undefined;
    try cluster.initWithApplication(group_id, 47);
    defer cluster.deinit();
    const sender = &cluster.peers[0];
    const shared = sender.config.key;
    const config = sender.log.config;
    var wrong = config;
    wrong.application = 48;
    try expectRejected(&cluster.http, cluster.endpoints[1], shared, members[0], members[1], 403);
    try expectRejected(&cluster.http, cluster.endpoints[1], wrong.peerKey(shared), members[0], members[1], 403);
    try expectRejected(&cluster.http, cluster.endpoints[1], config.peerKey(shared), members[0], members[1], 200);
    var rng = std.Random.DefaultPrng.init(889);
    try std.testing.expectError(error.PrefixChanged, sender.submitAfter(1, 51, "first", rng.random(), 16));
    try std.testing.expectEqual(@as(u64, 1), try sender.submitAfter(0, 51, "first", rng.random(), 16));
    try std.testing.expectEqual(@as(u64, 2), try sender.submitAfter(1, 52, "second", rng.random(), 16));
    // A lost acknowledgment has exactly one authorized predecessor.
    try std.testing.expectEqual(@as(u64, 1), try sender.submitAfter(0, 51, "first", rng.random(), 0));
    try std.testing.expectError(error.PrefixChanged, sender.submitAfter(2, 51, "first", rng.random(), 16));
    try std.testing.expectError(error.RequestConflict, sender.submitAfter(0, 51, "changed", rng.random(), 16));
    try std.testing.expectError(error.PrefixChanged, sender.submitAfter(0, 53, "delayed", rng.random(), 16));
    try std.testing.expectEqual(@as(u64, 2), sender.log.committed);
}

test "QuePaxa HTTP an optimistic predecessor cannot skip an intervening decision" {
    var cluster: Cluster = undefined;
    try cluster.init(group_id);
    defer cluster.deinit();
    var rng = std.Random.DefaultPrng.init(78);
    const random = rng.random();
    const sink = struct {
        cursor: u64 = 0,
        pub fn appliedIndex(self: @This(), _: u64) !u64 {
            return self.cursor;
        }
    };
    const preferred = &cluster.peers[0];
    try std.testing.expectEqual(@as(?u64, null), try preferred.locallyAppliedPredecessor(sink{}));
    try std.testing.expectEqual(@as(u64, 1), try preferred.submit(41, "first", random, 128));
    try std.testing.expectEqual(@as(?u64, null), try preferred.locallyAppliedPredecessor(sink{}));
    const prefix = (try preferred.locallyAppliedPredecessor(sink{ .cursor = 1 })).?;
    const competitor = &cluster.peers[1];
    try std.testing.expectEqual(@as(u64, 2), try competitor.submit(42, "intervening", random, 128));
    try std.testing.expectError(error.PrefixChanged, preferred.submitAfter(prefix, 43, "stale", random, 128));
    try std.testing.expectEqual(@as(?u64, null), try preferred.log.receipt(43, Log.digest(43, "stale")));
    try std.testing.expectEqual(@as(?u64, null), try preferred.locallyAppliedPredecessor(sink{ .cursor = 1 }));
    try std.testing.expectEqual(@as(?u64, 2), try preferred.locallyAppliedPredecessor(sink{ .cursor = 2 }));
}

test "QuePaxa HTTP return image authenticates auxiliary provenance and bounds its size" {
    const images = antfly.replication.return_image;
    const iface = @import("raft_engine").runtime.storage_iface;
    const Example = struct {
        const bytes = "snapshot bytes";
        const manifest = "application manifest";

        fn len(_: *anyopaque) u64 {
            return bytes.len;
        }

        fn write(_: *anyopaque, writer: *std.Io.Writer) !void {
            try writer.writeAll(bytes);
        }

        fn read(_: *anyopaque, alloc: std.mem.Allocator) ![]u8 {
            return alloc.dupe(u8, bytes);
        }

        fn proof(_: *anyopaque) []const u8 {
            return manifest;
        }

        fn deinit(_: *anyopaque) void {}

        fn materialize(ptr: *anyopaque, _: std.mem.Allocator) !iface.SnapshotMaterialization {
            return .{ .artifact = .{ .ptr = ptr, .vtable = &.{
                .len = len,
                .write_to = write,
                .read_all = read,
                .application_manifest = proof,
                .deinit = deinit,
            } } };
        }
    };
    var context: u8 = 0;
    const source: iface.SnapshotSource = .{
        .ptr = &context,
        .vtable = &.{ .materialize = Example.materialize, .deinit = Example.deinit },
    };
    var artifact = try source.materialize(a);
    defer artifact.deinit(a);
    const image: images.Image = .{ .bytes = Example.bytes, .manifest = Example.manifest };
    try std.testing.expectEqual(try image.digest(), try images.digestMaterialization(artifact));
    try std.testing.expect(!std.mem.eql(u8, &try image.digest(), &try (images.Image{ .bytes = Example.bytes }).digest()));

    const Capture = antfly.replication.return_export.Capture;
    const plan: antfly.replication.handoff.ReturnPlan = .{
        .migration = 1,
        .source_group = 1,
        .source_epoch = 1,
        .source_application = 1,
        .source_incarnation = "11111111111111111111111111111111".*,
        .cut = 2,
        .prefix_hash = @splat(0),
        .target_group = 1,
        .target_incarnation = "22222222222222222222222222222222".*,
        .source_voters = &.{1},
        .target_voters = &.{2},
        .snapshot_sha256 = @splat(0),
        .receipts_sha256 = @splat(0),
    };
    const rejected: Capture = .{ .source = source, .draft = .{ .arena = std.heap.ArenaAllocator.init(a), .plan = plan, .receipts = &.{} } };
    try std.testing.expectError(error.HandoffSnapshotTooLarge, rejected.materialize(Example.bytes.len));
    const allowed: Capture = .{ .source = source, .draft = .{ .arena = std.heap.ArenaAllocator.init(a), .plan = plan, .receipts = &.{} } };
    var captured = try allowed.materialize(Example.bytes.len + Example.manifest.len);
    defer captured.deinit();
    try std.testing.expectEqualStrings(Example.manifest, captured.application_manifest);
    try std.testing.expectEqual(try image.digest(), captured.plan.snapshot_sha256);
}

test "experimental native return HTTP old majority recovers a return seal and cold Raft majority preserves replay admission" {
    try checkRaftReturn(.recover);
}

test "experimental native return HTTP a sealed Raft return plan cannot attest a different application image" {
    try checkRaftReturn(.crossed_image);
}

test "experimental native return HTTP a sealed Raft return plan cannot attest a different request fingerprint" {
    try checkRaftReturn(.crossed_request);
}

test "experimental native return HTTP writing after a Raft return draft prevents sealing its stale cut" {
    try checkRaftReturn(.intervening_write);
}

fn checkRaftReturn(comptime scenario: enum { recover, crossed_image, crossed_request, intervening_write }) !void {
    const raft = @import("raft_engine");
    const storage = antfly.raft.storage;
    const Handoff = antfly.replication.handoff;
    const Store = antfly.data.RaftApplyStore;
    const Cursor = antfly.quepaxa.CheckpointedApply;
    const Observer = struct {
        fn apply(_: *anyopaque, machine: raft.runtime.storage_iface.StateMachine, group: u64, entry: raft.core.Entry) !Cursor.Observation {
            try machine.applyReady(group, null, &.{entry}, &.{});
            return .{};
        }

        fn rejection(_: []const u8) anyerror {
            return error.UnsupportedApplicationResult;
        }
    };
    const incarnation = "11111111111111111111111111111111".*;
    const verification_root: [32]u8 = @splat(92);
    var cluster: Cluster = undefined;
    try cluster.initScoped(group_id, Store.handoff_application, true, members, null, null, incarnation);
    defer cluster.deinit();
    const io = std.testing.io;
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{cluster.dir.sub_path});
    defer a.free(root);
    var rng = std.Random.DefaultPrng.init(83);
    const random = rng.random();
    const writer = &cluster.peers[0];
    try std.testing.expectError(error.PrefixChanged, writer.sealForRaft(.{ .cut = 2, .plan_digest = @splat(73) }, random, 32));
    const identity = antfly.replication.request_identity;
    const request: antfly.db.types.BatchRequest = .{ .writes = &.{.{ .key = "retained", .value = "{\"status\":\"yes\"}" }} };
    const identified = scenario == .recover or scenario == .crossed_request;
    const canonical = if (identified) try antfly.data.raft_batch.encode(a, "docs", request) else "";
    defer if (identified) a.free(canonical);
    const command = if (identified) blk: {
        var admitted = request;
        admitted.timestamp_ns = 7;
        const encoded = try antfly.data.raft_batch.encode(a, "docs", admitted);
        defer a.free(encoded);
        break :blk try identity.addToBatch(a, identity.digest(canonical), encoded);
    } else "put:retained=yes";
    defer if (identified) a.free(command);
    try std.testing.expectEqual(@as(u64, 1), try writer.submit(11, command, random, 32));
    const source_root = try std.fmt.allocPrint(a, "{s}/writer", .{root});
    defer a.free(source_root);
    const destination: antfly.replication.return_export.Destination = .{
        .migration = 64,
        .group = group_id,
        .incarnation = "22222222222222222222222222222222".*,
        .voters = &.{ 21, 22, 23 },
    };
    var draft = blk: {
        var store = try Store.init(a, .{ .root_dir = source_root });
        defer store.deinit();
        var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = store.snapshotBuilder() };
        const dir = try cluster.dir.dir.openDir(io, "writer", .{});
        defer dir.close(io);
        const observer: Cursor.Observer = .{ .native_policy = .allow_native, .ptr = &machine, .apply = Observer.apply, .rejection = Observer.rejection };
        var application = try Cursor.openWithResults(io, dir, writer.log, machine.stateMachine(), .create, observer);
        defer application.deinit();
        const limits: antfly.replication.return_export.Limits = .{ .entries = 1, .snapshot_bytes = 4096 };
        try std.testing.expectError(error.ConflictingHandoff, writer.draftRaftReturn(&application, destination, limits));
        try writer.applyThrough(1, &application, 1);
        try std.testing.expectError(error.HandoffEntryLimitExceeded, writer.draftRaftReturn(&application, destination, .{ .entries = 0, .snapshot_bytes = 4096 }));
        try std.testing.expectError(error.HandoffSnapshotTooLarge, writer.draftRaftReturn(&application, destination, .{ .entries = 1, .snapshot_bytes = 1 }));
        break :blk try writer.draftRaftReturn(&application, destination, limits);
    };
    defer draft.deinit();
    if (scenario == .crossed_image) {
        const crossed = try draft.arena.allocator().dupe(u8, draft.snapshot);
        const value = std.mem.indexOf(u8, crossed, "yes") orelse return error.MissingSnapshotValue;
        @memcpy(crossed[value..][0..3], "bad");
        draft.snapshot = crossed;
        std.crypto.hash.sha2.Sha256.hash(crossed, &draft.plan.snapshot_sha256, .{});
    } else if (scenario == .crossed_request) {
        const altered = try draft.arena.allocator().dupe(Handoff.ReplayReceipt, draft.receipts);
        altered[0].request_digest = @splat(9);
        draft.receipts = altered;
        draft.plan.receipts_sha256 = try Handoff.replayReceiptHash(altered, draft.plan.cut);
    }
    const snapshot = draft.snapshot;
    const receipts = draft.receipts;
    const migration = draft.plan;
    try std.testing.expectEqual(1, receipts.len);
    try std.testing.expectEqual(11, receipts[0].request);
    if (scenario == .recover)
        try std.testing.expectEqualDeep(@as(?identity.Digest, identity.digest(canonical)), receipts[0].request_digest);
    const plan: Log.RaftReturn = .{ .cut = migration.cut, .plan_digest = try migration.digest() };
    if (scenario == .intervening_write) {
        try std.testing.expectEqual(@as(u64, 2), try writer.submit(12, "put:retained=new", random, 32));
        try std.testing.expectError(error.PrefixChanged, writer.sealForRaft(plan, random, 32));
        try std.testing.expectEqual(@as(u64, 3), try writer.submit(13, "put:retained=later", random, 32));
        return;
    }
    try std.testing.expectEqual(@as(u64, 2), try writer.sealForRaft(plan, random, 32));
    try std.testing.expectEqual(@as(u64, 2), try writer.sealForRaft(plan, random, 0));
    // Lose the decider before announcing the seal. The only available quorum
    // must discover the decision from votes when it tries another write.
    cluster.stop(0);
    cluster.stop(2);
    try cluster.recover(2);
    const survivor = &cluster.peers[2];
    try std.testing.expectError(error.ConfigurationSealed, survivor.submit(12, "put:stale=yes", random, 128));
    try std.testing.expectEqual(@as(u64, 2), try survivor.sealForRaft(plan, random, 0));
    try std.testing.expectEqualDeep(plan, try survivor.log.raftReturn(a));
    try std.testing.expectError(error.WrongSuccessor, survivor.sealForRaft(.{ .cut = 2, .plan_digest = @splat(74) }, random, 32));
    try std.testing.expectError(error.WrongSuccessor, survivor.reconfigure(&members, random, 32));

    var seals: [2]Handoff.Receipt = undefined;
    for ([_]usize{ 2, 1 }, &seals) |index, *seal| {
        const peer = &cluster.peers[index];
        if (index == 1) {
            try survivor.announce(index, 1);
            try survivor.announce(index, 2);
        }
        const projection = try std.fmt.allocPrint(a, "{s}/applied-{d}", .{ root, index });
        defer a.free(projection);
        const name = std.fs.path.basename(projection);
        try cluster.dir.dir.createDir(io, name, .default_dir);
        const dir = try cluster.dir.dir.openDir(io, name, .{});
        defer dir.close(io);
        const key = Handoff.voterKey(verification_root, group_id, peer.log.config.node);
        {
            var store = try Store.init(a, .{ .root_dir = projection });
            defer store.deinit();
            var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = store.snapshotBuilder() };
            const observer: Cursor.Observer = .{ .native_policy = .allow_native, .ptr = &machine, .apply = Observer.apply, .rejection = Observer.rejection };
            var application = try Cursor.openWithResults(io, dir, peer.log, machine.stateMachine(), .create, observer);
            defer application.deinit();
            try std.testing.expectError(error.ConflictingHandoff, peer.attestRaftReturn(migration, &application, snapshot, receipts, key));
            try peer.applyThrough(migration.cut, &application, 2);
        }
        var store = try Store.init(a, .{ .root_dir = projection });
        defer store.deinit();
        var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = store.snapshotBuilder() };
        const observer: Cursor.Observer = .{ .native_policy = .allow_native, .ptr = &machine, .apply = Observer.apply, .rejection = Observer.rejection };
        var recovered = try Cursor.openWithResults(io, dir, peer.log, machine.stateMachine(), .recover, observer);
        defer recovered.deinit();
        if (scenario == .crossed_image or scenario == .crossed_request) {
            try std.testing.expectError(error.ConflictingHandoff, peer.attestRaftReturn(migration, &recovered, snapshot, receipts, key));
            continue;
        }
        seal.* = try peer.attestRaftReturn(migration, &recovered, snapshot, receipts, key);
        try std.testing.expectEqual(peer.log.config.node, seal.node);
        const result_file = try dir.openFile(io, "quepaxa-results.v1", .{ .mode = .read_write });
        defer result_file.close(io);
        try result_file.writePositionalAll(io, "bad", 0);
        try std.testing.expectError(error.InvalidApplicationResult, peer.attestRaftReturn(migration, &recovered, snapshot, receipts, key));
    }
    if (scenario == .crossed_image or scenario == .crossed_request) return;

    const authorization: Handoff.Authorization = .{ .verification_root = verification_root, .plan_digest = plan.plan_digest };
    const raft_voters = migration.target_voters;
    var returned: [3]ReturnedRaftVoter = @splat(.{});
    defer for (&returned) |*voter| voter.deinit();

    for (&returned, raft_voters) |*voter, id| {
        voter.root = try std.fmt.allocPrint(a, "{s}/returned-{d}", .{ root, id });
        voter.catalog_path = try std.fmt.allocPrint(a, "{s}/catalog", .{voter.root.?});
        {
            var store = try antfly.data.ApplyStore.init(a, .{ .root_dir = voter.root.? });
            defer store.deinit();
            try storage.WalReplicaState.stageRaftReturn(a, voter.root.?, id, .{}, migration, authorization, &seals, snapshot, receipts, &store);
        }
        try voter.open(id, migration, authorization.plan_digest, true);
    }

    try connectReturnedRaftVoters(&returned);
    try electReturnedRaftLeader(&returned, 0);
    try expectReturnedRaftReplay(&returned[0], command, canonical);
    for (returned[1..]) |*voter| {
        const follower_history: antfly.raft.Host.ReturnedHistory = .{ .host = voter.managed.?.http_host.host, .group = group_id, .id = 11 };
        try std.testing.expectError(error.NotLeader, follower_history.lookup());
        try std.testing.expectError(error.ProposalDropped, voter.managed.?.http_host.host.propose(group_id, command));
        try std.testing.expectError(error.NotLeader, voter.managed.?.http_host.host.proposeIdentified(group_id, .{
            .request_id = 11,
            .bytes = command,
        }));
    }

    const leader = returned[0].managed.?.http_host.host;
    try std.testing.expectError(error.TestApplicationAdmissionDenied, leader.proposeIdentified(group_id, .{ .request_id = 12, .bytes = "put:denied=yes" }));
    const first_write = try leader.proposeIdentified(group_id, .{ .request_id = 13, .bytes = "put:retained=updated" });
    try applyReturnedRaftThrough(&returned, first_write.accepted.accepted_index);
    for (&returned) |*voter| try voter.expectRow("updated");

    // Reopen just the other two voters from their durable catalogs and WALs.
    // The former leader's listener and disk stay closed during the election.
    for (&returned) |*voter| voter.close();
    for (returned[1..], raft_voters[1..]) |*voter, id| {
        try voter.open(id, migration, authorization.plan_digest, false);
    }
    try connectReturnedRaftVoters(&returned);
    try electReturnedRaftLeader(&returned, 1);
    try expectReturnedRaftReplay(&returned[1], command, canonical);
    const successor = returned[1].managed.?.http_host.host;
    const second_write = try successor.proposeIdentified(group_id, .{ .request_id = 14, .bytes = "put:retained=after-failover" });
    try applyReturnedRaftThrough(&returned, second_write.accepted.accepted_index);
    for (returned[1..]) |*voter| try voter.expectRow("after-failover");

    // The returning voter must use the new leader's append path to catch up.
    try returned[0].open(raft_voters[0], migration, authorization.plan_digest, false);
    try returned[0].expectRow("updated");
    try connectReturnedRaftVoters(&returned);
    const final_write = try successor.proposeIdentified(group_id, .{ .request_id = 15, .bytes = "put:retained=converged" });
    try applyReturnedRaftThrough(&returned, final_write.accepted.accepted_index);
    for (&returned) |*voter| try voter.expectRow("converged");

    // Take the HTTP hosts offline before inspecting the raw return WAL.
    // Current persistence must reject the change without advancing the log.
    for (&returned) |*voter| voter.close();
    {
        var store = try antfly.data.ApplyStore.init(a, .{ .root_dir = returned[0].root.? });
        defer store.deinit();
        var durable = try storage.WalReplicaState.initReturning(a, returned[0].root.?, raft_voters[0], .{}, migration, authorization.plan_digest, antfly.data.raft_return_writer.application(&store));
        defer durable.deinit();
        const last_index = try durable.storage().lastIndex();
        const lsn = durable.wal.lastLsn();
        const learner: raft_engine.core.ConfChange = .{ .change_type = .add_learner_node, .node_id = 24 };
        const encoded = try learner.encode(a);
        defer a.free(encoded);
        const change: raft_engine.core.Entry = .{
            .term = try durable.storage().term(last_index),
            .index = last_index + 1,
            .entry_type = .conf_change,
            .data = encoded,
        };
        try std.testing.expectError(error.ConflictingHandoff, durable.groupStorage().persistReady(group_id, .{ .entries = &.{change} }));
        try std.testing.expectEqual(last_index, try durable.storage().lastIndex());
        try std.testing.expectEqual(lsn, durable.wal.lastLsn());

        // Cold admission must also reject the same uncommitted change if an
        // older writer persisted it before this guard was introduced.
        try storage.wal_replica_state.ReturnTestFixture.appendLegacyChange(&durable, change);
    }
    try std.testing.expectError(error.ConflictingHandoff, returned[0].open(raft_voters[0], migration, authorization.plan_digest, false));
}

const raft_engine = @import("raft_engine");

const ReturnedRaftVoter = struct {
    root: ?[]u8 = null,
    catalog_path: ?[]u8 = null,
    factory: Factory = undefined,
    store: antfly.data.ApplyStore = undefined,
    bindings: [1]antfly.raft.return_admission.Binding = undefined,
    managed: ?antfly.raft.ManagedHttpHost = null,
    endpoint: ?[]u8 = null,

    const Factory = struct {
        fallback: raft_engine.core.MemoryStorage,
        voters: []const u64,

        fn build(ptr: *anyopaque, record: antfly.raft.storage.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = self.voters,
                        .election_tick = 10,
                        .heartbeat_tick = 1,
                    },
                    .storage = self.fallback.storage(),
                },
                .initial_voters = self.voters,
                .bootstrap = .persisted,
            };
        }

        fn downstream(_: *anyopaque, context: raft_engine.core.ProposalAdmission.Context) !void {
            for (context.proposed_entries) |entry| {
                if (std.mem.eql(u8, entry.data, "put:denied=yes")) return error.TestApplicationAdmissionDenied;
            }
        }
    };

    fn open(self: *ReturnedRaftVoter, id: u64, migration: antfly.replication.handoff.ReturnPlan, authorized: [32]u8, create: bool) !void {
        self.factory = .{ .fallback = raft_engine.core.MemoryStorage.init(a), .voters = migration.target_voters };
        errdefer self.factory.fallback.deinit();
        self.store = try antfly.data.ApplyStore.init(a, .{ .root_dir = self.root.? });
        errdefer self.store.deinit();
        self.bindings[0] = .{ .plan = migration, .authorized = authorized, .application = antfly.data.raft_return_writer.application(&self.store) };
        self.managed = try antfly.raft.ManagedHttpHost.init(a, .{
            .http = .{
                .host = .{ .local_node_id = id, .replica_root_dir = self.root.?, .replica_catalog_path = self.catalog_path.?, .replica_state_backend = .wal },
                .transport = .{
                    .driver = .{ .async_send_worker_count = 0 },
                    .snapshot = .{ .root_dir = self.root.? },
                },
            },
        }, .{
            .http = .{ .host = .{
                .io = std.testing.io,
                .descriptor_factory = .{ .ptr = &self.factory, .vtable = &.{ .build_descriptor = Factory.build } },
                .data_proposal_admission = .{ .ptr = &self.factory, .check = Factory.downstream },
            } },
            .data_snapshot_builder = self.store.snapshotBuilder(),
            .raft_returns = &self.bindings,
        });
        errdefer {
            self.managed.?.deinit();
            self.managed = null;
        }
        const host = self.managed.?.http_host.host;
        if (create) _ = try host.ensureReplica(.{ .local_node_id = id, .group_id = group_id, .replica_id = id });
        try std.testing.expect(host.hasReplica(group_id));
        try self.managed.?.start();
        self.endpoint = try self.managed.?.baseUri(a);
    }

    fn close(self: *ReturnedRaftVoter) void {
        if (self.managed) |*host| {
            host.deinit();
            self.managed = null;
            self.store.deinit();
            self.factory.fallback.deinit();
        }
        if (self.endpoint) |uri| a.free(uri);
        self.endpoint = null;
    }

    fn deinit(self: *ReturnedRaftVoter) void {
        self.close();
        if (self.catalog_path) |path| a.free(path);
        if (self.root) |root| a.free(root);
    }

    fn durable(self: *const ReturnedRaftVoter) *antfly.raft.storage.WalReplicaState {
        return self.managed.?.owned_wal_replica_provider.?.stateForGroup(group_id).?;
    }

    fn expectRow(self: *ReturnedRaftVoter, value: []const u8) !void {
        const rows = try self.store.groupState(a, group_id);
        defer {
            for (rows) |row| {
                a.free(row.key);
                a.free(row.value);
            }
            a.free(rows);
        }
        try std.testing.expectEqual(1, rows.len);
        try std.testing.expectEqualStrings("retained", rows[0].key);
        try std.testing.expectEqualStrings(value, rows[0].value);
    }
};

fn connectReturnedRaftVoters(voters: []ReturnedRaftVoter) !void {
    for (voters) |*local| {
        const managed = if (local.managed) |*host| host else continue;
        for (voters, local.bindings[0].plan.target_voters) |*peer, id| {
            if (peer == local) continue;
            const uri = peer.endpoint orelse continue;
            _ = try managed.http_host.upsertResolvedPeerEndpoints(group_id, id, &.{.{ .protocol = .http, .address = uri, .metadata = "" }});
        }
    }
}

fn progressReturnedRaftVoters(voters: []ReturnedRaftVoter) !void {
    for (voters) |*voter| {
        if (voter.managed) |*host| _ = try host.runProgressRoundBounded(32, 32);
    }
}

fn electReturnedRaftLeader(voters: []ReturnedRaftVoter, index: usize) !void {
    const candidate = voters[index].managed.?.http_host.host;
    try candidate.campaignGroup(group_id);
    for (0..48) |_| {
        try progressReturnedRaftVoters(voters);
        if (candidate.isLocalLeader(group_id)) return;
    }
    return error.RaftReturnElectionDidNotFinish;
}

fn applyReturnedRaftThrough(voters: []ReturnedRaftVoter, index: u64) !void {
    for (0..48) |_| {
        for (voters) |*voter| {
            const host = if (voter.managed) |*managed| managed.http_host.host else continue;
            if (host.isLocalLeader(group_id)) try host.runtime_host.tickGroup(group_id);
        }
        try progressReturnedRaftVoters(voters);
        for (voters) |*voter| {
            if (voter.managed != null and voter.durable().completedAppliedIndex() < index) break;
        } else return;
    }
    return error.RaftReturnApplyDidNotFinish;
}

fn expectReturnedRaftReplay(voter: *ReturnedRaftVoter, command: []const u8, canonical: []const u8) !void {
    const host = voter.managed.?.http_host.host;
    const before = try voter.durable().storage().lastIndex();
    const replay = try host.proposeIdentified(group_id, .{ .request_id = 11, .bytes = command });
    try std.testing.expectEqual(1, try replay.replayed.requireSuccess());
    const history: antfly.raft.Host.ReturnedHistory = .{ .host = host, .group = group_id, .id = 11 };
    const record = (try history.lookup()) orelse return error.MissingReturnReceipt;
    try std.testing.expectEqual(antfly.replication.request_identity.digest(canonical), record.fingerprint.?);
    try std.testing.expectEqual(1, try record.outcome.requireSuccess());
    var resolver: antfly.db.types.mutation_admission.ReceiptResolver = .{
        .fingerprint = antfly.replication.request_identity.digest(canonical),
        .submission = null,
    };
    try std.testing.expectEqual(1, (try resolver.resolve(.sealed, history)) orelse return error.MissingReturnReceipt);
    try std.testing.expect(try resolver.resolve(.sealed, antfly.raft.Host.ReturnedHistory{ .host = host, .group = group_id, .id = 99 }) == null);
    resolver.fingerprint = antfly.replication.request_identity.digest(command);
    try std.testing.expectError(error.RequestConflict, resolver.resolve(.sealed, history));
    try std.testing.expectError(error.RequestConflict, host.proposeIdentified(group_id, .{ .request_id = 11, .bytes = "put:retained=bad" }));
    try std.testing.expectError(error.ReturnRequestIdentityRequired, host.propose(group_id, command));
    var first: ?u64 = null;
    var last: ?u64 = null;
    try std.testing.expectError(error.ReturnRequestIdentityRequired, host.proposeBatchWithReceipt(group_id, &.{command}, &first, &last));
    const raft_group = host.runtime_host.group(group_id).?;
    var forwarded = [_]raft_engine.core.Entry{.{ .data = @constCast(command) }};
    const proposal: raft_engine.core.Message = .{
        .msg_type = .propose,
        .to = host.cfg.local_node_id,
        .from = voter.bindings[0].plan.target_voters[2],
        .entries = &forwarded,
    };
    try std.testing.expectError(error.ReturnRequestIdentityRequired, raft_group.raw_node.step(proposal));
    // Neither a direct message nor a queued one can change the term or
    // roster. Even after a restart, the queue still drains the next message.
    const roster = try voter.durable().returnRoster();
    const engine = &raft_group.raw_node.raft;
    const term = engine.hard_state.current_term;
    const tail = engine.log.lastIndex();
    var entries = [_]raft_engine.core.Entry{.{ .index = tail + 1, .term = term + 1, .entry_type = .conf_change }};
    var append: raft_engine.core.Message = .{
        .msg_type = .append_entries,
        .to = proposal.to,
        .from = proposal.from,
        .term = term + 1,
        .log_index = tail,
        .log_term = engine.log.lastTerm(),
        .entries = &entries,
    };
    const membership_drops = host.metrics.returned_inbound_membership_drops;
    try host.step(group_id, append);
    try std.testing.expectEqual(term, engine.hard_state.current_term);
    try std.testing.expectEqual(tail, engine.log.lastIndex());
    // Lower terms and mismatched prefix probes need a normal Raft reply.
    append.term = term - 1;
    try std.testing.expect(roster.admitsInbound(engine, append));
    append.term = term + 1;
    append.log_term += 1;
    try std.testing.expect(roster.admitsInbound(engine, append));
    append.log_term -= 1;
    append.entries = &.{};
    try std.testing.expect(roster.admitsInbound(engine, append));
    append.entries = &entries;
    entries[0].entry_type = .normal;
    try std.testing.expect(roster.admitsInbound(engine, append));
    entries[0].entry_type = .conf_change_v2;

    var snapshot: raft_engine.core.Message = .{
        .msg_type = .snapshot,
        .to = proposal.to,
        .from = proposal.from,
        .term = term + 1,
        .snapshot = .{ .metadata = .{ .index = tail + 1, .term = term + 1, .conf_state = engine.conf_state } },
    };
    try std.testing.expect(roster.admitsInbound(engine, snapshot));
    var unapproved = [_]u64{24};
    snapshot.snapshot.?.metadata.conf_state.learners = &unapproved;
    snapshot.snapshot.?.metadata.index = engine.log.committed;
    try std.testing.expect(roster.admitsInbound(engine, snapshot));
    snapshot.snapshot.?.metadata.index = tail + 1;
    snapshot.term = term - 1;
    try std.testing.expect(roster.admitsInbound(engine, snapshot));
    snapshot.term = term + 1;

    const drops = host.metrics.returned_inbound_proposal_drops;
    try host.enqueueInboundBatch(.{
        .peer_id = host.cfg.local_node_id,
        .groups = &.{.{ .group_id = group_id, .messages = &.{ append, snapshot, proposal } }},
    });
    _ = try voter.managed.?.runProgressRoundBounded(32, 32);
    try std.testing.expectEqual(membership_drops + 3, host.metrics.returned_inbound_membership_drops);
    try std.testing.expectEqual(drops + 1, host.metrics.returned_inbound_proposal_drops);
    try std.testing.expectEqual(term, engine.hard_state.current_term);
    try std.testing.expectEqual(tail, engine.log.lastIndex());
    try std.testing.expectError(error.ReturnRequestAlreadyApplied, host.runtime_host.proposeIdentifiedWithReceipt(group_id, 11, command, &first));
    try std.testing.expectError(error.MembershipChangeFenced, host.proposeConfChange(group_id, .{ .change_type = .add_node, .node_id = 24 }));
    var learner = [_]raft_engine.core.types.ConfChangeSingle{.{ .change_type = .add_learner_node, .node_id = 24 }};
    try std.testing.expectError(error.MembershipChangeFenced, host.proposeConfChangeV2(group_id, .{ .changes = &learner }));
    try std.testing.expectEqual(before, try voter.durable().storage().lastIndex());
}

test "QuePaxa HTTP disjoint voters inherit shard history and a restarted old majority stays fenced" {
    try checkDisjointHandoff(null);
    try checkDisjointHandoff("11111111111111111111111111111111".*);
}

test "QuePaxa HTTP transfers an imported base over an authenticated successor stream" {
    const incarnation = "11111111111111111111111111111111".*;
    const base: @import("quepaxa").membership.Anchor = .{ .index = 701, .hash = @splat(54) };
    const successor: [3]u64 = .{ 81, 82, 83 };
    var old: Cluster = undefined;
    try old.initImported(group_id, 17, incarnation, base);
    defer old.deinit();
    var rng = std.Random.DefaultPrng.init(80);
    const peer = &old.peers[0];
    try std.testing.expectEqual(base.index + 1, try peer.submit(1, "first new command", rng.random(), 32));
    try std.testing.expectEqual(base.index + 2, try peer.reconfigure(&successor, rng.random(), 32));

    var fresh: Cluster = undefined;
    try fresh.initGroups(group_id, 17, true, successor, peer);
    defer fresh.deinit();
    for (&fresh.logs) |*log| {
        try std.testing.expectEqualDeep(base, log.config.snapshot_base.?);
        try std.testing.expectEqual(base.hash, try log.prefixHash(base.index));
        try std.testing.expectError(error.SnapshotRequired, log.prefixHash(base.index - 1));
        try std.testing.expectEqual(try peer.log.prefixHash(base.index + 2), try log.prefixHash(base.index + 2));
    }
    try std.testing.expectEqual(base.index + 1, try fresh.peers[0].submit(1, "first new command", rng.random(), 0));
    try std.testing.expectEqual(base.index + 3, try fresh.peers[0].submit(2, "successor command", rng.random(), 32));
    fresh.stop(0);
    try fresh.recover(0);
    try std.testing.expectEqual(base.index + 3, fresh.logs[0].committed);
}

fn checkDisjointHandoff(incarnation: ?[32]u8) !void {
    var old: Cluster = undefined;
    try old.initScoped(group_id, 17, true, members, null, null, incarnation);
    defer old.deinit();
    const successor = [3]u64{ 81, 82, 83 };
    var rng = std.Random.DefaultPrng.init(80);
    const random = rng.random();
    const p = &old.peers[0];
    try std.testing.expectEqual(@as(u64, 1), try p.submit(0, "put:doc:a=one", random, 32));
    // One old voter misses both the second command and the terminal decision.
    old.stop(2);
    try std.testing.expectEqual(@as(u64, 2), try p.submit(18, "put:doc:b=two", random, 32));
    try std.testing.expectEqual(@as(u64, 3), try p.reconfigure(&successor, random, 32));
    try std.testing.expectEqual(@as(u64, 3), try p.reconfigure(&successor, random, 0));
    try std.testing.expectError(error.WrongSuccessor, p.reconfigure(&members, random, 32));
    try std.testing.expectError(error.ConfigurationSealed, p.submit(19, "put:stale=yes", random, 32));

    // Kill the decider before announcing the seal. A lagging old member must
    // recover the same successor from recorder votes with that decider offline.
    old.stop(0);
    try old.recover(2);
    try std.testing.expectError(error.ConfigurationSealed, old.peers[2].submit(19, "put:stale=yes", random, 128));
    try std.testing.expectEqual(@as(u64, 3), try old.peers[2].reconfigure(&successor, random, 0));
    var fresh: Cluster = undefined;
    // Only one old listener is still running. It learns the recovered seal
    // and transfers entries to each disjoint voter under its read-only key.
    for (1..4) |i| try old.peers[2].announce(1, i);
    const stranger = old.source(&old.peers[1], 90);
    try std.testing.expectError(error.HandoffUnavailable, stranger.handoffInfo(a));
    var wrong_key = old.source(&old.peers[1], 81);
    wrong_key.key = old.peers[1].config.key;
    try std.testing.expectError(error.HandoffUnavailable, wrong_key.handoffInfo(a));
    const recipient = old.source(&old.peers[1], 81);
    var crossed = recipient;
    crossed.expected_incarnation = "22222222222222222222222222222222".*;
    try std.testing.expectError(error.WrongPredecessorIncarnation, crossed.handoffInfo(a));
    try expectRejected(&old.http, old.endpoints[1], recipient.key, 81, members[1], 403);
    try fresh.initGroups(group_id, 17, true, successor, &old.peers[1]);
    defer fresh.deinit();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/handoff-shard", .{fresh.dir.sub_path});
    defer a.free(root);
    var store = try antfly.data.RaftApplyStore.init(a, .{ .root_dir = root });
    defer store.deinit();
    var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = store.snapshotBuilder() };
    var sink = antfly.quepaxa.Apply{ .machine = machine.stateMachine(), .cursor_ctx = &store, .read_cursor = applied };
    try std.testing.expectEqual(@as(u64, 3), try fresh.peers[0].readBarrier(&sink, random, 8, 32));
    try std.testing.expectEqual(@as(u64, 1), try fresh.peers[0].submit(0, "put:doc:a=one", random, 0));
    try std.testing.expectError(error.RequestConflict, fresh.peers[0].submit(0, "put:doc:a=changed", random, 32));
    try std.testing.expectEqual(@as(u64, 4), try fresh.peers[0].submitApplied(19, "put:doc:c=three", random, 32, &sink, 8));
    const rows = try store.groupState(a, group_id);
    defer {
        for (rows) |row| {
            a.free(row.key);
            a.free(row.value);
        }
        a.free(rows);
    }
    try std.testing.expectEqual(@as(usize, 3), rows.len);
    for (rows, [_][]const u8{ "one", "two", "three" }) |row, expected| try std.testing.expectEqualStrings(expected, row.value);

    // The old endpoint cannot linearize a read after a successor write. Its
    // local durable cursor belongs to the old history, so use a separate sink.
    const old_root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/old-shard", .{old.dir.sub_path});
    defer a.free(old_root);
    var old_store = try antfly.data.RaftApplyStore.init(a, .{ .root_dir = old_root });
    defer old_store.deinit();
    var old_machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = old_store.snapshotBuilder() };
    var old_sink = antfly.quepaxa.Apply{ .machine = old_machine.stateMachine(), .cursor_ctx = &old_store, .read_cursor = applied };
    try std.testing.expectError(error.ConfigurationSealed, old.peers[2].readBarrier(&old_sink, random, 8, 32));
    fresh.stop(0);
    var expected = fresh.configs[0];
    try std.testing.expectEqual(incarnation, expected.incarnation);
    expected.parent = null;
    var recovered = try Log.recoverInstalled(a, &fresh.wal[0], expected);
    defer recovered.deinit();
    try std.testing.expectEqual(fresh.configs[0], recovered.config);
    expected.incarnation = "22222222222222222222222222222222".*;
    try std.testing.expectError(error.ReplicaManifestMismatch, Log.recoverInstalled(a, &fresh.wal[0], expected));
    try fresh.recover(0);
    try std.testing.expectEqual(@as(u64, 4), try fresh.peers[0].readBarrier(&sink, random, 8, 32));
}

test "QuePaxa HTTP successor resumes bounded history and reduces requests only on size rejection" {
    const Wire = Log.PeerProtocol;
    const http = transport.http_common;
    const Link = struct {
        upstream: http.RequestExecutor,
        key: [32]u8,
        ranges: usize = 0,
        singles: usize = 0,
        loses_second_page: bool = false,
        reject_first_range: ?u16 = null,

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http.HttpRequest) !http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const frame = try Wire.decode(&self.key, 1 << 20, req.body);
            switch (frame.message) {
                .history_range => {
                    self.ranges += 1;
                    if (self.ranges == 1) {
                        if (self.reject_first_range) |status| return .{ .status = status };
                    }
                    if (self.loses_second_page and self.ranges == 2) return .{ .status = 503 };
                },
                .history_lookup => self.singles += 1,
                else => {},
            }
            return self.upstream.execute(alloc, req);
        }
    };
    var cluster: Cluster = undefined;
    try cluster.initScoped(group_id, 43, true, members, null, null, @splat(11));
    defer cluster.deinit();
    const old = &cluster.peers[0];
    const roster: [3]u64 = .{ 81, 82, 83 };
    var rng = std.Random.DefaultPrng.init(27);
    const entries = Wire.max_range_entries + 3;
    for (1..entries + 1) |i| try std.testing.expectEqual(i, try old.submit(i, "kept", rng.random(), 32));
    const cut = try old.reconfigure(&roster, rng.random(), 32);

    var source = cluster.source(old, roster[0]);
    var link: Link = .{ .upstream = source.transport, .key = source.key, .loses_second_page = true };
    source.transport = .{ .ptr = &link, .vtable = &.{ .execute = Link.execute } };
    var disk = std.testing.tmpDir(.{});
    defer disk.cleanup();
    const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/voter/wal", .{disk.sub_path}, 0);
    defer a.free(path);
    {
        var wal = try antfly.wal.WAL.open(path.ptr, .{ .backend = .lsm });
        defer wal.abandonAfterCrash();
        try std.testing.expectError(error.HandoffUnavailable, Log.installSuccessor(a, &wal, &source, roster[0], roster));
        try std.testing.expectEqual(2, link.ranges);
        try std.testing.expectEqual(1, link.singles); // Terminal certificate.
    }
    const sealed = (try old.log.handoffInfo(a)).anchor;
    const donor_config = old.log.config;
    const peer_config = old.config;
    const archive_path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/archive/wal", .{disk.sub_path}, 0);
    defer a.free(archive_path);
    {
        var archive_wal = try antfly.wal.WAL.open(archive_path.ptr, .{ .backend = .lsm });
        defer archive_wal.abandonAfterCrash();
        try old.log.writeSealedArchive(a, &archive_wal);
        try std.testing.expect(archive_wal.lastLsn() < old.log.store.last_lsn);
    }
    cluster.stop(0);
    var archive_wal = try antfly.wal.WAL.open(archive_path.ptr, .{ .backend = .lsm });
    defer archive_wal.abandonAfterCrash();
    var archive = try Log.recoverSealedArchive(a, &archive_wal, donor_config, sealed);
    defer archive.deinit();
    var router: fixture.Router = .{ .alloc = a, .io = std.testing.io };
    defer router.deinit();
    var donor: Group = .{ .alloc = a, .io = std.testing.io, .log = &archive, .config = peer_config, .transport = router.executor() };
    const registration = try router.mount(&donor);
    defer registration.unmount() catch unreachable;
    var archive_listener = transport.StdHttpListener.init(a, .{}, router.executor());
    defer archive_listener.deinit();
    try archive_listener.start();
    const archive_base = try archive_listener.baseUri(a);
    defer a.free(archive_base);
    const archive_endpoint = try std.mem.concat(a, u8, &.{ archive_base, transport.Routes.quepaxa_peer });
    defer a.free(archive_endpoint);
    source.endpoint = archive_endpoint;

    // Finish from the compacted donor, starting after the original donor's
    // first durable page. The original process and WAL are closed.
    {
        var wal = try antfly.wal.WAL.open(path.ptr, .{ .backend = .lsm });
        defer wal.abandonAfterCrash();
        var installed = try Log.installSuccessor(a, &wal, &source, roster[0], roster);
        defer installed.deinit();
        try std.testing.expectEqual(3, link.ranges);
        try std.testing.expectEqual(2, link.singles);
        try std.testing.expectEqual(sealed.hash, try installed.prefixHash(cut));
        try std.testing.expectEqual(@as(?u64, 1), try installed.receipt(1, Log.digest(1, "kept")));
    }

    const retry_path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/retry/wal", .{disk.sub_path}, 0);
    defer a.free(retry_path);
    {
        var denied = try antfly.wal.WAL.open(retry_path.ptr, .{ .backend = .lsm });
        defer denied.abandonAfterCrash();
        link.loses_second_page = false;
        link.reject_first_range = 403;
        link.ranges = 0;
        link.singles = 0;
        try std.testing.expectError(error.HandoffUnavailable, Log.installSuccessor(a, &denied, &source, roster[0], roster));
        try std.testing.expectEqual(1, link.ranges);
        try std.testing.expectEqual(1, link.singles); // Only the terminal certificate.
    }
    // A separate transfer can resume from the same WAL. A size response
    // permits one lookup, then the receiver should return to paging.
    var retry_wal = try antfly.wal.WAL.open(retry_path.ptr, .{ .backend = .lsm });
    defer retry_wal.abandonAfterCrash();
    link.reject_first_range = 413;
    link.ranges = 0;
    link.singles = 0;
    var installed = try Log.installSuccessor(a, &retry_wal, &source, roster[0], roster);
    defer installed.deinit();
    try std.testing.expectEqual(3, link.ranges);
    try std.testing.expectEqual(2, link.singles);
    try std.testing.expectEqual(sealed.hash, try installed.prefixHash(cut));
    try std.testing.expectEqual(@as(?u64, 1), try installed.receipt(1, Log.digest(1, "kept")));
}

test "QuePaxa HTTP successor disk requires an authorized cut and durable replay before enrollment" {
    var old: Cluster = undefined;
    try old.initScoped(group_id, 17, true, members, null, null, "11111111111111111111111111111111".*);
    defer old.deinit();
    const io = std.testing.io;
    var rng = std.Random.DefaultPrng.init(981);
    const proposer = &old.peers[0];
    const next_members: [3]u64 = .{ 81, 82, 83 };
    const command = "put:doc:a=durable";
    try std.testing.expectEqual(1, try proposer.submit(71, command, rng.random(), 32));
    const Member = antfly.metadata.QuePaxaPlacementGenesis.Member;
    var predecessor: [3]Member = undefined;
    var successor: [3]Member = undefined;
    for (members, next_members, &predecessor, &successor, 0..) |prior_node, next_node, *prior, *next, index| {
        prior.* = .{ .node_id = prior_node, .store_id = prior_node, .root_incarnation = prior_node, .root_public_key = @splat(@intCast(index + 1)) };
        next.* = .{ .node_id = next_node, .store_id = next_node, .root_incarnation = next_node, .root_public_key = @splat(@intCast(index + 4)) };
    }
    const plan: antfly.metadata.QuePaxaSuccessorPlan = .{
        .metadata_group = 0x8000000000000001,
        .metadata_incarnation = proposer.log.config.incarnation.?,
        .table_id = 70,
        .group = group_id,
        .application = proposer.log.config.application,
        .predecessor_epoch = 1,
        .predecessor = &predecessor,
        .successor = &successor,
    };
    const plan_digest = try plan.digest();
    var different_roots = successor;
    different_roots[0].root_incarnation += 100;
    var crossed_plan = plan;
    crossed_plan.successor = &different_roots;
    const wrong_digest = try crossed_plan.digest();
    try std.testing.expect(!std.mem.eql(u8, &plan_digest, &wrong_digest));
    different_roots[0].root_public_key = predecessor[0].root_public_key;
    try std.testing.expectError(error.InvalidSuccessorPlan, crossed_plan.digest());
    old.stop(2);
    const survivor_endpoint = proposer.config.endpoints[1];
    proposer.config.endpoints[1] = "";
    try std.testing.expectError(error.SuccessorPlanQuorumUnavailable, proposer.reconfigurePlanned(&next_members, plan_digest, rng.random(), 32));
    try std.testing.expectEqual(1, proposer.log.committed);
    proposer.config.endpoints[1] = survivor_endpoint;
    const cut = try proposer.reconfigurePlanned(&next_members, plan_digest, rng.random(), 32);
    try std.testing.expectEqual(plan_digest, (try proposer.log.successorPlanDigest(a)).?);
    try std.testing.expectEqual(cut, try proposer.reconfigurePlanned(&next_members, plan_digest, rng.random(), 0));
    try std.testing.expectError(error.WrongSuccessor, proposer.reconfigurePlanned(&next_members, wrong_digest, rng.random(), 0));
    const config: Log.Config = .{
        .node = next_members[0],
        .group = group_id,
        .epoch = 2,
        .members = next_members,
        .application = proposer.log.config.application,
        .incarnation = proposer.log.config.incarnation,
        .ordered_membership = true,
        .parent = .{ .index = cut, .hash = try proposer.log.prefixHash(cut) },
    };
    var donor = old.source(proposer, config.node);
    var disk = std.testing.tmpDir(.{});
    defer disk.cleanup();
    const wal_path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/voter/wal", .{disk.sub_path}, 0);
    defer a.free(wal_path);
    const projection = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/projection", .{disk.sub_path});
    defer a.free(projection);
    const Root = antfly.quepaxa.Genesis(Log);
    const Cursor = antfly.quepaxa.CheckpointedApply;
    const Observe = struct {
        fn apply(_: *anyopaque, state: @import("raft_engine").runtime.storage_iface.StateMachine, group: u64, entry: @import("raft_engine").core.Entry) !Cursor.Observation {
            try state.applyReady(group, null, &.{entry}, &.{});
            return .{};
        }
        fn rejection(_: []const u8) anyerror {
            return error.UnexpectedRejection;
        }
    };
    var context: u8 = 0;
    const observer: Cursor.Observer = .{ .native_policy = .allow_native, .ptr = &context, .apply = Observe.apply, .rejection = Observe.rejection };
    var different_cut = config;
    different_cut.parent.?.hash[0] ^= 1;
    try std.testing.expectError(error.InvalidConfiguration, Root.open(io, disk.dir, "voter", config, .provision));
    {
        var store = try antfly.data.RaftApplyStore.init(a, .{ .root_dir = projection });
        defer store.deinit();
        var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = store.snapshotBuilder() };
        var root = try Root.openSuccessor(io, disk.dir, "voter", config, .provision);
        defer root.deinit();
        var wal = try antfly.wal.WAL.open(wal_path.ptr, .{ .backend = .lsm });
        defer wal.abandonAfterCrash();
        try std.testing.expectError(error.AuthorizedSuccessorRequired, Log.installSuccessor(a, &wal, &donor, config.node, config.members));
        try std.testing.expectError(error.WrongPredecessorHistory, Log.installAuthorizedSuccessor(a, &wal, &donor, different_cut));
        try std.testing.expectError(error.WrongSuccessor, root.installPlannedSuccessorLog(a, &wal, &donor, wrong_digest));
        try std.testing.expectEqual(0, wal.lastLsn());
        var log = try root.installPlannedSuccessorLog(a, &wal, &donor, plan_digest);
        defer log.deinit();
        {
            // A retained voter already owns the projection, including applied
            // outcomes. Carry forward its cursor instead of applying twice.
            var prior = try Cursor.openWithResults(io, disk.dir, proposer.log, machine.stateMachine(), .create, observer);
            defer prior.deinit();
            try disk.dir.createDir(io, "retained-cursor", .default_dir);
            var target = try disk.dir.openDir(io, "retained-cursor", .{});
            defer target.close(io);
            try std.testing.expectError(error.WrongApplicationHistory, prior.seedSuccessor(target, &log, .{}));
            {
                try proposer.applyThrough(cut - 1, &prior, 32);
                try disk.dir.createDir(io, "retained-partial", .default_dir);
                var partial = try disk.dir.openDir(io, "retained-partial", .{});
                defer partial.close(io);
                try prior.seedSuccessorPrefix(partial, &log, .{});
                var resume_cursor = try Cursor.openWithResults(io, partial, &log, machine.stateMachine(), .recover, observer);
                defer resume_cursor.deinit();
                try std.testing.expectEqual(cut - 1, try resume_cursor.appliedIndex(group_id));
                try resume_cursor.checkResult(group_id, 1, Log.digest(71, command), try log.prefixHash(1));
                try std.testing.expect(try log.applyOne(a, &resume_cursor));
                try std.testing.expectEqual(cut, try resume_cursor.appliedIndex(group_id));
            }
            try proposer.applyThrough(cut, &prior, 32);
            try std.testing.expectError(error.DeadlineExceeded, prior.seedSuccessor(target, &log, .{ .deadline_ns = 0 }));
            try prior.seedSuccessor(target, &log, .{});
            try prior.seedSuccessor(target, &log, .{});
            var seeded = try Cursor.openWithResults(io, target, &log, machine.stateMachine(), .recover, observer);
            defer seeded.deinit();
            try std.testing.expectEqual(cut, try seeded.appliedIndex(group_id));
            try seeded.checkResult(group_id, 1, Log.digest(71, command), try log.prefixHash(1));
        }
        var checkpoint = try root.openApplication(&log, machine.stateMachine(), observer);
        defer checkpoint.deinit();
        try std.testing.expectError(error.InvalidReplicaEnrollment, root.finish(&log, &checkpoint));
        try std.testing.expect(try log.applyOne(a, &checkpoint));
    }
    old.stop(0);
    try std.testing.expectError(error.ReplicaManifestMismatch, Root.openSuccessor(io, disk.dir, "voter", different_cut, .recover));
    for (0..2) |restart| {
        var store = try antfly.data.RaftApplyStore.init(a, .{ .root_dir = projection });
        defer store.deinit();
        var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = store.snapshotBuilder() };
        var root = try Root.openSuccessor(io, disk.dir, "voter", config, .recover);
        defer root.deinit();
        try std.testing.expectEqual(restart == 0, root.pending);
        var wal = try antfly.wal.WAL.open(wal_path.ptr, .{ .backend = .lsm });
        defer wal.abandonAfterCrash();
        var log = try root.openLog(a, &wal);
        defer log.deinit();
        try std.testing.expectError(error.WrongSuccessor, log.requirePredecessorPlan(a, wrong_digest));
        try log.requirePredecessorPlan(a, plan_digest);
        var checkpoint = try root.openApplication(&log, machine.stateMachine(), observer);
        defer checkpoint.deinit();
        try std.testing.expectEqual(if (restart == 0) @as(u64, 1) else cut, try checkpoint.appliedIndex(group_id));
        while (try log.applyOne(a, &checkpoint)) {}
        try root.finish(&log, &checkpoint);
        try std.testing.expectError(error.InvalidReplicaEnrollment, root.finishAt(&log, config.application, cut - 1));
        try std.testing.expectEqual(@as(?u64, 1), try log.receipt(71, Log.digest(71, command)));
        try checkpoint.checkResult(group_id, 1, Log.digest(71, command), try log.prefixHash(1));
        if (restart == 1) {
            // An active successor donates only the inherited cut. Even a
            // named receiver cannot fetch entries proposed in its new epoch.
            const future_slot = try log.slot(cut + 1);
            try log.catchUp(config.members[1], future_slot, Log.digest(72, ""), 72, "");
            var router: fixture.Router = .{ .alloc = a, .io = io };
            defer router.deinit();
            var serving: Group = .{
                .alloc = a,
                .io = io,
                .log = &log,
                .transport = router.executor(),
                .config = proposer.config,
            };
            const route = try router.mount(&serving);
            defer route.unmount() catch unreachable;
            const receiver = config.members[1];
            var inherited: Group.HandoffClient = .{
                .group = group_id,
                .epoch = config.epoch,
                .history_epoch = config.epoch - 1,
                .donor = config.node,
                .receiver = receiver,
                .expected_incarnation = config.incarnation,
                .key = config.inheritedHistoryKey(serving.config.key, receiver),
                .endpoint = transport.Routes.quepaxa_peer,
                .transport = router.executor(),
                .max_bytes = serving.config.max_frame_bytes,
                .timeout_ms = 1000,
            };
            const inherited_history = try inherited.handoffInfo(a);
            try std.testing.expectEqual(1, inherited_history.epoch);
            try std.testing.expectEqual(config.parent.?, inherited_history.anchor);
            var inherited_page = try inherited.historyRange(a, 0, cut + 1);
            defer inherited_page.deinit(a);
            try std.testing.expectEqual(cut, inherited_page.entries.count);
            try std.testing.expectError(error.HandoffUnavailable, inherited.historyRange(a, cut, cut + 1));
            const terminal = (try inherited.next(a, cut - 1)) orelse return error.MissingTerminal;
            defer terminal.content.deinit(a);
            try std.testing.expect(terminal.disposition == .reconfigure);
            try std.testing.expectError(error.HandoffUnavailable, inherited.next(a, cut));
            inherited.receiver = 999;
            inherited.key = config.inheritedHistoryKey(serving.config.key, inherited.receiver);
            try std.testing.expectError(error.HandoffUnavailable, inherited.handoffInfo(a));

            const rows = try store.groupState(a, group_id);
            defer {
                for (rows) |row| {
                    a.free(row.key);
                    a.free(row.value);
                }
                a.free(rows);
            }
            try std.testing.expectEqual(1, rows.len);
            try std.testing.expectEqualStrings("durable", rows[0].value);
        }
        try std.testing.expect(!root.pending);
    }
}

test "QuePaxa HTTP shared listeners isolate groups and serve both epochs during handoff" {
    var old: Cluster = undefined;
    try old.initGroups(group_id, 17, true, members, null);
    defer old.deinit();
    var other: Cluster = undefined;
    try other.initOn(group_id + 1, 17, true, members, null, &old);
    defer other.deinit();

    var rng = std.Random.DefaultPrng.init(1771);
    const random = rng.random();
    try std.testing.expectEqual(@as(u64, 1), try old.peers[0].submit(51, "old", random, 32));
    try std.testing.expectEqual(@as(u64, 1), try other.peers[0].submit(51, "independent", random, 32));
    try std.testing.expectError(error.PeerAlreadyMounted, old.routers[0].mount(&other.peers[0]));
    try expectRejected(&other.http, other.endpoints[0], other.configs[0].peerKey(other.peers[0].config.key), members[1], members[0], 403);

    // Changing voter order retains every physical node across the cut, so
    // the old and new epochs must be addressable on the same three sockets.
    const successor = [3]u64{ members[1], members[2], members[0] };
    try std.testing.expectEqual(@as(u64, 2), try old.peers[0].reconfigure(&successor, random, 32));
    var fresh: Cluster = undefined;
    try fresh.initOn(group_id, 17, true, successor, &old.peers[0], &old);
    defer fresh.deinit();
    try std.testing.expectEqual(@as(u64, 3), try fresh.peers[0].submit(52, "fresh", random, 32));
    try std.testing.expectEqual(@as(u64, 1), try fresh.peers[1].submit(51, "old", random, 32));
    try std.testing.expectError(error.ConfigurationSealed, old.peers[0].submit(53, "stale", random, 32));
    const donor = old.source(&old.peers[0], members[1]);
    try std.testing.expectEqual(@as(u64, 2), (try donor.handoffInfo(a)).anchor.index);

    other.stop(1);
    other.stop(2);
    try std.testing.expectError(error.QuorumUnavailable, other.peers[0].submit(52, "isolated", random, 32));
    try std.testing.expectEqual(@as(u64, 4), try fresh.peers[1].submit(53, "unaffected", random, 32));
}

test "QuePaxa HTTP votes and handoff follow live metadata routes for the exact group and voter" {
    var old: Cluster = undefined;
    try old.initGroups(group_id, 17, true, members, null);
    defer old.deinit();
    var sibling: Cluster = undefined;
    try sibling.initOn(group_id + 1, 17, true, members, null, &old);
    defer sibling.deinit();
    var view = antfly.raft.MetadataView.init(a);
    defer view.deinit();
    const directory = view.peerResolver();
    // Both peers still have usable static addresses. With discovery enabled,
    // a missing metadata route must leave the voter unreachable.
    old.peers[0].config.peer_resolver = directory;
    sibling.peers[0].config.peer_resolver = directory;
    const base0 = try old.listeners[0].baseUri(a);
    defer a.free(base0);
    const base1 = try old.listeners[1].baseUri(a);
    defer a.free(base1);
    const base2 = try old.listeners[2].baseUri(a);
    defer a.free(base2);
    const publish = struct {
        fn route(v: *antfly.raft.MetadataView, group: u64, node: u64, base: []const u8) !void {
            try v.apply(.{ .peer_route = .{ .upsert = .{ .group_id = group, .node_id = node, .endpoints = &.{
                .{ .protocol = .quic, .address = "unused" }, .{ .protocol = .http, .address = base },
            } } } });
        }
    }.route;
    try publish(&view, group_id + 1, members[2], base2);
    var rng = std.Random.DefaultPrng.init(2003);
    const random = rng.random();
    try std.testing.expectEqual(@as(u64, 1), try sibling.peers[0].submit(10, "sibling", random, 32));
    // A live address belonging to the wrong voter cannot provide its vote.
    try publish(&view, group_id, members[1], base0);
    try std.testing.expectError(error.QuorumUnavailable, old.peers[0].submit(11, "first", random, 32));
    try publish(&view, group_id, members[1], base1);
    try std.testing.expectEqual(@as(u64, 1), try old.peers[0].submit(11, "first", random, 32));

    // Move the only reachable remote voter. The manifest, WAL and mounted
    // peers stay live, and the old port is closed after the new listener opens.
    var moved = transport.StdHttpListener.init(a, .{}, old.servers[1].executor());
    defer moved.deinit();
    try moved.start();
    const moved_base = try moved.baseUri(a);
    defer a.free(moved_base);
    old.listeners[1].deinit();
    old.listening[1] = false;
    try publish(&view, group_id, members[1], moved_base);
    try std.testing.expectEqual(@as(u64, 2), try old.peers[0].submit(12, "moved", random, 32));
    try view.apply(.{ .peer_route = .{ .remove = .{ .group_id = group_id, .node_id = members[1] } } });
    try std.testing.expectError(error.UnknownPeer, old.peers[0].announce(1, 2));
    try std.testing.expectError(error.QuorumUnavailable, old.peers[0].submit(13, "later", random, 32));
    try std.testing.expectEqual(@as(u64, 2), try sibling.peers[0].submit(13, "independent", random, 32));
    try publish(&view, group_id, members[1], moved_base);
    try std.testing.expectEqual(@as(u64, 3), try old.peers[0].submit(13, "later", random, 32));
    const successor = [_]u64{ 81, 82, 83 };
    try std.testing.expectEqual(@as(u64, 4), try old.peers[0].reconfigure(&successor, random, 32));

    var donor = old.source(&old.peers[0], successor[0]);
    donor.peer_resolver = directory;
    try std.testing.expectError(error.UnknownPeer, donor.handoffInfo(a));
    try publish(&view, group_id, members[0], base0);
    try std.testing.expectEqual(@as(u64, 4), (try donor.handoffInfo(a)).anchor.index);
    try publish(&view, group_id, members[0], moved_base);
    try std.testing.expectError(error.HandoffUnavailable, donor.next(a, 0));
    try publish(&view, group_id, members[0], base0);
    const entry = (try donor.next(a, 0)).?;
    defer entry.content.deinit(a);
    try std.testing.expectEqualStrings("first", entry.content.bytes());
}

test "QuePaxa HTTP host drains one mounted peer while other groups stay available" {
    const Fake = struct {
        const Self = @This();
        const Descriptor = struct { config: struct { group: u64, epoch: u64 = 1, node: u64 = members[0] } };
        log: *Descriptor,
        entered: std.Io.Event = .unset,
        release: std.Io.Event = .unset,

        pub fn executor(self: *Self) transport.RequestExecutor {
            return .{ .ptr = self, .vtable = &.{ .execute = execute, .supports_concurrent_requests = concurrent } };
        }

        fn concurrent(_: *const anyopaque) bool {
            return true;
        }

        fn execute(ptr: *anyopaque, _: std.mem.Allocator, req: transport.http_common.HttpRequest) !transport.http_common.HttpResponse {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (req.header("hold") != null) {
                self.entered.set(std.testing.io);
                try self.release.waitTimeout(std.testing.io, .{ .duration = .{ .raw = .fromSeconds(15), .clock = .awake } });
            }
            return .{ .status = 204 };
        }

        fn status(endpoint: transport.RequestExecutor, req: transport.http_common.HttpRequest) !u16 {
            var response = try endpoint.execute(a, req);
            defer response.deinit(a);
            return response.status;
        }
    };
    var first_desc = Fake.Descriptor{ .config = .{ .group = group_id } };
    var other_desc = Fake.Descriptor{ .config = .{ .group = group_id + 1 } };
    var first = Fake{ .log = &first_desc };
    var second = Fake{ .log = &other_desc };
    var router = fixture.Router{ .alloc = a, .io = std.testing.io };
    defer router.deinit();
    const first_mount = try router.mount(&first);
    const second_mount = try router.mount(&second);
    defer second_mount.unmount() catch unreachable;

    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/snapshot", .{dir.sub_path});
    defer a.free(root);
    var host = try antfly.raft.HttpHost.init(a, .{
        .host = .{ .local_node_id = members[0] },
        .transport = .{ .snapshot = .{ .root_dir = root } },
    }, .{ .quepaxa_peer = router.executor() });
    defer host.deinit();
    try host.start();
    const base = try host.baseUri(a);
    defer a.free(base);
    const uri = try std.mem.concat(a, u8, &.{ base, transport.Routes.quepaxa_peer });
    defer a.free(uri);
    const health = try std.mem.concat(a, u8, &.{ base, "/raft/v1/health" });
    defer a.free(health);
    const wire = Log.PeerProtocol;
    var lookup = wire.Frame{
        .to = members[0],
        .from = members[1],
        .slot = .{ .group = group_id, .configuration = 1, .index = 1 },
        .message = .lookup,
    };
    const frame = try wire.encode(a, &@splat(0), 1024, lookup);
    defer a.free(frame);
    lookup.slot.group = group_id + 1;
    const other_frame = try wire.encode(a, &@splat(0), 1024, lookup);
    defer a.free(other_frame);
    const io = std.testing.io;
    const call = host.server.executor();
    const req = transport.http_common.HttpRequest{ .method = .POST, .uri = transport.Routes.quepaxa_peer, .body = frame };
    var hold = req;
    hold.headers = &.{.{ .name = "hold", .value = "1" }};
    var active = try io.concurrent(Fake.status, .{ call, hold });
    defer {
        first.release.set(io);
        _ = active.await(io) catch {};
    }
    try first.entered.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } });
    var retiring = try io.concurrent(fixture.Router.Registration.unmount, .{first_mount});
    defer {
        first.release.set(io);
        retiring.await(io) catch {};
    }
    // Observe the retirement through the same public entry point as senders.
    // A finite deadline makes a missed wake-up or admission regression visible.
    const start = std.Io.Clock.now(.awake, io);
    while (try Fake.status(call, req) != 503) {
        if (start.durationTo(std.Io.Clock.now(.awake, io)).toMilliseconds() > 5000) return error.DrainNotStarted;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    try std.testing.expectError(error.PeerAlreadyMounted, router.mount(&first));
    try std.testing.expectError(error.PeerRetiring, first_mount.unmount());
    try std.testing.expectEqual(@as(u16, 204), try Fake.status(host.request_executor, .{ .uri = uri, .method = .POST, .body = other_frame }));
    try std.testing.expectEqual(@as(u16, 200), try Fake.status(host.request_executor, .{ .uri = health, .method = .GET }));
    first.release.set(io);
    try std.testing.expectEqual(@as(u16, 204), try active.await(io));
    try retiring.await(io);
    try std.testing.expectEqual(@as(u16, 404), try Fake.status(call, req));
    const replacement = try router.mount(&first);
    defer replacement.unmount() catch unreachable;
    try std.testing.expectError(error.PeerNotMounted, first_mount.unmount());
    try std.testing.expectEqual(@as(u16, 204), try Fake.status(call, req));
    try std.testing.expectEqual(@as(u16, 400), try Fake.status(call, .{ .method = .POST, .uri = req.uri, .body = frame[0..35] }));
    try std.testing.expectEqual(@as(u16, 405), try Fake.status(call, .{ .method = .GET, .uri = req.uri }));
}

test "QuePaxa HTTP application checkpoint verifies the recovered history and fences ambiguous publication" {
    var cluster: Cluster = undefined;
    try cluster.initWithApplication(group_id, 47);
    defer cluster.deinit();
    var foreign: Cluster = undefined;
    try foreign.initWithApplication(group_id, 47);
    defer foreign.deinit();
    var rng = std.Random.DefaultPrng.init(19);
    const p = &cluster.peers[0];
    const io = std.testing.io;
    const dir = cluster.dir.dir;
    var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink() };
    const destination = machine.stateMachine();
    const Cursor = antfly.quepaxa.CheckpointedApply;
    var capture: struct {
        peer: *Group,
        index: ?u64 = null,

        pub fn open(self: *@This(), index: u64) !void {
            if (self.peer.mutex.tryLock()) {
                self.peer.mutex.unlock(self.peer.io);
                return error.SnapshotOutsideApplyLock;
            }
            self.index = index;
        }
    } = .{ .peer = p };
    try std.testing.expectError(error.FileNotFound, Cursor.open(io, dir, p.log, destination, .recover));
    {
        var checkpoint = try Cursor.open(io, dir, p.log, destination, .create);
        defer checkpoint.deinit();
        try std.testing.expectError(error.ApplicationAlreadyOpen, Cursor.open(io, dir, p.log, destination, .recover));
        try std.testing.expectError(error.WrongApplicationCheckpoint, checkpoint.appliedIndex(group_id + 1));
        const writes = antfly.common.replicated_write;
        var mount = Group.Writer(Cursor){ .peer = p, .sink = &checkpoint, .max_rounds = 32, .max_entries = 0 };
        const writer = writes.GroupWriter.bind(&mount);
        const first: writes.Command = .{ .request_id = 6, .bytes = "first" };
        try std.testing.expectError(error.ApplicationResultsUnavailable, writer.write(.result, first));
        try std.testing.expectEqual(0, p.log.committed);
        try std.testing.expectEqual(1, (try writer.write(.accepted, first)).accepted_index);
        try std.testing.expectEqual(1, (try writer.write(.committed, first)).committed_index);
        try std.testing.expectEqual(0, try checkpoint.appliedIndex(group_id));
        try std.testing.expectError(error.ApplyBudgetExhausted, writer.write(.applied, first));
        mount.max_entries = 1;
        try std.testing.expectEqual(1, (try writer.write(.applied, first)).applied_index);
        try std.testing.expectEqual(@as(u64, 2), try p.submit(7, "second", rng.random(), 32));

        try std.testing.expectError(error.ReadApplyBudgetExhausted, p.readSnapshot(&checkpoint, rng.random(), 0, 32, &capture));
        try std.testing.expectEqual(null, capture.index);

        // Inject an error at atomic replacement after the state machine ran.
        // Even an otherwise-caught-up read must ask for recovery from here.
        try dir.rename("quepaxa-applied.v1", dir, "saved-checkpoint", io);
        try dir.createDir(io, "quepaxa-applied.v1", .default_dir);
        if (p.applyOne(&checkpoint)) |_| return error.ExpectedCheckpointFailure else |_| {}
        try std.testing.expectError(error.ApplicationRecoveryRequired, checkpoint.appliedIndex(group_id));
        try std.testing.expectError(error.ApplicationRecoveryRequired, p.readBarrier(&checkpoint, rng.random(), 8, 32));
        try std.testing.expectError(error.ApplicationRecoveryRequired, p.readSnapshot(&checkpoint, rng.random(), 8, 32, &capture));
        try std.testing.expectEqual(null, capture.index);
        try dir.deleteDir(io, "quepaxa-applied.v1");
        try dir.rename("saved-checkpoint", dir, "quepaxa-applied.v1", io);
    }
    try std.testing.expectError(error.PathAlreadyExists, Cursor.open(io, dir, p.log, destination, .create));
    try std.testing.expectError(error.AppliedIndexAheadOfLog, Cursor.open(io, dir, &foreign.logs[0], destination, .recover));
    _ = try foreign.peers[0].submit(6, "different", rng.random(), 32);
    try std.testing.expectError(error.WrongApplicationHistory, Cursor.open(io, dir, &foreign.logs[0], destination, .recover));
    {
        var checkpoint = try Cursor.open(io, dir, p.log, destination, .recover);
        defer checkpoint.deinit();
        try std.testing.expectEqual(@as(u64, 1), checkpoint.index);
        try std.testing.expectEqual(@as(u64, 2), try p.readSnapshot(&checkpoint, rng.random(), 8, 32, &capture));
        try std.testing.expectEqual(@as(?u64, 2), capture.index);
        capture.index = null;
        const captured = try p.readAppliedPrefix(&checkpoint, rng.random(), 0, 32, &capture);
        try std.testing.expectEqual(@as(?u64, 2), capture.index);
        try std.testing.expectEqual(capture.index.?, captured.index);
        try std.testing.expectEqualDeep(try p.log.prefixHash(2), captured.hash);
        try std.testing.expectEqualDeep(captured, try p.readAppliedPrefix(&checkpoint, rng.random(), 0, 32, null));
    }
    var bytes: [256]u8 = undefined;
    const frame = try dir.readFile(io, "quepaxa-applied.v1", &bytes);
    try dir.rename("quepaxa-applied.v1", dir, "valid-cursor", io);
    try dir.symLink(io, "valid-cursor", "quepaxa-applied.v1", .{});
    try std.testing.expectError(error.InvalidApplicationCheckpoint, Cursor.exists(io, dir));
    try std.testing.expectError(error.InvalidApplicationCheckpoint, Cursor.open(io, dir, p.log, destination, .recover));
    try dir.deleteFile(io, "quepaxa-applied.v1");
    try dir.createDir(io, "quepaxa-applied.v1", .default_dir);
    try std.testing.expectError(error.InvalidApplicationCheckpoint, Cursor.open(io, dir, p.log, destination, .recover));
    try dir.deleteDir(io, "quepaxa-applied.v1");
    try dir.writeFile(io, .{ .sub_path = "quepaxa-applied.v1", .data = &@as([4096]u8, @splat(0)) });
    try std.testing.expectError(error.InvalidApplicationCheckpoint, Cursor.open(io, dir, p.log, destination, .recover));
    // A valid frame with trailing bytes must fail as well as a torn frame.
    bytes[frame.len] = 0;
    try dir.writeFile(io, .{ .sub_path = "quepaxa-applied.v1", .data = bytes[0 .. frame.len + 1] });
    try std.testing.expectError(error.InvalidApplicationCheckpoint, Cursor.open(io, dir, p.log, destination, .recover));
    bytes[28] ^= 1;
    try dir.writeFile(io, .{ .sub_path = "quepaxa-applied.v1", .data = frame });
    try std.testing.expectError(error.InvalidApplicationCheckpoint, Cursor.open(io, dir, p.log, destination, .recover));
}

test "QuePaxa HTTP typed outcome recovers an unpublished result and refuses damaged published receipts" {
    try exerciseTypedOutcome(false);
    try exerciseTypedOutcome(true);
}

fn exerciseTypedOutcome(compact: bool) !void {
    const raft = @import("raft_engine");
    const Cursor = antfly.quepaxa.CheckpointedApply;
    const Watch = struct {
        applications: usize = 0,

        fn apply(ptr: *anyopaque, machine: raft.runtime.storage_iface.StateMachine, group: u64, entry: raft.core.Entry) !Cursor.Observation {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try machine.applyReady(group, null, &.{entry}, &.{});
            self.applications += 1;
            return if (std.mem.eql(u8, entry.data, "reject"))
                .{ .rejection = "conflict", .primary_effect_absent = true }
            else
                .{};
        }

        fn rejection(tag: []const u8) anyerror {
            return if (std.mem.eql(u8, tag, "conflict")) error.IntentConflict else error.UnsupportedApplicationResult;
        }
    };
    var watch: Watch = .{};
    const tags = Cursor.TagCodec.fromEnum(enum { conflict });
    var observer: Cursor.Observer = .{ .native_policy = .allow_native, .ptr = &watch, .apply = Watch.apply, .rejection = Watch.rejection, .compact_tags = if (compact) tags else null };
    var cluster: Cluster = undefined;
    try cluster.initWithApplication(group_id, 48);
    defer cluster.deinit();
    const p = &cluster.peers[0];
    var rng = std.Random.DefaultPrng.init(22);
    var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink() };
    const dst = machine.stateMachine();
    const io = std.testing.io;
    const dir = cluster.dir.dir;
    const cp = "quepaxa-applied.v1";
    const journal = if (compact) "quepaxa-results.v2" else "quepaxa-results.v1";
    const Capture = struct {
        peer: *Group,
        proof: Group.AppliedPrefix = undefined,

        pub fn open(self: *@This(), index: u64) !void {
            self.proof = try self.peer.appliedPrefixLocked(index);
        }
    };
    var capture = Capture{ .peer = p };
    var first: Group.AppliedPrefix = undefined;
    var second: Group.AppliedPrefix = undefined;
    {
        var sink = try Cursor.openWithResults(io, dir, p.log, dst, .create, observer);
        defer sink.deinit();
        try std.testing.expectEqual(@as(u64, 0), try p.readSnapshot(&sink, rng.random(), 2, 32, &capture));
        first = capture.proof;
        const result = try p.submitAtPrefix(first, 1, "success", rng.random(), 32, &sink, 2);
        try std.testing.expectEqual(@as(u64, 1), result.cut.index);
        try std.testing.expectEqual(1, try (try p.tryCommandResult(1, 1, "success", &sink)).requireSuccess());
        try std.testing.expectError(error.WrongApplicationResult, p.tryCommandResult(1, 2, "success", &sink));
        try std.testing.expectError(error.WrongApplicationResult, p.tryCommandResult(1, 1, "changed", &sink));
        {
            p.mutex.lockUncancelable(io);
            defer p.mutex.unlock(io);
            try std.testing.expectError(error.ReadUnavailable, p.tryCommandResult(1, 1, "success", &sink));
        }
        try std.testing.expectEqual(@as(u64, 1), try p.readSnapshot(&sink, rng.random(), 2, 32, &capture));
        second = capture.proof;
        try std.testing.expectEqualDeep(result, second);
        // Even at the same numeric slot, a different history or owner
        // configuration cannot authorize a new mutation.
        var stale = second;
        stale.cut.hash[0] ^= 1;
        try std.testing.expectError(error.PrefixChanged, p.submitAtPrefix(stale, 2, "reject", rng.random(), 32, &sink, 2));
        try std.testing.expectError(error.PrefixChanged, p.submitSlotBoundAtPrefix(stale, 2, "reject", rng.random(), 32, &sink, 2));
        stale = second;
        stale.config.application += 1;
        try std.testing.expectError(error.PrefixChanged, p.submitAtPrefix(stale, 2, "reject", rng.random(), 32, &sink, 2));
        try std.testing.expectError(error.PrefixChanged, p.submitSlotBoundAtPrefix(stale, 2, "reject", rng.random(), 32, &sink, 2));
        stale = second;
        stale.config.incarnation = @as([32]u8, @splat(1));
        try std.testing.expectError(error.PrefixChanged, p.submitAtPrefix(stale, 2, "reject", rng.random(), 32, &sink, 2));
        try std.testing.expectError(error.PrefixChanged, p.submitSlotBoundAtPrefix(stale, 2, "reject", rng.random(), 32, &sink, 2));
        try std.testing.expectEqual(@as(u64, 1), p.log.committed);
        try dir.rename(cp, dir, "previous", io);
        try dir.createDir(io, cp, .default_dir);
        if (p.submitResult(2, "reject", rng.random(), 32, &sink, 2)) |_| return error.ExpectedCheckpointFailure else |_| {}
        try std.testing.expectEqual(2, watch.applications);
        try std.testing.expectError(error.ApplicationRecoveryRequired, sink.checkResult(group_id, 2, Log.digest(2, "reject"), try p.log.prefixHash(2)));
        try dir.deleteDir(io, cp);
        try dir.rename("previous", dir, cp, io);
    }
    // Recovery must reject even an alias to the correct unpublished tail.
    try dir.rename(journal, dir, "saved-journal", io);
    try dir.symLink(io, "saved-journal", journal, .{});
    try std.testing.expectError(error.InvalidApplicationResult, Cursor.openWithResults(io, dir, p.log, dst, .recover, observer));
    try dir.deleteFile(io, journal);
    try dir.createDir(io, journal, .default_dir);
    try std.testing.expectError(error.InvalidApplicationResult, Cursor.openWithResults(io, dir, p.log, dst, .recover, observer));
    try dir.deleteDir(io, journal);
    try dir.rename("saved-journal", dir, journal, io);
    // The replacement binary can write compact receipts on fresh roots and
    // still reopen voters whose checkpoints select the original journal.
    observer.compact_tags = tags;
    try std.testing.expectError(error.InvalidApplicationCheckpoint, Cursor.open(io, dir, p.log, dst, .recover));
    {
        var sink = try Cursor.openWithResults(io, dir, p.log, dst, .recover, observer);
        defer sink.deinit();
        try std.testing.expectError(error.ApplicationResultPending, p.tryCommandResult(2, 2, "reject", &sink));
        try std.testing.expectError(error.ApplicationResultPending, sink.checkResult(group_id, 2, Log.digest(2, "reject"), try p.log.prefixHash(2)));
        const writes = antfly.common.replicated_write;
        var mount = Group.Writer(Cursor){ .peer = p, .sink = &sink, .max_rounds = 32, .max_entries = 1 };
        const writer = writes.GroupWriter.bind(&mount);
        const rejected: writes.Command = .{ .request_id = 2, .bytes = "reject" };
        try std.testing.expectEqual(2, (try writer.write(.applied, rejected)).applied_index);
        const result = try writer.write(.result, rejected);
        try std.testing.expectEqual(2, result.applied_index);
        try std.testing.expectEqual(@as(?anyerror, error.IntentConflict), result.rejection);
        try std.testing.expect(result.primary_effect_absent);
        try std.testing.expectError(error.IntentConflict, result.requireSuccess());
        try std.testing.expectEqualDeep(result, try p.tryCommandResult(2, 2, "reject", &sink));
        try std.testing.expectEqual(2, watch.applications);
        const applied_cut = try sink.raftReturnAppliedCut(group_id, 48);
        try std.testing.expectEqual(@as(u64, 2), applied_cut.index);
        try std.testing.expectEqual(try p.log.prefixHash(2), applied_cut.hash);
        try std.testing.expectError(error.WrongApplicationCheckpoint, sink.raftReturnAppliedCut(group_id, 49));
        const encode = @import("antfly").data.raft_return_writer.encodeOutcome;
        try std.testing.expectEqual(try encode(error.IntentConflict), try sink.raftReturnOutcome(group_id, 2, Log.digest(2, "reject"), applied_cut.hash));
        try std.testing.expectEqual(try encode(null), try sink.raftReturnOutcome(group_id, 1, Log.digest(1, "success"), try p.log.prefixHash(1)));
        try std.testing.expectError(error.WrongApplicationHistory, sink.raftReturnOutcome(group_id, 2, Log.digest(2, "reject"), try p.log.prefixHash(1)));
        try std.testing.expectError(error.WrongApplicationHistory, sink.checkResult(group_id, 2, Log.digest(2, "reject"), try p.log.prefixHash(1)));
        try std.testing.expectError(error.WrongApplicationResult, sink.checkResult(group_id, 2, Log.digest(1, "success"), try p.log.prefixHash(2)));
    }
    const file = try dir.openFile(io, journal, .{ .mode = .read_write });
    defer file.close(io);
    const end = try file.length(io);
    try std.testing.expectEqual(@as(u64, if (compact) 256 else 512), end);
    try file.writePositionalAll(io, "torn unpublished tail", end);
    try std.testing.expectError(error.AppliedIndexAheadOfLog, Cursor.openWithResults(io, dir, p.log, dst, .recover, observer));
    try std.testing.expectEqual(@as(u64, 3), try p.submit(3, "later", rng.random(), 32));
    {
        var sink = try Cursor.openWithResults(io, dir, p.log, dst, .recover, observer);
        defer sink.deinit();
        try std.testing.expectEqual(@as(u64, 3), try p.submitResult(3, "later", rng.random(), 32, &sink, 1));
        try std.testing.expectEqual(3, watch.applications);
        // Simulate a lost reply for both outcomes. A fresh caller with only
        // the admitted predecessor, ID and payload can resolve the original
        // outcome after reopen and a later write, without a new round.
        try std.testing.expectEqual(@as(u64, 1), (try p.submitAtPrefix(first, 1, "success", rng.random(), 0, &sink, 0)).cut.index);
        // A client request cannot prove completion of an invocation at
        // the same position, even if its bytes and low ID bits match.
        try std.testing.expectError(error.PrefixChanged, p.submitSlotBoundAtPrefix(first, 1, "success", rng.random(), 0, &sink, 0));
        try std.testing.expectError(error.IntentConflict, p.submitAtPrefix(second, 2, "reject", rng.random(), 0, &sink, 0));
        try std.testing.expectError(error.PrefixChanged, p.submitResultAfter(2, 2, "reject", rng.random(), 0, &sink, 0));
        try std.testing.expectError(error.RequestConflict, p.submitAtPrefix(first, 1, "changed", rng.random(), 0, &sink, 0));
        try std.testing.expectEqual(@as(u64, 3), p.log.committed);
        try std.testing.expectEqual(3, watch.applications);
        try file.writePositionalAll(io, "bad", 0);
        try std.testing.expectError(error.InvalidApplicationResult, sink.raftReturnOutcome(group_id, 1, Log.digest(1, "success"), try p.log.prefixHash(1)));
        var mount = Group.Writer(Cursor){ .peer = p, .sink = &sink, .max_rounds = 32, .max_entries = 0 };
        try std.testing.expectError(error.InvalidApplicationResult, antfly.common.replicated_write.GroupWriter.bind(&mount).write(.result, .{ .request_id = 1, .bytes = "success" }));
        try std.testing.expectError(error.IntentConflict, p.submitResult(2, "reject", rng.random(), 32, &sink, 0));
    }
    try file.setLength(io, end);
    try std.testing.expectError(error.InvalidApplicationResultsLength, Cursor.openWithResults(io, dir, p.log, dst, .recover, observer));

    // Resolve the same lost replies on a different voter with an independent
    // checkpoint and no connection to the original submitter.
    cluster.stop(0);
    cluster.stop(2);
    try cluster.recover(2);
    const cold = &cluster.peers[2];
    var other = std.testing.tmpDir(.{});
    defer other.cleanup();
    var recovered: Watch = .{};
    var other_machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink() };
    var replica = try Cursor.openWithResults(io, other.dir, cold.log, other_machine.stateMachine(), .create, .{
        .native_policy = .allow_native,
        .ptr = &recovered,
        .apply = Watch.apply,
        .rejection = Watch.rejection,
    });
    defer replica.deinit();
    if (cold.log.committed < second.cut.index) {
        try std.testing.expectError(error.MissingCommittedPrefix, cold.submitAtPrefix(second, 2, "reject", rng.random(), 0, &replica, 0));
    }
    var cold_capture = Capture{ .peer = cold };
    try std.testing.expectEqual(@as(u64, 3), try cold.readSnapshot(&replica, rng.random(), 3, 64, &cold_capture));
    try std.testing.expectEqual(3, recovered.applications);
    try std.testing.expectEqual(@as(u64, 1), (try cold.submitAtPrefix(first, 1, "success", rng.random(), 0, &replica, 0)).cut.index);
    try std.testing.expectError(error.IntentConflict, cold.submitAtPrefix(second, 2, "reject", rng.random(), 0, &replica, 0));
    try std.testing.expectEqual(3, recovered.applications);
    try std.testing.expectEqual(@as(u64, 3), cold.log.committed);
}

test "QuePaxa HTTP retries receipt and checkpoint disk exhaustion without reapplying a command" {
    const Cursor = antfly.quepaxa.CheckpointedApply;
    const raft = @import("raft_engine");
    const Watch = struct {
        applied: usize = 0,

        fn apply(ptr: *anyopaque, _: raft.runtime.storage_iface.StateMachine, _: u64, entry: raft.core.Entry) !Cursor.Observation {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.applied += 1;
            return if (std.mem.eql(u8, entry.data, "rejected"))
                .{ .rejection = "conflict", .primary_effect_absent = true }
            else
                .{};
        }

        fn rejection(tag: []const u8) anyerror {
            return if (std.mem.eql(u8, tag, "conflict")) error.IntentConflict else error.UnsupportedApplicationResult;
        }
    };
    for ([_]bool{ false, true }) |compact| {
        const Failure = error{ NoSpaceLeft, DiskQuota };
        for ([_]Failure{ error.NoSpaceLeft, error.DiskQuota }) |receipt_failure| {
            const checkpoint_failure: Failure = if (receipt_failure == error.NoSpaceLeft) error.DiskQuota else error.NoSpaceLeft;
            var cluster: Cluster = undefined;
            try cluster.initWithApplication(group_id, 47);
            defer cluster.deinit();
            const peer = &cluster.peers[0];
            var rng = std.Random.DefaultPrng.init(47);
            var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink() };
            const dir = cluster.dir.dir;
            var watch: Watch = .{};
            const observer: Cursor.Observer = .{
                .native_policy = .allow_native,
                .ptr = &watch,
                .apply = Watch.apply,
                .rejection = Watch.rejection,
                .compact_tags = if (compact) Cursor.TagCodec.fromEnum(enum { conflict }) else null,
            };
            {
                var sink = try Cursor.openWithResults(std.testing.io, dir, peer.log, machine.stateMachine(), .create, observer);
                defer sink.deinit();
                sink.completion_failure = receipt_failure;
                sink.completion_fault = .partial_receipt;
                try std.testing.expectError(receipt_failure, peer.submitResult(1, "rejected", rng.random(), 32, &sink, 2));
                try std.testing.expectEqual(1, watch.applied);
                try std.testing.expectError(receipt_failure, peer.captureFrozenPrefix(&sink));
                try std.testing.expectError(receipt_failure, peer.readBarrier(&sink, rng.random(), 2, 32));
                try std.testing.expectEqual(.unavailable, try peer.followOnce(peer.log.local, &sink, 1));
                try std.testing.expectEqual(1, watch.applied);

                // The second fault occurs after replacing the checkpoint file.
                // Retrying it must preserve the same receipt and application.
                sink.completion_failure = checkpoint_failure;
                sink.completion_fault = .checkpoint_directory_sync;
                try std.testing.expectError(checkpoint_failure, peer.applyOne(&sink));
                try std.testing.expectError(checkpoint_failure, sink.appliedIndex(group_id));
                try std.testing.expectEqual(1, watch.applied);
                sink.completion_fault = null;
                const cut = try peer.readBarrier(&sink, rng.random(), 1, 32);
                try std.testing.expectEqual(1, cut);
                const result = try sink.commandResult(group_id, cut, Log.digest(1, "rejected"), try peer.log.prefixHash(cut));
                try std.testing.expectError(error.IntentConflict, result.requireSuccess());
                try std.testing.expect(result.primary_effect_absent);
                try std.testing.expectEqual(1, watch.applied);
            }
            {
                var sink = try Cursor.openWithResults(std.testing.io, dir, peer.log, machine.stateMachine(), .recover, observer);
                defer sink.deinit();
                try std.testing.expectError(error.IntentConflict, peer.submitResult(1, "rejected", rng.random(), 32, &sink, 1));
                try std.testing.expectEqual(2, try peer.submitResult(2, "fresh", rng.random(), 32, &sink, 1));
                try std.testing.expectEqual(2, watch.applied);
            }
        }
    }
}

test "QuePaxa HTTP table snapshot restores one authenticated cut and original command outcomes" {
    try exerciseTableSnapshot(null);
}

test "QuePaxa HTTP table snapshot fences earlier incarnations and accepts the same cut on another voter" {
    try exerciseTableSnapshot(@splat(7));
}

fn exerciseTableSnapshot(incarnation: ?[32]u8) !void {
    const raft = @import("raft_engine");
    const Cursor = antfly.quepaxa.CheckpointedApply;
    const App = struct {
        const io = std.testing.io;
        const checkpoint = "quepaxa-applied.v1";
        dir: std.Io.Dir,
        cut: enum { projection, checkpoint, none } = .projection,
        installs: usize = 0,

        fn apply(_: *anyopaque, machine: raft.runtime.storage_iface.StateMachine, group: u64, entry: raft.core.Entry) !Cursor.Observation {
            try machine.applyReady(group, null, &.{entry}, &.{});
            return if (std.mem.eql(u8, entry.data, "reject")) .{ .rejection = "intent_conflict", .primary_effect_absent = true } else .{};
        }

        fn rejection(tag: []const u8) anyerror {
            return if (std.mem.eql(u8, tag, "intent_conflict")) error.IntentConflict else error.UnsupportedApplicationResult;
        }

        fn install(raw: *anyopaque, images: Cursor.SnapshotImages) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(2, images.index);
            self.installs += 1;
            try self.dir.writeFile(io, .{ .sub_path = "projection", .data = images.projection });
            if (self.cut == .projection) return error.InterruptedSnapshot;
            try self.dir.writeFile(io, .{ .sub_path = "native", .data = images.native });
            if (self.cut == .checkpoint) {
                try self.dir.rename(checkpoint, self.dir, "prior-checkpoint", io);
                try self.dir.createDir(io, checkpoint, .default_dir);
            }
        }
    };

    var cluster: Cluster = undefined;
    try cluster.initScoped(group_id, 48, incarnation != null, members, null, null, incarnation);
    defer cluster.deinit();
    const peer = &cluster.peers[0];
    var random = std.Random.DefaultPrng.init(42);
    var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink() };
    const state = machine.stateMachine();
    const io = std.testing.io;
    var target = std.testing.tmpDir(.{});
    defer target.cleanup();
    var app: App = .{ .dir = target.dir };
    const observer: Cursor.Observer = .{ .native_policy = .allow_native, .ptr = &app, .native_first_application = 48, .apply = App.apply, .rejection = App.rejection };
    const key: [32]u8 = @splat(13);
    const limit = 8192;
    const images: Cursor.SnapshotImages = .{ .index = 2, .projection = "raw at two", .native = "native at two" };
    var source = try Cursor.openWithResults(io, cluster.dir.dir, peer.log, state, .create, observer);
    defer source.deinit();
    try std.testing.expectEqual(1, try peer.submitResult(1, "success", random.random(), 32, &source, 2));
    try std.testing.expectError(error.IntentConflict, peer.submitResult(2, "reject", random.random(), 32, &source, 2));
    const bytes = try source.exportSnapshot(a, peer.log, images, key, limit);
    defer a.free(bytes);
    try std.testing.expectError(error.SnapshotTooLarge, source.exportSnapshot(a, peer.log, images, key, bytes.len - 1));
    const changed = try source.exportSnapshot(a, peer.log, .{ .index = 2, .projection = "wrong raw", .native = "native at two" }, key, limit);
    defer a.free(changed);
    var empty = try Cursor.openWithResults(io, target.dir, peer.log, state, .create, observer);
    empty.deinit();

    const installer: Cursor.SnapshotInstaller = .{ .ptr = &app, .install = App.install };
    try std.testing.expectError(error.InvalidApplicationSnapshot, Cursor.restoreSnapshot(io, target.dir, peer.log, state, observer, bytes, @splat(14), limit, installer));
    {
        var crossed: Cluster = undefined;
        try crossed.initScoped(group_id, 48, incarnation != null, members, null, null, incarnation);
        defer crossed.deinit();
        const other = &crossed.peers[0];
        _ = try other.submit(1, "different", random.random(), 32);
        _ = try other.submit(2, "reject", random.random(), 32);
        try std.testing.expectError(error.WrongApplicationHistory, Cursor.restoreSnapshot(io, target.dir, other.log, state, observer, bytes, key, limit, installer));
    }
    {
        // Recreate the group with an identical history but different enrollment.
        const foreign_incarnation: ?[32]u8 = if (incarnation == null) @splat(8) else @splat(9);
        var crossed: Cluster = undefined;
        try crossed.initScoped(group_id, 48, true, members, null, null, foreign_incarnation);
        defer crossed.deinit();
        const other = &crossed.peers[0];
        _ = try other.submit(1, "success", random.random(), 32);
        _ = try other.submit(2, "reject", random.random(), 32);
        try std.testing.expectEqual(try peer.log.prefixHash(2), try other.log.prefixHash(2));
        try std.testing.expectError(error.WrongApplicationHistory, source.exportSnapshot(a, other.log, images, key, limit));
        // Provision an empty destination using the new incarnation itself.
        var foreign_target = std.testing.tmpDir(.{});
        defer foreign_target.cleanup();
        var foreign_empty = try Cursor.openWithResults(io, foreign_target.dir, other.log, state, .create, observer);
        foreign_empty.deinit();
        try std.testing.expectError(error.InvalidApplicationSnapshot, Cursor.restoreSnapshot(io, foreign_target.dir, other.log, state, observer, bytes, key, limit, installer));
        var foreign_open = try Cursor.openWithResults(io, foreign_target.dir, other.log, state, .recover, observer);
        defer foreign_open.deinit();
        try std.testing.expectEqual(0, try foreign_open.appliedIndex(group_id));
    }
    try std.testing.expectEqual(0, app.installs);
    const receiver = &cluster.peers[1];
    try std.testing.expect(try receiver.catchUp(0, 1));
    try std.testing.expect(try receiver.catchUp(0, 2));
    try std.testing.expectError(error.InterruptedSnapshot, Cursor.restoreSnapshot(io, target.dir, receiver.log, state, observer, bytes, key, limit, installer));
    var checkpoint_bytes: [132]u8 = undefined;
    const pending = try target.dir.readFile(io, App.checkpoint, &checkpoint_bytes);
    try std.testing.expectEqualStrings("QPR1", pending[0..4]);
    try std.testing.expectError(error.ApplicationSnapshotRecoveryRequired, Cursor.openWithResults(io, target.dir, peer.log, state, .recover, observer));
    try std.testing.expectError(error.ConflictingApplicationSnapshot, Cursor.restoreSnapshot(io, target.dir, peer.log, state, observer, changed, key, limit, installer));
    try std.testing.expectEqual(1, app.installs);

    app.cut = .checkpoint;
    if (Cursor.restoreSnapshot(io, target.dir, peer.log, state, observer, bytes, key, limit, installer)) |_| return error.ExpectedCheckpointFailure else |_| {}
    try target.dir.deleteDir(io, App.checkpoint);
    try target.dir.rename("prior-checkpoint", target.dir, App.checkpoint, io);
    try std.testing.expectError(error.ApplicationSnapshotRecoveryRequired, Cursor.openWithResults(io, target.dir, peer.log, state, .recover, observer));
    app.cut = .none;
    try Cursor.restoreSnapshot(io, target.dir, peer.log, state, observer, bytes, key, limit, installer);
    try std.testing.expectEqual(3, app.installs);
    const installed = try target.dir.readFile(io, App.checkpoint, &checkpoint_bytes);
    try std.testing.expectEqualStrings("QPC3", installed[0..4]);

    var buf: [64]u8 = undefined;
    try std.testing.expectEqualStrings(images.projection, try target.dir.readFile(io, "projection", &buf));
    try std.testing.expectEqualStrings(images.native, try target.dir.readFile(io, "native", &buf));
    {
        var restored = try Cursor.openWithResults(io, target.dir, peer.log, state, .recover, observer);
        defer restored.deinit();
        try std.testing.expectEqual(2, try restored.appliedIndex(group_id));
        try std.testing.expectEqual(1, try peer.submitResult(1, "success", random.random(), 32, &restored, 0));
        try std.testing.expectError(error.IntentConflict, peer.submitResult(2, "reject", random.random(), 32, &restored, 0));
        // A lost reply can be resolved after recovery only from the exact
        // checkpointed command. These two requests use explicit IDs.
        const late = try peer.commandResult(1, 1, "success", &restored);
        try std.testing.expectEqual(1, try late.requireSuccess());
        try std.testing.expectError(error.WrongApplicationResult, peer.commandResult(1, 2, "success", &restored));
        try std.testing.expectError(error.WrongApplicationResult, peer.commandResult(1, 1, "different", &restored));
        const rejected = try peer.commandResult(2, 2, "reject", &restored);
        try std.testing.expectError(error.IntentConflict, rejected.requireSuccess());
        // An identified receipt cannot resolve a slot-bound invocation.
        try std.testing.expectError(error.WrongApplicationResult, peer.trySlotBoundCommandResult(1, 1, "success", &restored));
        const rejection = try restored.commandResult(group_id, 2, Log.digest(2, "reject"), try peer.log.prefixHash(2));
        try std.testing.expect(rejection.primary_effect_absent);
        try std.testing.expectEqual(3, try peer.submitSlotBoundResultAfter(2, 73, "later", random.random(), 32, &restored, 1));
    }
    try Cursor.restoreSnapshot(io, target.dir, peer.log, state, observer, bytes, key, limit, installer);
    try std.testing.expectEqual(3, app.installs);
    const window: ?@import("quepaxa").WindowedKey = if (incarnation) |scope| .{
        .group = group_id,
        .incarnation = scope,
        .request = Log.windowedRequest(5, 21),
    } else null;
    {
        var advanced = try Cursor.openWithResults(io, target.dir, peer.log, state, .recover, observer);
        defer advanced.deinit();
        try std.testing.expectEqual(3, try advanced.appliedIndex(group_id));
        // A timed-out restore uses a slot-bound receipt. After reopening the
        // journal, the slot, nonce and bytes must still agree. A busy peer
        // cannot be queued behind when the original deadline has elapsed.
        {
            try peer.mutex.lock(io);
            defer peer.mutex.unlock(io);
            try std.testing.expectError(error.ReadUnavailable, peer.trySlotBoundCommandResult(3, 73, "later", &advanced));
        }
        const receipt = try peer.trySlotBoundCommandResult(3, 73, "later", &advanced);
        try std.testing.expectEqual(3, try receipt.requireSuccess());
        try std.testing.expectError(error.WrongApplicationResult, peer.trySlotBoundCommandResult(3, 74, "later", &advanced));
        try std.testing.expectError(error.WrongApplicationResult, peer.trySlotBoundCommandResult(3, 73, "different", &advanced));
        const before = capture: {
            try peer.mutex.lock(io);
            defer peer.mutex.unlock(io);
            break :capture try peer.appliedPrefixLocked(3);
        };
        try std.testing.expectEqual(4, try peer.submitSlotBoundResultAfter(3, 11, "success", random.random(), 32, &advanced, 1));
        try std.testing.expectError(error.IntentConflict, peer.submitSlotBoundResultAfter(4, 12, "reject", random.random(), 32, &advanced, 1));
        // Reconstruct both prefixes from their exact durable results with
        // no proposal rounds or apply budget, even after a later decision.
        const after = try peer.submitSlotBoundAtPrefix(before, 11, "success", random.random(), 0, &advanced, 0);
        try std.testing.expectEqual(4, after.cut.index);
        try std.testing.expectEqualDeep(try peer.log.prefixHash(4), after.cut.hash);
        try std.testing.expectError(error.PrefixChanged, peer.submitSlotBoundAtPrefix(before, 12, "success", random.random(), 0, &advanced, 0));
        try std.testing.expectError(error.IntentConflict, peer.submitSlotBoundAtPrefix(after, 12, "reject", random.random(), 0, &advanced, 0));
        try std.testing.expectEqual(5, peer.log.committed);
        if (window) |request| {
            try std.testing.expectEqual(6, try peer.submitWindowedAfter(5, request, "success", random.random(), 32));
            try std.testing.expectError(error.ApplicationResultPending, peer.tryWindowedCommandResult(6, request, "success", &advanced));
            try peer.applyThrough(6, &advanced, 1);
        }
    }
    // Recover lost replies from exact slot, nonce and command bytes. A busy
    // peer must not delay observation or turn a miss into a resubmission.
    var reopened = try Cursor.openWithResults(io, target.dir, peer.log, state, .recover, observer);
    defer reopened.deinit();
    const late = try peer.trySlotBoundCommandResult(4, 11, "success", &reopened);
    try std.testing.expectEqual(4, try late.requireSuccess());
    try std.testing.expectError(error.WrongApplicationResult, peer.trySlotBoundCommandResult(4, 12, "success", &reopened));
    try std.testing.expectError(error.WrongApplicationResult, peer.trySlotBoundCommandResult(4, 11, "different", &reopened));
    const rejected = try peer.trySlotBoundCommandResult(5, 12, "reject", &reopened);
    try std.testing.expectError(error.IntentConflict, rejected.requireSuccess());
    if (window) |request| {
        const result = try peer.tryWindowedCommandResult(6, request, "success", &reopened);
        try std.testing.expectEqual(6, try result.requireSuccess());
        try std.testing.expectError(error.WrongApplicationResult, peer.tryWindowedCommandResult(5, request, "success", &reopened));
        try std.testing.expectError(error.WrongApplicationResult, peer.tryWindowedCommandResult(6, request, "changed", &reopened));
        try std.testing.expectError(error.WrongApplicationResult, peer.tryCommandResult(6, request.request, "success", &reopened));
        var other = request;
        other.incarnation[0] ^= 1;
        try std.testing.expectError(error.WrongRequestScope, peer.tryWindowedCommandResult(6, other, "success", &reopened));
    }
    try peer.mutex.lock(io);
    defer peer.mutex.unlock(io);
    try std.testing.expectError(error.ReadUnavailable, peer.trySlotBoundCommandResult(4, 11, "success", &reopened));
    if (window) |request| try std.testing.expectError(error.ReadUnavailable, peer.tryWindowedCommandResult(6, request, "success", &reopened));
}

test "QuePaxa HTTP native snapshots resume installation against independently retained history" {
    const storage = @import("raft_engine").runtime.storage_iface;
    const core = @import("raft_engine").core;
    const Cursor = antfly.quepaxa.CheckpointedApply;
    const Machine = struct {
        const native = "AFDS\x04physical image";
        const manifest = "application manifest";
        dir: std.Io.Dir,
        fail_install: bool = true,
        installs: usize = 0,

        fn machine(self: *@This()) storage.StateMachine {
            return .{ .ptr = self, .vtable = &.{ .prepare_snapshot = prepare, .apply_ready = applyReady } };
        }

        fn prepare(ptr: *anyopaque, group: u64, index: u64) !?storage.SnapshotSource {
            try std.testing.expectEqual(group_id, group);
            try std.testing.expectEqual(2, index);
            return .{ .ptr = ptr, .vtable = &.{ .materialize = materialize, .deinit = release } };
        }

        fn materialize(ptr: *anyopaque, _: std.mem.Allocator) !storage.SnapshotMaterialization {
            return .{ .artifact = .{ .ptr = ptr, .vtable = &.{
                .len = len,
                .application_manifest = applicationManifest,
                .write_to = writeTo,
                .read_all = readAll,
                .deinit = release,
            } } };
        }

        fn len(_: *anyopaque) u64 {
            return native.len;
        }

        fn applicationManifest(_: *anyopaque) []const u8 {
            return manifest;
        }

        fn writeTo(_: *anyopaque, writer: *std.Io.Writer) !void {
            try writer.writeAll(native);
        }

        fn readAll(_: *anyopaque, _: std.mem.Allocator) ![]u8 {
            return error.UnexpectedSnapshotRead;
        }

        fn release(_: *anyopaque) void {}

        fn applyReady(ptr: *anyopaque, group: u64, snapshot: ?core.types.Snapshot, entries: []const core.Entry, _: []const core.ReadState) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const install = snapshot orelse return;
            try std.testing.expectEqual(group_id, group);
            try std.testing.expectEqual(2, install.metadata.index);
            try std.testing.expectEqual(1, install.metadata.term);
            try std.testing.expectEqual(0, entries.len);
            try std.testing.expectEqualStrings(native, install.data);
            self.installs += 1;
            try self.dir.writeFile(std.testing.io, .{ .sub_path = "physical-image", .data = install.data });
            if (self.fail_install) return error.InterruptedSnapshot;
        }

        fn apply(_: *anyopaque, state: storage.StateMachine, group: u64, entry: core.Entry) !Cursor.Observation {
            try state.applyReady(group, null, &.{entry}, &.{});
            return if (std.mem.eql(u8, entry.data, "reject")) .{ .rejection = "intent_conflict" } else .{};
        }

        fn rejection(tag: []const u8) anyerror {
            return if (std.mem.eql(u8, tag, "intent_conflict")) error.IntentConflict else error.UnsupportedApplicationResult;
        }
    };
    var cluster: Cluster = undefined;
    try cluster.initScoped(group_id, 48, true, members, null, null, @splat(8));
    defer cluster.deinit();
    var target = std.testing.tmpDir(.{});
    defer target.cleanup();
    var app: Machine = .{ .dir = target.dir };
    const observer: Cursor.Observer = .{ .native_policy = .allow_native, .ptr = &app, .apply = Machine.apply, .rejection = Machine.rejection };
    const io = std.testing.io;
    const donor = &cluster.peers[0];
    const receiver = &cluster.peers[1];
    var rng = std.Random.DefaultPrng.init(49);
    var source = try Cursor.openWithResults(io, cluster.dir.dir, donor.log, app.machine(), .create, observer);
    defer source.deinit();
    const identity = antfly.replication.request_identity;
    const fingerprint = identity.digest("canonical client request");
    const admitted = try identity.addToBatch(a, fingerprint, "{\"table\":\"docs\"}");
    defer a.free(admitted);
    try std.testing.expectEqual(1, try donor.submitResult(1, admitted, rng.random(), 32, &source, 2));
    try std.testing.expectError(error.IntentConflict, donor.submitResult(2, "reject", rng.random(), 32, &source, 2));
    const limit = 8192;
    const bytes = try source.captureNativeSnapshot(a, donor, rng.random(), 2, 32, limit);
    defer a.free(bytes);
    try std.testing.expect(std.mem.indexOf(u8, bytes, Machine.manifest) != null);
    try std.testing.expectError(error.SnapshotTooLarge, source.captureNativeSnapshot(a, donor, rng.random(), 2, 32, bytes.len - 1));
    {
        try std.testing.expect((try receiver.voterSnapshotDonor(a, members[0], .{})) == null);
        var image_dir = std.testing.tmpDir(.{});
        defer image_dir.cleanup();
        try image_dir.dir.writeFile(io, .{ .sub_path = Group.compaction_snapshot_name, .data = bytes });
        const donor_path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/staged-donor", .{image_dir.sub_path}, 0);
        defer a.free(donor_path);
        var donor_wal = try antfly.wal.WAL.open(donor_path, .{ .backend = .lsm });
        defer donor_wal.close();
        const anchor: @FieldType(Log.Compaction, "snapshot") = .{ .index = 2, .hash = try donor.log.prefixHash(2) };
        const compaction = Group.archiveCompaction(anchor, donor.config.key);
        const cut = try donor.log.writeCompactedVoter(a, &donor_wal, compaction);
        var compacted = try Log.recoverCompactedVoter(a, &donor_wal, donor.log.config, cut, compaction);
        defer compacted.deinit();
        {
            // Simulate a protected owner with a producer returning a plaintext
            // artifact. Replacing its cursor must still reject the next export
            // before writing any bytes to a learner's staging file.
            const policy = source.results.?.observer.native_policy;
            source.results.?.observer.native_policy = .require_protected;
            defer source.results.?.observer.native_policy = policy;
            var replacement = try source.openCompactedCursor(image_dir.dir, &compacted);
            defer replacement.deinit();
            const pin = try replacement.pinNativeSnapshot(a, &compacted, anchor.index, limit);
            defer pin.deinit();
            try std.testing.expectError(error.InvalidApplicationSnapshot, pin.materialize(donor.config.key, limit));
            const learner_file = try image_dir.dir.createFile(io, "learner", .{ .read = true });
            defer learner_file.close(io);
            try std.testing.expectError(error.InvalidApplicationSnapshot, pin.writeFile(io, learner_file, donor.config.key, limit));
            try std.testing.expectEqual(0, try learner_file.length(io));
        }
        const full_log = donor.log;
        donor.mutex.lockUncancelable(io);
        donor.log = &compacted;
        donor.voter_snapshot_dir = image_dir.dir;
        donor.mutex.unlock(io);
        defer {
            donor.closeVoterSnapshotTransfers();
            donor.mutex.lockUncancelable(io);
            donor.log = full_log;
            donor.voter_snapshot_dir = null;
            donor.mutex.unlock(io);
        }

        var offered = (try receiver.voterSnapshotDonor(a, members[0], .{})) orelse return error.MissingApplicationSnapshot;
        try std.testing.expectEqual(anchor, offered.snapshot);
        offered.history.transfer.max_bytes = Log.PeerProtocol.handoff_piece_overhead + 64;
        var catchup = std.testing.tmpDir(.{});
        defer catchup.cleanup();
        const spool = try catchup.dir.createFile(io, "snapshot", .{ .read = true });
        defer spool.close(io);
        var wrong_cut = offered.history;
        wrong_cut.upper += 1;
        try std.testing.expect(!(try wrong_cut.downloadSnapshot(a, io, spool)));
        try std.testing.expect(try offered.history.downloadSnapshot(a, io, spool));
        const downloaded = try catchup.dir.readFileAlloc(io, "snapshot", a, .limited(limit));
        defer a.free(downloaded);
        try std.testing.expectEqualSlices(u8, bytes, downloaded);

        const old_path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/old", .{catchup.sub_path}, 0);
        defer a.free(old_path);
        var old_wal = try antfly.wal.WAL.open(old_path, .{ .backend = .lsm });
        defer old_wal.close();
        var lagging = try Log.create(a, &old_wal, receiver.log.config);
        defer lagging.deinit();
        const staged_path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/wal", .{catchup.sub_path}, 0);
        defer a.free(staged_path);
        var staged = try antfly.wal.WAL.open(staged_path, .{ .backend = .lsm });
        defer staged.close();
        try lagging.writeCaughtUpVoter(a, &staged, &offered.history, compaction);
        var recovered = try Log.recoverCompactedVoter(a, &staged, lagging.config, offered.snapshot, compaction);
        defer recovered.deinit();
        try std.testing.expectError(error.SnapshotRequired, recovered.readUpperBound());

        var target_app: Machine = .{ .dir = catchup.dir };
        const target_observer: Cursor.Observer = .{ .native_policy = .allow_native, .ptr = &target_app, .apply = Machine.apply, .rejection = Machine.rejection };
        var initializing = try Cursor.openWithResults(io, catchup.dir, &recovered, target_app.machine(), .create, target_observer);
        initializing.deinit();
        // A valid package from an unprotected predecessor cannot begin a
        // restore or leave a pending cursor on a protected destination.
        var protected_target = target_observer;
        protected_target.native_policy = .require_protected;
        try std.testing.expectError(error.InvalidApplicationSnapshot, Cursor.restoreNativeSnapshot(io, catchup.dir, &recovered, target_app.machine(), protected_target, downloaded, donor.config.key, limit, offered.snapshot.index, null));
        var unchanged = try Cursor.openWithResults(io, catchup.dir, &recovered, target_app.machine(), .recover, protected_target);
        unchanged.deinit();
        try std.testing.expectError(error.InterruptedSnapshot, Cursor.restoreNativeSnapshot(io, catchup.dir, &recovered, target_app.machine(), target_observer, downloaded, donor.config.key, limit, offered.snapshot.index, null));
        try std.testing.expectError(error.ApplicationSnapshotRecoveryRequired, Cursor.openWithResults(io, catchup.dir, &recovered, target_app.machine(), .recover, target_observer));
        try std.testing.expectError(error.SnapshotRequired, recovered.readUpperBound());
        target_app.fail_install = false;
        try Cursor.restoreNativeSnapshot(io, catchup.dir, &recovered, target_app.machine(), target_observer, downloaded, donor.config.key, limit, offered.snapshot.index, null);
        var finished = try Cursor.openWithResults(io, catchup.dir, &recovered, target_app.machine(), .recover, target_observer);
        defer finished.deinit();
        try finished.confirmCompactedVoting(&recovered);
        try std.testing.expectEqual(offered.snapshot.index, try recovered.readUpperBound());
        const rejected = (try recovered.committedRequest(2)) orelse return error.MissingApplicationResult;
        try std.testing.expectError(error.IntentConflict, finished.checkResult(group_id, rejected.index, rejected.value, try recovered.prefixHash(rejected.index)));
        try std.testing.expectEqual(fingerprint, try recovered.requestFingerprint(a, Log.digest(1, admitted), identity.fromAdmitted));
    }
    var empty = try Cursor.openWithResults(io, target.dir, receiver.log, app.machine(), .create, observer);
    empty.deinit();

    const restore = Cursor.restoreNativeSnapshot;
    const key = receiver.config.key;
    try std.testing.expect(try receiver.catchUp(0, 1));
    try std.testing.expect(try receiver.catchUp(0, 2));
    try std.testing.expectError(error.InvalidApplicationSnapshot, restore(io, target.dir, receiver.log, app.machine(), observer, bytes, key, limit, 1, null));
    try std.testing.expectError(error.InvalidApplicationSnapshot, restore(io, target.dir, receiver.log, app.machine(), observer, bytes, @splat(19), limit, 2, null));
    try std.testing.expectEqual(0, app.installs);
    try std.testing.expectError(error.InterruptedSnapshot, restore(io, target.dir, receiver.log, app.machine(), observer, bytes, key, limit, 2, null));
    try std.testing.expectError(error.ApplicationSnapshotRecoveryRequired, Cursor.openWithResults(io, target.dir, receiver.log, app.machine(), .recover, observer));
    app.fail_install = false;
    try restore(io, target.dir, receiver.log, app.machine(), observer, bytes, key, limit, 2, null);
    try restore(io, target.dir, receiver.log, app.machine(), observer, bytes, key, limit, 2, null);
    try std.testing.expectEqual(2, app.installs);
    {
        var restored = try Cursor.openWithResults(io, target.dir, receiver.log, app.machine(), .recover, observer);
        defer restored.deinit();
        try std.testing.expectEqual(2, try restored.appliedIndex(group_id));
        try std.testing.expectEqual(1, try receiver.submitResult(1, admitted, rng.random(), 32, &restored, 0));
        try std.testing.expectError(error.IntentConflict, receiver.submitResult(2, "reject", rng.random(), 32, &restored, 0));
        try std.testing.expectEqual(3, try receiver.submitResult(3, "after restore", rng.random(), 32, &restored, 1));
    }
    try restore(io, target.dir, receiver.log, app.machine(), observer, bytes, key, limit, 2, null);
    try std.testing.expectEqual(2, app.installs);

    const client = cluster.source(donor, members[2]);
    try std.testing.expectError(error.HandoffUnavailable, client.applicationSnapshot(a, 4));
    const terminal = try donor.reconfigurePlanned(&members, @splat(91), rng.random(), 128);
    try std.testing.expectEqual(4, terminal);
    try std.testing.expectEqual(null, try client.applicationSnapshot(a, terminal));
    donor.handoff_application = &source;
    defer donor.handoff_application = null;
    try std.testing.expectError(error.HandoffUnavailable, client.applicationSnapshot(a, terminal - 1));
    var tiny = client;
    tiny.max_bytes = Log.PeerProtocol.handoff_image_overhead + 12;
    try std.testing.expectEqual(null, try tiny.applicationSnapshot(a, terminal));
    const outside = cluster.source(donor, 99);
    try std.testing.expectError(error.HandoffUnavailable, outside.applicationSnapshot(a, terminal));

    // A denied snapshot is different from an authenticated donor reporting
    // that it has no snapshot. Do not try a second request kind on denial.
    const Rejected = struct {
        calls: usize = 0,
        fn execute(ptr: *anyopaque, _: std.mem.Allocator, _: @import("antfly").raft.transport.http_common.HttpRequest) !@import("antfly").raft.transport.http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            return .{ .status = 403 };
        }
    };
    var refusal: Rejected = .{};
    var denied = client;
    denied.transport = .{ .ptr = &refusal, .vtable = &.{ .execute = Rejected.execute } };
    try std.testing.expectError(error.HandoffUnavailable, denied.applicationSnapshot(a, terminal));
    try std.testing.expectEqual(1, refusal.calls);
    var transferred = (try client.applicationSnapshot(a, terminal)) orelse return error.MissingApplicationSnapshot;
    defer transferred.deinit(a);
    try std.testing.expectEqualSlices(u8, bytes, transferred.bytes);
    var bounded = client;
    bounded.max_bytes = Log.PeerProtocol.handoff_piece_overhead + 64;
    try std.testing.expectEqual(null, try bounded.applicationSnapshot(a, terminal));
    const spool = try target.dir.createFile(io, "chunked", .{ .read = true });
    defer spool.close(io);
    try std.testing.expect(try bounded.downloadApplicationSnapshot(a, io, spool, terminal));
    const downloaded = try target.dir.readFileAlloc(io, "chunked", a, .limited(limit));
    defer a.free(downloaded);
    try std.testing.expectEqualSlices(u8, bytes, downloaded);
    try std.testing.expectError(error.HandoffUnavailable, bounded.downloadApplicationSnapshot(a, io, spool, terminal - 1));
    try std.testing.expectError(error.HandoffUnavailable, outside.downloadApplicationSnapshot(a, io, spool, terminal));
    try std.testing.expectError(error.HandoffUnavailable, denied.downloadApplicationSnapshot(a, io, spool, terminal));
    try std.testing.expectEqual(2, refusal.calls);
    var transferred_target = std.testing.tmpDir(.{});
    defer transferred_target.cleanup();
    app.dir = transferred_target.dir;
    const recipient = &cluster.peers[2];
    try std.testing.expect(try recipient.catchUp(0, 1));
    try std.testing.expect(try recipient.catchUp(0, 2));
    var recipient_empty = try Cursor.openWithResults(io, transferred_target.dir, recipient.log, app.machine(), .create, observer);
    recipient_empty.deinit();
    try restore(io, transferred_target.dir, recipient.log, app.machine(), observer, downloaded, key, limit, terminal, null);
    var recipient_reopened = try Cursor.openWithResults(io, transferred_target.dir, recipient.log, app.machine(), .recover, observer);
    defer recipient_reopened.deinit();
    const restored_index = try recipient_reopened.appliedIndex(group_id);
    try std.testing.expectEqual(2, restored_index);
    const rejected = (try recipient.log.committedRequest(2)) orelse return error.MissingApplicationResult;
    try std.testing.expectError(error.IntentConflict, recipient_reopened.checkResult(group_id, rejected.index, rejected.value, try recipient.log.prefixHash(rejected.index)));

    // Recover the same application cut and outcomes after discarding its
    // command bodies. The archive still carries the post-snapshot command.
    var compacted = std.testing.tmpDir(.{});
    defer compacted.cleanup();
    const archive_path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/wal", .{compacted.sub_path}, 0);
    defer a.free(archive_path);
    const sealed = (try donor.log.handoffInfo(a)).anchor;
    const image = try Cursor.checkedNativeSnapshot(donor.log, downloaded, key, limit, terminal);
    const compaction = Group.archiveCompaction(.{ .index = image.cut.index, .hash = image.cut.prefix }, key);
    {
        var wal = try antfly.wal.WAL.open(archive_path.ptr, .{ .backend = .lsm });
        defer wal.abandonAfterCrash();
        try donor.log.writeCompactedArchive(a, &wal, compaction);
    }
    var archive_wal = try antfly.wal.WAL.open(archive_path.ptr, .{ .backend = .lsm });
    defer archive_wal.close();
    var archive = try Log.recoverCompactedArchive(a, &archive_wal, donor.log.config, sealed, compaction);
    defer archive.deinit();
    try std.testing.expectError(error.SnapshotRequired, archive.fetch(a, rejected.value));
    var router: fixture.Router = .{ .alloc = a, .io = io };
    defer router.deinit();
    var retired: Group = .{
        .io = io,
        .alloc = a,
        .log = &archive,
        .config = donor.config,
        .transport = router.executor(),
        .handoff_archive_dir = cluster.dir.dir,
    };
    const registration = try router.mount(&retired);
    defer registration.unmount() catch unreachable;
    var listener = transport.StdHttpListener.init(a, .{}, router.executor());
    defer listener.deinit();
    try listener.start();
    const base = try listener.baseUri(a);
    defer a.free(base);
    const endpoint = try std.mem.concat(a, u8, &.{ base, transport.Routes.quepaxa_peer });
    defer a.free(endpoint);
    var transfer_client = bounded;
    transfer_client.endpoint = endpoint;
    try std.testing.expectError(error.HandoffUnavailable, denied.compactedHistoryEntry(a, 1));
    try std.testing.expectEqual(3, refusal.calls);
    var unauthorized = outside;
    unauthorized.endpoint = endpoint;
    try std.testing.expectError(error.HandoffUnavailable, unauthorized.compactedHistoryEntry(a, 1));
    const transferred_image = try compacted.dir.createFile(io, "transferred", .{ .read = true });
    defer transferred_image.close(io);
    try std.testing.expect(try transfer_client.downloadApplicationSnapshot(a, io, transferred_image, terminal));
    const restore_bytes = try compacted.dir.readFileAlloc(io, "transferred", a, .limited(limit));
    defer a.free(restore_bytes);
    try std.testing.expectEqualSlices(u8, downloaded, restore_bytes);
    transfer_client.max_bytes = client.max_bytes;

    var staged = std.testing.tmpDir(.{});
    defer staged.cleanup();
    const successor_path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/wal", .{staged.sub_path}, 0);
    defer a.free(successor_path);
    var expected = donor.log.config;
    expected.node = members[2];
    expected.epoch += 1;
    expected.parent = sealed;
    const plan: [32]u8 = @splat(91);
    {
        var wal = try antfly.wal.WAL.open(successor_path.ptr, .{ .backend = .lsm });
        defer wal.abandonAfterCrash();
        var imported = try Log.installCompactedSuccessor(a, &wal, &transfer_client, expected, plan, compaction);
        defer imported.deinit();
        try std.testing.expectError(error.SnapshotRequired, imported.readUpperBound());
    }
    var successor_wal = try antfly.wal.WAL.open(successor_path.ptr, .{ .backend = .lsm });
    defer successor_wal.close();
    try std.testing.expectError(error.ReplicaManifestMismatch, Log.recover(a, &successor_wal, expected));
    var successor = try Log.recoverCompactedSuccessor(a, &successor_wal, expected, plan, compaction);
    defer successor.deinit();
    try std.testing.expectError(error.SnapshotRequired, successor.readUpperBound());
    app.dir = staged.dir;
    var compacted_empty = try Cursor.openWithResults(io, staged.dir, &successor, app.machine(), .create, observer);
    compacted_empty.deinit();
    try restore(io, staged.dir, &successor, app.machine(), observer, restore_bytes, key, limit, terminal, null);
    var from_archive = try Cursor.openWithResults(io, staged.dir, &successor, app.machine(), .recover, observer);
    defer from_archive.deinit();
    try std.testing.expectEqual(2, try from_archive.appliedIndex(group_id));
    try std.testing.expectError(error.SnapshotRequired, from_archive.confirmCompactedVoting(&successor));
    var replacement: Group = .{ .io = io, .alloc = a, .log = &successor, .config = donor.config, .transport = router.executor() };
    const original = (try replacement.committedRequest(a, 1)) orelse return error.MissingApplicationResult;
    try std.testing.expectEqual(Log.digest(1, admitted), original.value);
    try std.testing.expectError(error.SnapshotRequired, successor.fetch(a, original.value));
    try original.requireFingerprint(fingerprint);
    try std.testing.expectError(error.RequestConflict, original.requireFingerprint(identity.digest("changed client request")));
    const result = try replacement.commandResultByDigest(original.index, original.value, &from_archive);
    _ = try result.requireSuccess();
    const rejected_retry = (try replacement.committedRequest(a, 2)) orelse return error.MissingApplicationResult;
    try std.testing.expectEqual(null, rejected_retry.fingerprint);
    try std.testing.expectError(error.RequestConflict, rejected_retry.requireFingerprint(fingerprint));
    const rejected_result = try replacement.commandResultByDigest(rejected_retry.index, rejected_retry.value, &from_archive);
    try std.testing.expectError(error.IntentConflict, rejected_result.requireSuccess());
    try std.testing.expect(try successor.applyOne(a, &from_archive));
    try std.testing.expectEqual(3, try from_archive.appliedIndex(group_id));
    try std.testing.expect(try successor.applyOne(a, &from_archive));
    try from_archive.confirmCompactedVoting(&successor);
    try std.testing.expectEqual(terminal, try successor.readUpperBound());
    const new_value = Log.digest(90, "newly admitted");
    try successor.catchUp(members[0], try successor.slot(terminal + 1), new_value, 90, "newly admitted");
    try std.testing.expectEqual(@as(?u64, terminal + 1), try successor.receipt(90, new_value));

    try staged.dir.writeFile(io, .{ .sub_path = Group.compaction_snapshot_name, .data = restore_bytes });
    replacement.handoff_application = &from_archive;
    const successor_route = try router.mount(&replacement);
    defer successor_route.unmount() catch unreachable;
    var inherited = transfer_client;
    inherited.epoch = expected.epoch;
    inherited.history_epoch = donor.log.config.epoch;
    inherited.donor = expected.node;
    inherited.receiver = members[1];
    inherited.key = expected.inheritedHistoryKey(key, inherited.receiver);
    const inherited_cut = try inherited.handoffInfo(a);
    try std.testing.expectEqual(terminal, inherited_cut.anchor.index);
    try std.testing.expectEqual(compaction.snapshot.index, inherited_cut.compacted_through);
    const metadata = try inherited.compactedHistoryEntry(a, 1);
    defer metadata.deinit(a);
    try std.testing.expectEqual(fingerprint, metadata.payload.compacted.fingerprint);
    try std.testing.expectError(error.HandoffUnavailable, inherited.compactedHistoryEntry(a, terminal + 1));
    try std.testing.expectError(error.HandoffUnavailable, inherited.applicationSnapshot(a, terminal + 1));

    const inherited_file = try staged.dir.createFile(io, "inherited-snapshot", .{ .read = true });
    defer inherited_file.close(io);
    try std.testing.expect(try inherited.downloadApplicationSnapshot(a, io, inherited_file, terminal));
    const inherited_bytes = try staged.dir.readFileAlloc(io, "inherited-snapshot", a, .limited(limit));
    defer a.free(inherited_bytes);
    try std.testing.expectEqualSlices(u8, restore_bytes, inherited_bytes);
    inherited.receiver = 99;
    inherited.key = expected.inheritedHistoryKey(key, inherited.receiver);
    try std.testing.expectError(error.HandoffUnavailable, inherited.downloadApplicationSnapshot(a, io, inherited_file, terminal));
    const after_denial = try staged.dir.readFileAlloc(io, "inherited-snapshot", a, .limited(limit));
    defer a.free(after_denial);
    try std.testing.expectEqualSlices(u8, inherited_bytes, after_denial);
}
