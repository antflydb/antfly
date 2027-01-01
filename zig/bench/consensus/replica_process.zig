// SPDX-License-Identifier: Apache-2.0

//! Crash-test child. Peer traffic uses Antfly HTTP. Only its parent process
//! can issue client requests and arm the deterministic SIGKILL boundaries.
const std = @import("std");
const antfly = @import("antfly");
const qp = @import("quepaxa");
const transport = antfly.raft.transport;
const txn = antfly.public_api.distributed_txn;
const auth = antfly.public_api.internal_service_auth;
const doc = @import("document_process.zig");
const sm = antfly.raft.state_machine;
const voter_count = @import("quepaxa_process_options").voter_count;
const members = voterIds(11);
const successor = voterIds(21);

fn voterIds(first: u64) [voter_count]u64 {
    var ids: [voter_count]u64 = undefined;
    for (&ids, 0..) |*id, index| id.* = first + index;
    return ids;
}
const a = std.heap.c_allocator;

const Mode = enum {
    create,
    recover,
    @"follow-create",
    @"follow-recover",
    @"raft-install",
    @"raft-recover",
    @"ordered-create",
    @"ordered-recover",
    join,
    @"successor-recover",
    @"bound-metadata-create",
    @"bound-metadata-recover",
    @"metadata-create",
    @"metadata-recover",
    @"table-create",
    @"table-recover",
    @"document-create",
    @"document-recover",
    @"document-join",
    @"document-join-retained",
    @"document-successor-recover",

    fn documents(self: Mode) bool {
        return switch (self) {
            .@"table-create", .@"table-recover", .@"document-create", .@"document-recover", .@"document-join", .@"document-join-retained", .@"document-successor-recover" => true,
            else => false,
        };
    }
};

const Cut = enum(u8) { none, genesis_claim, genesis_manifest, genesis_checkpoint, genesis_ready, raft_manifest, raft_image, vote, decision, lose_decision_reply, lose_apply_reply, hide_apply_receipt, projection, document, cancel_read_at_document, retry_document, applied, inherited, activation };
const Fault = struct {
    io: std.Io,
    armed: std.atomic.Value(Cut) = .init(.none),
    stopped: std.Io.Event = .unset,
    // Arm only during a routed process-test command, after the previous
    // prefix has applied. Pause at payload custody before voting.
    documents: ?*doc.Documents = null,
    request_canceled: std.atomic.Value(bool) = .init(false),
    routed_input: std.atomic.Value(?*std.Io.Reader) = .init(null),

    fn checkWriteAdmission(ptr: *const anyopaque) anyerror!void {
        const self: *const Fault = @ptrCast(@alignCast(ptr));
        // A revocable admission callback can return a normally retryable
        // error even if this invocation has already started voting.
        if (self.request_canceled.load(.acquire)) return error.PreDispatchDecisionAdmissionUnavailable;
    }

    fn documentBoundary(ptr: *anyopaque, cut: doc.Cut) !void {
        const self: *Fault = @ptrCast(@alignCast(ptr));
        if (cut == .document and self.armed.cmpxchgStrong(.cancel_read_at_document, .none, .acq_rel, .acquire) == null) {
            // Cancel the waiting lookup between the native mutation and the
            // durable checkpoint. The local apply must finish this entry.
            self.request_canceled.store(true, .release);
            try self.io.sleep(.fromMilliseconds(120), .awake);
        }
        if (cut == .document and self.armed.cmpxchgStrong(.retry_document, .none, .acq_rel, .acquire) == null)
            return error.RaftApplyWriterUnavailable;
        try self.visit(switch (cut) {
            .projection => .projection,
            .document => .document,
        });
    }

    fn nativeFirstBoundary(ptr: *anyopaque, phase: antfly.data.runtime.RaftTableApplyStateMachine.QuePaxaResults.NativeFirst.Phase) !void {
        try documentBoundary(ptr, switch (phase) {
            .native_applied => .document,
            .projection_applied => .projection,
        });
    }

    fn visit(self: *Fault, point: Cut) !void {
        if (point == .none or self.armed.load(.acquire) != point) return;
        try std.Io.File.stdout().writeStreamingAll(self.io, switch (point) {
            .genesis_claim => "cut genesis_claim\n",
            .genesis_manifest => "cut genesis_manifest\n",
            .genesis_checkpoint => "cut genesis_checkpoint\n",
            .genesis_ready => "cut genesis_ready\n",
            .raft_manifest => "cut raft_manifest\n",
            .raft_image => "cut raft_image\n",
            .vote => "cut vote\n",
            .decision => "cut decision\n",
            .projection => "cut projection\n",
            .document => "cut document\n",
            .applied => "cut applied\n",
            .inherited => "cut inherited\n",
            .activation => "cut activation\n",
            .none, .cancel_read_at_document, .retry_document, .lose_decision_reply, .lose_apply_reply, .hide_apply_receipt => unreachable,
        });
        self.stopped.waitUncancelable(self.io);
    }
};

// Stop at selected durable frames before returning control to the protocol.
const CrashWal = struct {
    inner: antfly.wal.WAL,
    fault: *Fault,
    synced_manifest_pending: bool = false,
    synced_triples: std.atomic.Value(u64) = .init(0),

    pub fn appendAt(self: *CrashWal, lsn: u64, data: []const u8) !u64 {
        const index = try self.inner.appendAt(lsn, data);
        self.synced_manifest_pending = std.mem.startsWith(u8, data, "QPL4");
        return index;
    }
    pub fn appendSynced(self: *CrashWal, data: []const u8) !u64 {
        const lsn = try self.inner.appendSynced(data);
        try self.afterSynced(data);
        return lsn;
    }

    pub fn appendSyncedPair(self: *CrashWal, first: []const u8, second: []const u8) !u64 {
        const lsn = try self.inner.appendSyncedPair(first, second);
        try self.afterSynced(first);
        try self.afterSynced(second);
        return lsn;
    }

    pub fn appendSyncedTriple(self: *CrashWal, first: []const u8, second: []const u8, third: []const u8) !u64 {
        const lsn = try self.inner.appendSyncedTriple(first, second, third);
        _ = self.synced_triples.fetchAdd(1, .monotonic);
        try self.afterSynced(first);
        try self.afterSynced(second);
        try self.afterSynced(third);
        return lsn;
    }

    fn afterSynced(self: *CrashWal, data: []const u8) !void {
        if (std.mem.startsWith(u8, data, "QPB1") or std.mem.startsWith(u8, data, "QPB2") or
            std.mem.startsWith(u8, data, "QPB3"))
        {
            if (self.fault.routed_input.swap(null, .acq_rel)) |input| {
                try std.Io.File.stdout().writeStreamingAll(self.fault.io, "cut routed payload\n");
                const resume_word = try input.takeDelimiter('\n') orelse return error.EndOfStream;
                if (std.mem.eql(u8, resume_word, "replace-catalog")) {
                    self.fault.documents.?.catalog_replaced.store(true, .release);
                } else if (std.mem.eql(u8, resume_word, "cancel")) {
                    self.fault.request_canceled.store(true, .release);
                } else if (!std.mem.eql(u8, resume_word, "continue")) return error.InvalidCommand;
            }
        }
        const cut: Cut = if (std.mem.startsWith(u8, data, "QPH1")) .inherited else if (std.mem.eql(u8, data, "QPA1")) .activation else if (std.mem.startsWith(u8, data, "QPD1")) .decision else if (data.len > 5 and std.mem.startsWith(u8, data, "QPX1") and data[5] == 2) .vote else .none;
        // The slot is already durable. Fail the append response between the
        // decision sync and publication of the in-memory receipt.
        if (cut == .decision and self.fault.armed.cmpxchgStrong(.lose_decision_reply, .none, .acq_rel, .acquire) == null)
            return error.InjectedDecisionFailure;
        try self.fault.visit(cut);
    }
    pub fn sync(self: *CrashWal, force: bool) !void {
        try self.inner.sync(force);
        if (self.synced_manifest_pending) {
            self.synced_manifest_pending = false;
            try self.fault.visit(.raft_manifest);
        }
    }
    pub fn lastLsn(self: *CrashWal) u64 {
        return self.inner.lastLsn();
    }
    pub fn readAt(self: *CrashWal, allocator: std.mem.Allocator, lsn: u64) !?antfly.wal.WalEntry {
        return self.inner.readAt(allocator, lsn);
    }
};

const Log = qp.ReplicaLog(voter_count, CrashWal);
const Peer = antfly.quepaxa.Peer(Log);
const Sink = struct {
    machine: antfly.quepaxa.Apply,
    checkpoint: ?*antfly.quepaxa.CheckpointedApply = null,
    fault: *Fault,
    calls: usize = 0,
    // Both the apply callback and result lookup hold the peer mutex.
    interrupted: ?struct { index: u64, value: u256, hide: bool } = null,

    pub fn appliedIndex(self: *Sink, id: u64) !u64 {
        if (self.checkpoint) |cp| return cp.appliedIndex(id);
        return self.machine.appliedIndex(id);
    }

    pub fn isApplyRetryable(self: *Sink, err: anyerror) bool {
        const cp = self.checkpoint orelse return false;
        return cp.isApplyRetryable(err);
    }

    pub fn supportsCommandResults(self: *Sink) bool {
        return if (self.checkpoint) |cp| cp.supportsCommandResults() else false;
    }

    pub fn nativeFirstApplication(self: *Sink) ?u64 {
        return if (self.checkpoint) |cp| cp.nativeFirstApplication() else null;
    }

    pub fn commandResult(self: *Sink, id: u64, index: u64, value: u256, hash: [32]u8) !antfly.common.replicated_write.CommandResult {
        const checkpoint = self.checkpoint orelse return error.ApplicationResultsUnavailable;
        const result = try checkpoint.commandResult(id, index, value, hash);
        if (self.interrupted) |pending| {
            if (index != pending.index or value != pending.value) return error.WrongApplicationResult;
            try std.Io.File.stdout().writeStreamingAll(self.fault.io, "probe matched receipt\n");
            if (pending.hide) return error.ApplicationResultPending;
            self.interrupted = null;
        }
        return result;
    }

    pub fn checkResult(self: *Sink, id: u64, index: u64, value: u256, hash: [32]u8) !void {
        const checkpoint = self.checkpoint orelse return error.ApplicationResultsUnavailable;
        try checkpoint.checkResult(id, index, value, hash);
    }

    pub fn applyEntry(self: *Sink, entry: Log.Entry) !void {
        if (self.checkpoint) |cp| try cp.applyEntry(entry) else try self.machine.applyEntry(entry);
        self.calls += 1;
        // Lose the response *after* the real projection, result and cursor
        // have been published. The caller must still prove its exact write.
        const point = self.fault.armed.load(.acquire);
        if ((point == .lose_apply_reply or point == .hide_apply_receipt) and
            self.fault.armed.cmpxchgStrong(point, .none, .acq_rel, .acquire) == null)
        {
            if (entry.request_class != .slot_bound or self.interrupted != null) return error.UnexpectedInterruptedCommand;
            self.interrupted = .{ .index = entry.slot.index, .value = entry.value, .hide = point == .hide_apply_receipt };
            try std.Io.File.stdout().writeStreamingAll(self.fault.io, "cut applied reply\n");
            return error.InjectedApplyReplyFailure;
        }
        try self.fault.visit(.applied);
    }
};

fn cursor(raw: *anyopaque, id: u64) !u64 {
    const store: *antfly.data.ApplyStore = @ptrCast(@alignCast(raw));
    return if (try store.latestBatch(id)) |batch| batch.commit_index else 0;
}

const Control = struct {
    documents: ?*doc.Documents = null,
    table_source: ?*antfly.public_api.ProvisionedTableWriteSource = null,
    table_reads: ?*antfly.public_api.ProvisionedTableReadSource = null,
    captured: ?antfly.metadata_api.CatalogRouteFence = null,
    peer: *Peer,
    sink: *Sink,
    store: *antfly.data.ApplyStore,
    rng: std.Random.DefaultPrng,
    service_key: []const u8,

    const DocumentRead = struct {
        documents: *doc.Documents,
        control: *Control,
        index: u64 = 0,
        raw: u64 = 0,
        value: ?[]u8 = null,
        version: ?u64 = null,

        pub fn open(self: *@This(), index: u64) !void {
            self.index = index;
            self.raw = try cursor(self.control.store, self.control.peer.log.config.group);
            self.value = try self.documents.row();
            if (self.control.table_source != null) self.version = try self.documents.documentVersion();
        }
    };

    // Static placement is test-owned. The hosted participant worker performs
    // route selection, signing, serialization and HTTP outcome classification.
    const RecoveryRoute = struct {
        group: u64,
        selected: bool,
        colocated: bool,
        endpoint: ?[]const u8,
        transport: transport.http_common.RequestExecutor,
        input: *std.Io.Reader,
        out: *std.Io.Writer,

        fn owns(ptr: *anyopaque, group: u64) bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.selected and self.group == group;
        }
        fn node(ptr: *anyopaque) u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.group;
        }
        fn localStatus(ptr: *anyopaque, group: u64) antfly.raft.HostedReplicaStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return if (node(ptr) == group or (self.colocated and group == 163)) .active else .absent;
        }
        fn preferred(ptr: *anyopaque, group: u64, _: antfly.public_api.table_router.RouteBudget) ?u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.colocated and group == 163) return self.group;
            return if (group == 162 or group == 163) group else null;
        }
        fn base(ptr: *anyopaque, alloc: std.mem.Allocator, dest: u64, _: antfly.public_api.table_router.RouteBudget) !?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (dest == self.group and !self.colocated) return null;
            return if (self.endpoint) |uri| try alloc.dupe(u8, uri) else null;
        }
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: transport.HttpRequest) !transport.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var response = try self.transport.execute(alloc, req);
            errdefer response.deinit(alloc);
            if (response.status == 200) {
                try self.out.writeAll("participant applied\n");
                try self.out.flush();
                const resume_word = try self.input.takeDelimiter('\n') orelse return error.EndOfStream;
                if (!std.mem.eql(u8, resume_word, "continue")) return error.DeliveryUnconfirmed;
            }
            return response;
        }
    };

    pub fn writeNativeBatch(self: *Control, table: []const u8, body: []const u8) !void {
        const source = self.table_source orelse return error.MissingTableMount;
        var parsed = try doc.parseBatch(body);
        defer parsed.deinit(a);
        var req = antfly.db.types.fromPublicMutation(parsed.req);
        req.source_producer = .ordinary;
        _ = (try source.source().batch(a, table, req)) orelse return error.TableNotFound;
    }

    fn command(self: *Control, line: []const u8, input: *std.Io.Reader, out: *std.Io.Writer) !void {
        var args = std.mem.tokenizeScalar(u8, line, ' ');
        const op = args.next() orelse return error.MissingCommand;
        const group = self.peer.log.config.group;
        if (std.mem.eql(u8, op, "batch-stream")) {
            const table = args.next() orelse return error.MissingTable;
            const clients = try std.fmt.parseInt(usize, args.next() orelse return error.InvalidCommand, 10);
            const count = try std.fmt.parseInt(usize, args.next() orelse return error.InvalidCommand, 10);
            return doc.runBatchStream(self.peer.io, self, table, clients, count, input, out);
        }
        if (std.mem.eql(u8, op, "lookup")) {
            const reads = self.table_reads orelse return error.MissingTableMount;
            const consistency = std.meta.stringToEnum(antfly.raft.ReadConsistency, args.next() orelse return error.InvalidCommand) orelse return error.InvalidCommand;
            const key = args.next() orelse return error.InvalidCommand;
            var opts: antfly.db.types.LookupOptions = .{};
            self.sink.fault.request_canceled.store(false, .release);
            opts.cancellation = .fromAtomic(&self.sink.fault.request_canceled);
            if (args.next()) |ms| opts.execution_deadline_ns = opts.executionNowNs() +| try std.fmt.parseInt(u32, ms, 10) * @as(u64, std.time.ns_per_ms);
            var row = (try reads.source().lookup(a, "docs", key, opts, consistency)) orelse return out.writeAll("null\n");
            defer row.deinit(a);
            return out.print("{s}\n", .{row.json});
        }
        if (std.mem.eql(u8, op, "raw-row")) {
            const key = args.next() orelse return error.InvalidCommand;
            const rows = try self.store.groupState(a, group);
            defer {
                for (rows) |row| {
                    a.free(row.key);
                    a.free(row.value);
                }
                a.free(rows);
            }
            for (rows) |row| if (std.mem.eql(u8, row.key, key)) return out.print("{s}\n", .{row.value});
            return out.writeAll("null\n");
        }
        if (std.mem.eql(u8, op, "scan-range")) {
            const reads = self.table_reads orelse return error.MissingTableMount;
            const consistency = std.meta.stringToEnum(antfly.raft.ReadConsistency, args.next() orelse return error.InvalidCommand) orelse return error.InvalidCommand;
            const from = args.next() orelse return error.InvalidCommand;
            const to = args.next() orelse return error.InvalidCommand;
            var rows = (try reads.source().scan(a, "docs", from, to, .{ .include_documents = true }, consistency)) orelse return error.TableNotFound;
            defer rows.deinit(a);
            try std.json.Stringify.value(@as([]const u8, rows.ndjson), .{}, out);
            return out.writeByte('\n');
        }
        if (std.mem.eql(u8, op, "capture-route")) {
            const source = self.table_source orelse return error.MissingTableMount;
            const table = args.next() orelse return error.MissingTable;
            var routing = (try antfly.public_api.table_catalog.authoritativeTableRoutingSnapshot(a, source.catalog, table, null)) orelse return error.TableNotFound;
            defer routing.deinit(a);
            self.captured = routing.fenceForRoute(routing.resolveRouteForKey(args.rest()) orelse return error.UnknownGroup);
            return out.writeAll("captured\n");
        }
        const timed_batch = std.mem.eql(u8, op, "batch-timed") or std.mem.eql(u8, op, "batch-timed-race");
        if (timed_batch or std.mem.eql(u8, op, "batch") or std.mem.eql(u8, op, "batch-captured") or std.mem.eql(u8, op, "batch-race")) {
            const source = self.table_source orelse return error.MissingTableMount;
            const timeout_ms = if (timed_batch) try std.fmt.parseInt(u32, args.next() orelse return error.InvalidCommand, 10) else 0;
            // The WAL cut consumes a later line from the same input reader.
            const table = try a.dupe(u8, args.next() orelse return error.MissingTable);
            defer a.free(table);
            const body = try a.dupe(u8, args.rest());
            defer a.free(body);
            const race = std.mem.eql(u8, op, "batch-race") or std.mem.eql(u8, op, "batch-timed-race");
            if (race) self.sink.fault.routed_input.store(input, .release);
            defer if (race) self.sink.fault.routed_input.store(null, .release);
            if (std.mem.eql(u8, op, "batch")) {
                try self.writeNativeBatch(table, body);
                return out.writeAll("ok\n");
            }
            var parsed = try doc.parseBatch(body);
            defer parsed.deinit(a);
            var req = antfly.db.types.fromPublicMutation(parsed.req);
            req.source_producer = .ordinary;
            var fence = self.captured orelse return error.MissingRoute;
            if (timed_batch) {
                fence.admission_deadline_ns = source.catalog.budget(null).nowNs() +| @as(u64, timeout_ms) * std.time.ns_per_ms;
                fence.admission_deadline_io = source.catalog.io;
            }
            if (timed_batch and race) {
                self.sink.fault.request_canceled.store(false, .release);
                fence.admission_cancellation = .{ .ptr = self.sink.fault, .check_fn = Fault.checkWriteAdmission };
            }
            try source.replicated_batcher.?.batchGroupRoutedWithCancellation(a, fence, table, req, .none);
            return out.writeAll("ok\n");
        }
        if (std.mem.eql(u8, op, "recover")) {
            const docs = self.documents orelse return error.MissingDocuments;
            const selected = try std.fmt.parseInt(u1, args.next() orelse return error.MissingOwner, 10);
            const now = try std.fmt.parseInt(u64, args.next() orelse return error.MissingTime, 10);
            const limit = try std.fmt.parseInt(usize, args.next() orelse return error.MissingLimit, 10);
            const after_arg = args.next() orelse "-";
            const after = if (std.mem.eql(u8, after_arg, "-")) null else try txn.parseTxnIdHex(after_arg);
            // The post-delivery pause advances the control reader before a page finishes.
            const endpoint = if (args.next()) |uri| try a.dupe(u8, uri) else null;
            defer if (endpoint) |uri| a.free(uri);
            const colocated = if (args.next()) |mode| std.mem.eql(u8, mode, "colocated") else false;
            var route = RecoveryRoute{ .colocated = colocated, .selected = selected == 1, .group = group, .endpoint = endpoint, .transport = self.peer.transport, .input = input, .out = out };
            var worker = txn.HostedParticipantWorker.init(docs.delegate.write_source.catalog, .{ .ptr = &route, .vtable = &.{ .local_node_id = RecoveryRoute.node, .local_status = RecoveryRoute.localStatus, .group_leader_node_id = RecoveryRoute.preferred, .node_base_uri = RecoveryRoute.base } }, docs.delegate.write_source.source(), .{ .ptr = &route, .vtable = &.{ .execute = RecoveryRoute.execute } });
            worker.recovery_deadline_ns = worker.executor.monotonicNs() +| 10 * std.time.ns_per_s;
            _ = worker.withInternalServiceAuth(self.service_key, "quepaxa-test");
            const result = try antfly.data.quepaxa_recovery.runPage(a, self.peer, self.sink, &docs.delegate.write_source, docs.table, .{
                .ownership = .{ .ptr = &route, .vtable = &.{ .is_local_leader = RecoveryRoute.owns } },
                .participants = &worker,
            }, self.rng.random(), .{ .now_ns = now, .limit = limit, .after = after });
            const next = if (result.next_scan_after) |id| antfly.public_api.distributed_txn.encodeTxnIdHex(id) else null;
            try std.json.Stringify.value(.{ .scanned = result.recovery.scanned_records, .successes = result.notification_successes, .failures = result.notification_failures, .record_failures = result.record_failures, .after = if (next) |*hex| @as([]const u8, hex) else null }, .{}, out);
            return out.writeByte('\n');
        }
        if (std.mem.eql(u8, op, "txn")) {
            const Capture = struct {
                documents: *doc.Documents,
                id: [16]u8,
                json: ?[]u8 = null,
                pub fn open(ctx: *@This(), _: u64) !void {
                    ctx.json = try ctx.documents.transaction(ctx.id);
                }
            };
            var capture = Capture{ .documents = self.documents orelse return error.MissingDocuments, .id = undefined };
            if (args.rest().len != 32) return error.InvalidTransactionId;
            _ = try std.fmt.hexToBytes(&capture.id, args.rest());
            defer if (capture.json) |bytes| a.free(bytes);
            _ = try self.peer.readSnapshot(self.sink, self.rng.random(), 128, 128, &capture);
            return out.print("{s}\n", .{capture.json.?});
        }
        if (std.mem.eql(u8, op, "arm")) {
            const point = std.meta.stringToEnum(Cut, args.rest()) orelse return error.UnknownCut;
            self.sink.fault.armed.store(point, .release);
            return out.writeAll("armed\n");
        }
        if (std.mem.eql(u8, op, "write") or std.mem.eql(u8, op, "commit") or std.mem.eql(u8, op, "propose") or std.mem.eql(u8, op, "result")) {
            const id = try std.fmt.parseInt(u128, args.next() orelse return error.MissingRequest, 10);
            const budget = if (std.mem.eql(u8, op, "write") or std.mem.eql(u8, op, "result")) try std.fmt.parseInt(usize, args.next() orelse return error.MissingBudget, 10) else 0;
            var mount = Peer.Writer(Sink){ .peer = self.peer, .sink = self.sink, .max_rounds = 128, .max_entries = budget };
            const writer = antfly.common.replicated_write.GroupWriter.bind(&mount);
            const proposal: antfly.common.replicated_write.Command = .{ .request_id = id, .bytes = args.rest() };
            const index = if (std.mem.eql(u8, op, "commit"))
                (try writer.write(.committed, proposal)).committed_index
            else if (std.mem.eql(u8, op, "propose"))
                (try writer.write(.accepted, proposal)).accepted_index
            else if (self.documents != null or std.mem.eql(u8, op, "result"))
                try (try writer.write(.result, proposal)).requireSuccess()
            else
                (try writer.write(.applied, proposal)).applied_index;
            return out.print("ok {d}\n", .{index});
        }
        if (std.mem.eql(u8, op, "seal")) {
            const cut = try self.peer.reconfigure(&successor, self.rng.random(), 128);
            return out.print("ok {d}\n", .{cut});
        }
        const read = std.mem.eql(u8, op, "read");
        if (!read and !std.mem.eql(u8, op, "inspect")) return error.UnknownCommand;
        if (self.documents) |documents| {
            var capture = DocumentRead{ .documents = documents, .control = self };
            defer if (capture.value) |bytes| a.free(bytes);
            if (read) {
                _ = try self.peer.readSnapshot(self.sink, self.rng.random(), 128, 128, &capture);
            } else try capture.open(try self.sink.appliedIndex(group));
            const state = .{ .cursor = capture.index, .raw = capture.raw, .document = capture.value, .version = capture.version, .applications = self.sink.calls };
            try std.json.Stringify.value(state, .{}, out);
            return out.writeByte('\n');
        }
        if (read) _ = try self.peer.readBarrier(self.sink, self.rng.random(), 128, 128);
        try self.peer.mutex.lock(self.peer.io);
        defer self.peer.mutex.unlock(self.peer.io);
        const rows = try self.store.groupState(a, group);
        defer {
            for (rows) |row| {
                a.free(row.key);
                a.free(row.value);
            }
            a.free(rows);
        }
        const state = .{ .cursor = try self.sink.appliedIndex(group), .applications = self.sink.calls, .rows = rows };
        try std.json.Stringify.value(state, .{}, out);
        try out.writeByte('\n');
    }
};

// Expose the standard internal resolution RPC alongside consensus traffic.
// The fixture mounts only this route and enters the production typed resolver.
const ParticipantIngress = struct {
    peer_routes: transport.http_common.RequestExecutor,
    peer: *Peer,
    sink: *Sink,
    table: ?[]const u8,
    source: ?*antfly.public_api.ProvisionedTableWriteSource,
    service_key: []const u8,

    fn concurrent(_: *const anyopaque) bool {
        return true;
    }
    fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: transport.HttpRequest) !transport.HttpResponse {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const path = antfly.public_api.http_routes.Routes.matchGroupTxnResolve(req.uri) orelse return self.peer_routes.execute(alloc, req);
        const source = self.source orelse return .{ .status = 404 };
        if (req.method != .POST) return .{ .status = 405 };
        const token = req.header(auth.header_name) orelse return .{ .status = 403 };
        const now = std.Io.Clock.real.now(self.peer.io).nanoseconds;
        auth.verifyToken(alloc, token, .{ .secret = self.service_key, .issuer = "quepaxa-test" }, @intCast(@divFloor(now, std.time.ns_per_s))) catch return .{ .status = 403 };
        if (path.group_id != self.peer.log.config.group or !std.mem.eql(u8, path.table_name, self.table.?)) return .{ .status = 404 };
        const input = txn.parseTxnResolveRequest(alloc, req.body) catch return .{ .status = 400 };
        _ = (txn.resolveGroupLocalWithRequest(source.source(), alloc, path.group_id, path.table_name, input, .none) catch return .{ .status = 503 }) orelse return .{ .status = 404 };
        return .{ .status = 200 };
    }
    fn submit(ptr: *anyopaque, alloc: std.mem.Allocator, group: u64, table: []const u8, req: antfly.db.types.BatchRequest) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (group != self.peer.log.config.group or !std.mem.eql(u8, table, self.table.?)) return error.UnknownGroup;
        const mutation = req.transaction orelse return error.InvalidBatchRequest;
        if (mutation != .resolve or mutation.resolve.status == .pending or req.sync_level != .write) return error.InvalidBatchRequest;
        const bytes = try antfly.data.raft_batch.encode(alloc, table, req);
        defer alloc.free(bytes);
        const id = antfly.data.quepaxa_recovery.recoveryRequestId(group, bytes);
        var mount = Peer.Writer(Sink){ .peer = self.peer, .sink = self.sink, .max_rounds = 128, .max_entries = 128 };
        const writer = antfly.common.replicated_write.GroupWriter.bind(&mount);
        _ = try (try writer.write(.result, .{ .request_id = id, .bytes = bytes })).requireSuccess();
    }
};

fn placementCommand(io: std.Io, args: *std.process.Args.Iterator) !void {
    const placement = antfly.metadata.agent_placement;
    const root = args.next() orelse return error.MissingRoot;
    const role = args.next() orelse return error.MissingMode;
    const metadata_group = try std.fmt.parseInt(u64, args.next() orelse return error.MissingGroup, 10);
    const group = try std.fmt.parseInt(u64, args.next() orelse return error.MissingGroup, 10);
    const id = args.next() orelse return error.MissingIncarnation;
    if (id.len != 32) return error.InvalidIncarnation;
    const mode = std.meta.stringToEnum(placement.Mode, role) orelse if (std.mem.eql(u8, role, "raft")) placement.Mode.recover else return error.InvalidMode;
    const Gate = struct {
        stop: ?placement.Cut,
        in: *std.Io.Reader,
        out: *std.Io.Writer,
        pub fn hit(self: *@This(), cut: placement.Cut) !void {
            if (self.stop != cut) return;
            try self.out.print("cut {s}\n", .{@tagName(cut)});
            try self.out.flush();
            _ = try self.in.takeDelimiter('\n') orelse return error.EndOfStream;
        }
    };
    var input_buffer: [64]u8 = undefined;
    var output_buffer: [256]u8 = undefined;
    var input = std.Io.File.stdin().readerStreaming(io, &input_buffer);
    var output = std.Io.File.stdout().writerStreaming(io, &output_buffer);
    var gate = Gate{ .stop = if (args.next()) |name| std.meta.stringToEnum(placement.Cut, name) orelse return error.InvalidCut else null, .in = &input.interface, .out = &output.interface };
    try gate.out.writeAll("ready\n");
    try gate.out.flush();
    _ = try gate.in.takeDelimiter('\n') orelse return error.EndOfStream;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const paths = placement.Paths{
        .root = try std.fs.path.join(scratch, &.{ root, "replicas" }),
        .catalog = try std.fs.path.join(scratch, &.{ root, "catalog" }),
        .snapshots = try std.fs.path.join(scratch, &.{ root, "snapshots" }),
    };
    if (placement.openObserved(scratch, io, paths, metadata_group, if (std.mem.eql(u8, role, "raft")) null else placement.Scope{ .group = group, .incarnation = id[0..32].* }, mode, &gate)) |_| {
        try gate.out.writeAll("ok\n");
    } else |err| try gate.out.print("error {s}\n", .{@errorName(err)});
    try gate.out.flush();
}

pub fn main(init: std.process.Init) !u8 {
    run(init) catch |err| {
        // Startup refusal tests inspect the error and exit status. Symbolizing
        // an expected error in a debug binary can outlast the process deadline.
        const expected = init.environ_map.get("ANTFLY_TEST_EXPECT_START_ERROR") orelse return err;
        if (!std.mem.eql(u8, expected, @errorName(err))) return err;
        std.debug.print("error: {s}\n", .{@errorName(err)});
        return 1;
    };
    return 0;
}

fn run(init: std.process.Init) !void {
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.skip();
    const first = args.next() orelse return error.MissingNode;
    if (std.mem.eql(u8, first, "placement")) return placementCommand(init.io, &args);
    const node = try std.fmt.parseInt(usize, first, 10);
    if (node >= members.len) return error.UnknownVoter;
    const mode = std.meta.stringToEnum(Mode, args.next() orelse return error.MissingMode) orelse return error.InvalidMode;
    const port = try std.fmt.parseInt(u16, args.next() orelse return error.MissingPort, 10);
    const root = args.next() orelse return error.MissingRoot;
    const group = try std.fmt.parseInt(u64, args.next() orelse return error.MissingGroup, 10);
    const wal_path = try std.fmt.allocPrintSentinel(a, "{s}/wal", .{root}, 0);
    defer a.free(wal_path);
    const apply_path = try std.fmt.allocPrint(a, "{s}/shard", .{root});
    defer a.free(apply_path);
    var fault = Fault{ .io = init.io };
    const peer_timeout_ms = try std.fmt.parseInt(u32, init.environ_map.get("ANTFLY_TEST_PEER_TIMEOUT_MS") orelse "2000", 10);
    var http: transport.StdHttpExecutor = undefined;
    try http.initInPlaceFallible(a, .{ .request_timeout_ms = peer_timeout_ms });
    defer http.deinit();
    const documents_enabled = mode.documents();
    const table_mode = mode == .@"table-create" or mode == .@"table-recover";
    const join = mode == .join or mode == .@"document-join" or mode == .@"document-join-retained";
    const installed = mode == .@"successor-recover" or mode == .@"document-successor-recover";
    const migrated = mode == .@"raft-install" or mode == .@"raft-recover";
    const voters = if (join or installed or migrated) successor else members;
    const bound_metadata = mode == .@"bound-metadata-create" or mode == .@"bound-metadata-recover";
    const metadata_mode = bound_metadata or mode == .@"metadata-create" or mode == .@"metadata-recover";
    const replacement_catalog = if (table_mode or metadata_mode) blk: {
        const identity = args.next() orelse break :blk false;
        if (args.next() != null) return error.InvalidTableBinding;
        if (std.mem.eql(u8, identity, "new-incarnation")) break :blk true;
        fault.armed.store(std.meta.stringToEnum(Cut, identity) orelse return error.UnknownCut, .release);
        break :blk false;
    } else false;
    const table_binding: antfly.data.quepaxa_table.Binding = .{
        .table = if (group == 162) "docs" else "ledger",
        .table_id = if (group == 162) 8 else 9,
        .metadata_group = 1,
        .metadata_incarnation = if (replacement_catalog) "22222222222222222222222222222222".* else doc.fixture_incarnation,
        .native_first = table_mode and std.mem.eql(u8, init.environ_map.get("ANTFLY_TEST_QUEPAXA_NATIVE_FIRST") orelse "", "1"),
    };
    const cfg: Log.Config = .{ .node = voters[node], .group = group, .epoch = if (join or installed) 2 else 1, .members = voters, .incarnation = if (metadata_mode) (if (replacement_catalog) "22222222222222222222222222222222".* else "0123456789abcdef0123456789abcdef".*) else null, .application = if (bound_metadata) antfly.metadata.quepaxa_jobs.bound_application_id else if (metadata_mode) antfly.metadata.quepaxa_jobs.history_application_id else if (table_mode) try table_binding.applicationId() else if (documents_enabled) 0x444f435332 else 0, .ordered_membership = mode != .create and mode != .recover };
    const Genesis = antfly.quepaxa.Genesis(Log);
    var genesis: ?Genesis = if (table_mode or metadata_mode) blk: {
        const parent = try std.Io.Dir.cwd().openDir(init.io, std.fs.path.dirname(root) orelse ".", .{});
        defer parent.close(init.io);
        const action: Genesis.Mode = if (mode == .@"table-create" or mode == .@"metadata-create" or mode == .@"bound-metadata-create") .provision else .recover;
        const name = std.fs.path.basename(root);
        if (metadata_mode) break :blk try MetadataVoter.openDirectory(init.io, parent, name, cfg, action);
        break :blk try Genesis.open(init.io, parent, name, cfg, action);
    } else null;
    defer if (genesis) |*claim| claim.deinit();
    try fault.visit(.genesis_claim);
    var wal = CrashWal{ .inner = try antfly.wal.WAL.open(wal_path.ptr, .{ .backend = .lsm }), .fault = &fault };
    defer wal.inner.close();
    if (metadata_mode) return runMetadata(init.io, root, port, &genesis.?, &wal, &fault, http.executor(), peer_timeout_ms);
    var store = try antfly.data.ApplyStore.init(a, .{ .root_dir = apply_path, .native_source_delegate = documents_enabled });
    defer store.deinit();
    var log = if (genesis) |*claim| try claim.openLog(a, &wal) else if (migrated) blk: {
        const package = try @import("handoff_fixture.zig").read(init.io, a, args.next() orelse return error.MissingPackage);
        defer package.deinit();
        if (package.value.plan.group != group or !std.mem.eql(u64, package.value.plan.target_voters, &voters)) return error.WrongSuccessor;
        const snapshot = try std.Io.Dir.cwd().readFileAlloc(init.io, args.next() orelse return error.MissingSnapshot, a, .limited(64 * 1024 * 1024));
        defer a.free(snapshot);
        var authorized: [32]u8 = undefined;
        _ = try std.fmt.hexToBytes(&authorized, args.next() orelse return error.MissingHandoffAuthorization);
        if (args.next()) |point| fault.armed.store(std.meta.stringToEnum(Cut, point) orelse return error.UnknownCut, .release);
        break :blk try store.openQuePaxaFromRaft(Log, a, &wal, voters[node], package.value.plan, package.value.seals, .{ .plan_digest = authorized, .verification_root = try @import("handoff_fixture.zig").rootKey(init.environ_map) }, snapshot, if (mode == .@"raft-install") .install else .recover);
    } else if (join) blk: {
        const donor = try std.fmt.parseInt(u64, args.next() orelse return error.MissingDonor, 10);
        const uri = args.next() orelse return error.MissingDonor;
        const boundary = std.meta.stringToEnum(Cut, args.next() orelse return error.UnknownCut) orelse return error.UnknownCut;
        fault.armed.store(boundary, .release);
        const parent: Log.Config = .{ .node = donor, .group = group, .epoch = 1, .members = members, .application = cfg.application, .ordered_membership = true };
        var transfer: Peer.HandoffClient = .{ .group = group, .epoch = 1, .donor = donor, .receiver = cfg.node, .key = parent.handoffKey(@splat(71), cfg.node), .endpoint = uri, .transport = http.executor(), .max_bytes = 1 << 20, .timeout_ms = 2000 };
        break :blk try Log.installSuccessor(a, &wal, &transfer, cfg.node, successor);
    } else if (installed) try Log.recoverInstalled(a, &wal, cfg) else switch (mode) {
        .create, .@"follow-create", .@"ordered-create", .@"document-create" => try Log.create(a, &wal, cfg),
        else => try Log.recover(a, &wal, cfg),
    };
    defer log.deinit();
    try fault.visit(.genesis_manifest);
    if (migrated) try fault.visit(.raft_image);
    var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = store.snapshotBuilder() };
    var sink = Sink{ .machine = .{ .machine = machine.stateMachine(), .cursor_ctx = &store, .read_cursor = cursor }, .fault = &fault };
    var documents: doc.Documents = undefined;
    var checkpoint: antfly.quepaxa.CheckpointedApply = undefined;
    var app_dir: std.Io.Dir = undefined;
    if (documents_enabled) {
        app_dir = try std.Io.Dir.cwd().openDir(init.io, root, .{});
        errdefer app_dir.close(init.io);
        try documents.init(root, group, table_mode, &store, &fault, Fault.documentBoundary);
        if (table_binding.native_first) documents.outcomes.native_first = .{
            .application = cfg.application,
            .table_name = table_binding.table,
            .boundary = .{ .ptr = &fault, .visit = Fault.nativeFirstBoundary },
        };
        fault.documents = &documents;
        errdefer documents.deinit();
        machine.delegate = documents.machine();
        checkpoint = if (genesis) |*claim|
            try claim.openApplication(&log, machine.stateMachine(), documents.outcomes.observer())
        else
            try antfly.quepaxa.CheckpointedApply.openWithResults(init.io, app_dir, &log, machine.stateMachine(), if (mode == .@"document-create" or mode == .@"document-join") .create else .recover, documents.outcomes.observer());
        errdefer checkpoint.deinit();
        if (genesis) |*claim| {
            try fault.visit(.genesis_checkpoint);
            try claim.finish(&log, &checkpoint);
            try fault.visit(.genesis_ready);
        }
        sink.checkpoint = &checkpoint;
    }
    defer if (documents_enabled) {
        checkpoint.deinit();
        documents.deinit();
        app_dir.close(init.io);
    };
    var view = antfly.raft.MetadataView.init(a);
    defer view.deinit();
    var peer = Peer{
        .io = init.io,
        .alloc = a,
        .log = &log,
        .transport = http.executor(),
        .config = .{ .key = @splat(71), .peer_resolver = view.peerResolver(), .max_frame_bytes = 1 << 20, .request_timeout_ms = peer_timeout_ms },
    };
    const Router = antfly.quepaxa.Router(qp.wire);
    var router = Router{ .alloc = a, .io = init.io };
    defer router.deinit();
    const peer_route = if (table_mode) null else try router.mount(&peer);
    defer if (peer_route) |reg| reg.unmount() catch unreachable;
    const service_key = init.environ_map.get("ANTFLY_TEST_RECOVERY_KEY") orelse return error.MissingServiceKey;
    var recipient: antfly.public_api.ProvisionedTableWriteSource = undefined;
    var ingress = ParticipantIngress{ .peer_routes = router.executor(), .peer = &peer, .sink = &sink, .table = if (documents_enabled) documents.table else null, .source = if (documents_enabled) &recipient else null, .service_key = service_key };
    var table_reads: antfly.public_api.ProvisionedTableReadSource = undefined;
    const TableHost = antfly.data.quepaxa_table.TableHost;
    var table_host = TableHost{ .alloc = a, .io = init.io, .node = cfg.node, .metadata_group = table_binding.metadata_group, .metadata_incarnation = table_binding.metadata_incarnation };
    defer table_host.deinit();
    var registration: ?TableHost.ReplicaRegistration(Router) = null;
    defer if (registration) |reg| reg.unmount() catch unreachable;
    var mounted: antfly.data.quepaxa_table.Mount(Peer, Sink) = undefined;
    if (documents_enabled) {
        recipient = .initWithBackendRuntime(root, documents.delegate.write_source.catalog, documents.delegate.write_source.backend_runtime);
        if (table_mode) {
            const local_batch = if (init.environ_map.get("ANTFLY_TEST_QUEPAXA_LOCAL_BATCH")) |value|
                try std.fmt.parseInt(usize, value, 10)
            else
                1;
            mounted = .{ .peer = &peer, .sink = &sink, .binding = table_binding, .apply = &documents.delegate, .max_local_batch = local_batch };
            registration = try table_host.mountReplica(&router, &mounted);
            _ = recipient.withReplicatedBatcher(table_host.batcher());
            table_reads = .init(root, recipient.catalog, table_host.readSafetyBarrier());
            table_reads.resident_db = documents.delegate.write_source.residentDbSource();
            table_reads.prepare_for_read = documents.delegate.write_source.readPreparation();
        } else _ = recipient.withReplicatedBatcher(.{ .ptr = &ingress, .vtable = &.{ .batch_group = ParticipantIngress.submit, .batch_group_local = ParticipantIngress.submit } });
    }
    defer if (documents_enabled) recipient.deinit();
    var listener = transport.StdHttpListener.init(a, antfly.raft.httpListenerConfig("127.0.0.1", port), .{ .ptr = &ingress, .vtable = &.{ .execute = ParticipantIngress.execute, .supports_concurrent_requests = ParticipantIngress.concurrent } });
    defer listener.deinit();
    try listener.start();
    var in_buf: [8192]u8 = undefined;
    var out_buf: [8192]u8 = undefined;
    var input = std.Io.File.stdin().readerStreaming(init.io, &in_buf);
    var output = std.Io.File.stdout().writerStreaming(init.io, &out_buf);
    const out = &output.interface;
    try configure(&listener, &view, cfg, &input.interface, out);
    var follower = antfly.quepaxa.Follower(Peer, Sink){ .peer = &peer, .sink = &sink, .idle_ms = 10, .entry_budget = 32 };
    if (migrated or mode == .@"follow-create" or mode == .@"follow-recover") try follower.start();
    defer follower.stop();
    var seed: u64 = undefined;
    try init.io.randomSecure(std.mem.asBytes(&seed));
    var control = Control{ .table_reads = if (table_mode) &table_reads else null, .table_source = if (table_mode) &recipient else null, .service_key = service_key, .documents = if (documents_enabled) &documents else null, .peer = &peer, .sink = &sink, .store = &store, .rng = .init(seed) };
    try out.writeAll("configured\n");
    try out.flush();
    while (try input.interface.takeDelimiter('\n')) |line| {
        try follower.check();
        if (std.mem.eql(u8, line, "wal-pairs")) {
            try out.print("{d}\n", .{wal.inner.statsSnapshot().append_batch_calls});
        } else if (std.mem.eql(u8, line, "wal-triples")) {
            try out.print("{d}\n", .{wal.synced_triples.load(.monotonic)});
        } else {
            control.command(line, &input.interface, out) catch |err| try out.print("error {s}\n", .{@errorName(err)});
        }
        try out.flush();
    }
}

fn configure(listener: *transport.StdHttpListener, view: *antfly.raft.MetadataView, cfg: Log.Config, input: *std.Io.Reader, out: *std.Io.Writer) !void {
    const base = try listener.baseUri(a);
    defer a.free(base);
    try out.print("ready {s}\n", .{base});
    try out.flush();
    const setup = try input.takeDelimiter('\n') orelse return error.MissingEndpoints;
    var endpoints = std.mem.tokenizeScalar(u8, setup, ' ');
    for (cfg.members) |voter| {
        const addr = endpoints.next() orelse return error.MissingEndpoints;
        try view.apply(.{ .peer_route = .{ .upsert = .{ .group_id = cfg.group, .node_id = voter, .endpoints = &.{.{ .protocol = .http, .address = addr }} } } });
    }
    if (endpoints.next() != null) return error.InvalidEndpoints;
}

const MetadataVoter = antfly.metadata.quepaxa_jobs.Voter(Peer);
const MetadataGroup = antfly.metadata.quepaxa_jobs.Group(Peer);
const PublicApi = antfly.public_api.http_server.ApiHttpServer;

fn unavailableMetadataStatus(_: *anyopaque) !antfly.metadata.MetadataStatus {
    return error.ReadUnavailable;
}

fn runMetadata(io: std.Io, root: []const u8, port: u16, genesis: *antfly.quepaxa.Genesis(Log), wal: *CrashWal, fault: *Fault, executor: transport.RequestExecutor, timeout: u32) !void {
    var log = try genesis.openLog(a, wal);
    defer log.deinit();
    try fault.visit(.genesis_manifest);
    const path = try std.fmt.allocPrint(a, "{s}/metadata", .{root});
    defer a.free(path);
    var store = try antfly.metadata.ApplyStore.init(a, .{ .root_dir = path });
    defer store.deinit();
    var view = antfly.raft.MetadataView.init(a);
    defer view.deinit();
    var voter: MetadataVoter = undefined;
    try voter.init(a, genesis, &log, &store, executor, .{ .key = @splat(71), .peer_resolver = view.peerResolver(), .max_frame_bytes = 1 << 20, .request_timeout_ms = timeout });
    try fault.visit(.genesis_checkpoint);
    var router = antfly.quepaxa.Router(qp.wire){ .alloc = a, .io = io };
    defer router.deinit();
    const registration = try voter.mount(genesis, &router);
    defer registration.unmount() catch unreachable;
    var api = PublicApi.init(a, .{ .deployment_mode = .distributed }, .{ .ptr = &voter, .vtable = &.{ .status = unavailableMetadataStatus } }, null, null);
    defer api.deinit();
    if (log.config.application != antfly.metadata.quepaxa_jobs.bound_application_id)
        try api.attachAgentJobGroup(try voter.agentJobGroup());
    try fault.visit(.genesis_ready);
    var listener = transport.StdHttpListener.init(a, antfly.raft.httpListenerConfig("127.0.0.1", port), router.executor());
    defer listener.deinit();
    try listener.start();
    var in_buf: [8192]u8 = undefined;
    var out_buf: [8192]u8 = undefined;
    var input = std.Io.File.stdin().readerStreaming(io, &in_buf);
    var output = std.Io.File.stdout().writerStreaming(io, &out_buf);
    const out = &output.interface;
    try configure(&listener, &view, log.config, &input.interface, out);
    try out.writeAll("configured\n");
    try out.flush();
    while (try input.interface.takeDelimiter('\n')) |line| {
        metadataCommand(&voter.jobs, &api, root, line, out) catch |err| try out.print("error {s}\n", .{@errorName(err)});
        try out.flush();
    }
}

fn metadataCommand(jobs: *MetadataGroup, api: *PublicApi, root: []const u8, line: []const u8, out: *std.Io.Writer) !void {
    const job_id = "rsj_0123456789abcdef0123456789abcdef";
    const key = "documents/agents:research:" ++ job_id;
    var words = std.mem.tokenizeScalar(u8, line, ' ');
    const verb = words.next() orelse return error.InvalidCommand;
    if (std.mem.eql(u8, verb, "learn-source")) {
        const from = try std.fmt.parseInt(usize, words.next() orelse return error.InvalidCommand, 10);
        if (from >= jobs.peer.log.config.members.len) return error.UnknownVoter;
        if (!try jobs.peer.catchUp(from, 1)) return error.MissingAgentSource;
        return out.writeAll("ok\n");
    }
    if (std.mem.eql(u8, verb, "export-source-snapshot") or std.mem.eql(u8, verb, "install-source-snapshot")) {
        const path = try std.fs.path.join(a, &.{ root, "source.snapshot" });
        defer a.free(path);
        if (std.mem.eql(u8, verb, "export-source-snapshot")) {
            const snapshot = try jobs.exportSnapshot(a);
            defer a.free(snapshot);
            try std.Io.Dir.cwd().writeFile(jobs.peer.io, .{ .sub_path = path, .data = snapshot });
        } else {
            const snapshot = try std.Io.Dir.cwd().readFileAlloc(jobs.peer.io, path, a, .limited(1 << 20));
            defer a.free(snapshot);
            try jobs.installSnapshot(snapshot);
        }
        return out.writeAll("ok\n");
    }
    if (std.mem.eql(u8, verb, "bind") or std.mem.eql(u8, verb, "verify")) {
        const source = try std.fmt.parseInt(u64, words.next() orelse return error.InvalidCommand, 10);
        const id = words.next() orelse return error.InvalidCommand;
        if (id.len != 32 or words.next() != null) return error.InvalidCommand;
        const cfg = jobs.peer.log.config;
        const grant: antfly.metadata.quepaxa_jobs.SourceGrant = .{ .metadata_group = source, .metadata_incarnation = id[0..32].*, .agent_group = cfg.group, .agent_incarnation = cfg.incarnation.? };
        if (std.mem.eql(u8, verb, "bind")) try jobs.provisionSource(grant) else try jobs.verifySource(grant);
        return out.writeAll("ok\n");
    }
    if (std.mem.eql(u8, verb, "incarnation")) {
        const id = words.next() orelse return error.InvalidCommand;
        if (id.len != 32) return error.InvalidCommand;
        try jobs.provisionIncarnation(id[0..32].*);
        return out.writeAll("ok\n");
    }
    if (std.mem.eql(u8, verb, "claim")) {
        const prev = try std.fmt.parseInt(u64, words.next() orelse return error.InvalidCommand, 10);
        const owner = try jobs.claim(prev);
        return out.print("owner {d} {d}\n", .{ owner.node, owner.generation });
    }
    if (std.mem.eql(u8, verb, "token")) {
        const bytes = try std.json.Stringify.valueAlloc(a, try jobs.workAuthority().acquire(), .{});
        defer a.free(bytes);
        return out.print("{s}\n", .{bytes});
    }
    if (std.mem.eql(u8, verb, "publish")) {
        var token = try std.json.parseFromSlice(antfly.metadata.job_state.WorkToken, a, words.next() orelse return error.InvalidCommand, .{});
        defer token.deinit();
        const value = words.rest();
        const published = try jobs.workAuthority().publish(token.value, key, null, value);
        return out.writeAll(if (published) "ok\n" else "conflict\n");
    }
    if (std.mem.eql(u8, verb, "driver")) return out.writeAll(if (api.agentJobDriverPermitted()) "owner\n" else "follower\n");
    if (std.mem.eql(u8, verb, "begin")) {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const pass = try api.research_job_store.begin(arena.allocator(), job_id, "alice", std.time.ms_per_day) orelse return error.JobNotFound;
        if (pass != .started) return error.JobNotStarted;
        const bytes = try std.json.Stringify.valueAlloc(arena.allocator(), pass.started, .{});
        return out.print("{s}\n", .{bytes});
    }
    if (std.mem.eql(u8, verb, "finish")) {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const record = try std.json.parseFromSliceLeaky(antfly.public_api.research_jobs.Record, arena.allocator(), words.rest(), .{});
        const result = try api.research_job_store.finish(arena.allocator(), record, .{ .state = .succeeded, .phase = "done", .request = record.request, .result = "{}" });
        return out.print("{s}\n", .{@tagName(result.state)});
    }
    const queued = std.mem.eql(u8, verb, "queued-record");
    if (queued or std.mem.eql(u8, verb, "poll")) {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const alloc = arena.allocator();
        const principal = words.next() orelse return error.InvalidCommand;
        const instance = try std.fmt.parseInt(u8, words.next() orelse "1", 10);
        const identity: antfly.public_api.http_server.AuthenticatedIdentity = .{
            .username = try alloc.dupe(u8, principal),
            .user_instance_id = @splat(instance),
        };
        if (queued) {
            // Bind the exact bytes published by each incarnation to the same
            // authenticated read scope used by the public admission path.
            const attribution = try PublicApi.agentJobAttribution(alloc, identity);
            const record = api.research_job_store.queuedRecord(job_id, PublicApi.agentJobOwner(identity), "", "{}", attribution, null);
            return out.print("{s}\n", .{try std.json.Stringify.valueAlloc(alloc, record, .{})});
        }
        const record = try api.loadAgentJob(.research, alloc, job_id, identity) orelse return out.writeAll("null\n");
        return out.print("{s}\n", .{@tagName(record.state)});
    }
    if (std.mem.eql(u8, verb, "read")) {
        const row = try jobs.persistence().get(a, key) orelse return out.writeAll("null\n");
        defer a.free(row);
        return out.print("{s}\n", .{row});
    }
    return error.InvalidCommand;
}
