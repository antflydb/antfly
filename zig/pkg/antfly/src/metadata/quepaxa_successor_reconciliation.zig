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

//! Resume a committed successor reservation using the normal data endpoints.
const std = @import("std");
const auth = @import("../api/internal_service_auth.zig");
const control = @import("../replication/quepaxa_successor_control.zig");
const authority = @import("../system_catalog/setting_authority.zig");
const successor = @import("quepaxa_successor_plan.zig");
const jobs = @import("job_state.zig");
const http = @import("../common/http/mod.zig");
const time = @import("antfly_platform").time;

pub const Client = struct {
    io: std.Io,
    executor: http.RequestExecutor,
    service: auth.Config,
    setting_secret: []const u8,
    setting_issuer: []const u8,

    fn execute(self: Client, comptime T: type, a: std.mem.Allocator, endpoint: []const u8, path: []const u8, command: control.Command) !T {
        const uri = try std.fmt.allocPrint(a, "{s}{s}", .{ std.mem.trimEnd(u8, endpoint, "/"), path });
        const body = try std.json.Stringify.valueAlloc(a, command, .{});
        const now: i64 = @intCast(@divFloor(time.realtimeNs(), std.time.ns_per_s));
        const grant = try authority.sign(a, self.setting_secret, self.setting_issuer, .admin, body, now);
        const copying = command.action == .prepare_learner or command.action == .copy_learner;
        var response = try auth.executeRequest(a, self.executor, .{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .headers = &.{
                .{ .name = authority.header_name, .value = grant },
                .{ .name = "X-Antfly-Timeout-Ms", .value = if (copying) "30000" else "5000" },
            },
            .timeout_ms = if (copying) 30_000 else 5_000,
            .max_response_bytes = if (T == successor.ReadyReceipt) successor.ReadyReceipt.max_response_bytes else control.max_request_bytes,
            .body = body,
        }, self.service);
        defer response.deinit(a);
        if (response.status == 503 and std.mem.eql(u8, response.body, "TransitionDestinationProvisioningBusy"))
            return error.TransitionDestinationProvisioningBusy;
        if (command.action == .seal and response.status == 426 and
            std.mem.eql(u8, response.body, "ApplicationDecoderUnavailable"))
            return error.ApplicationDecoderUnavailable;
        if (response.status != 200) return error.SuccessorControlUnavailable;
        return std.json.parseFromSliceLeaky(T, a, response.body, .{});
    }

    fn attempt(self: Client, comptime T: type, a: std.mem.Allocator, endpoint: []const u8, path: []const u8, command: control.Command) !?T {
        // A normal inventory refresh shares the data server's admission
        // mutex with staging. A busy reply is a pre-admission rejection.
        // Give it a bounded chance to clear before skipping a healthy voter.
        const delays = [_]u64{ 10, 25, 50, 100, 200 };
        var retry: usize = 0;
        while (true) {
            return self.execute(T, a, endpoint, path, command) catch |err| switch (err) {
                error.Canceled, error.Cancelled, error.OutOfMemory, error.ApplicationDecoderUnavailable => return err,
                error.TransitionDestinationProvisioningBusy => {
                    if (retry == delays.len) return null;
                    try self.io.sleep(.fromMilliseconds(@intCast(delays[retry])), .awake);
                    retry += 1;
                    continue;
                },
                else => return null,
            };
        }
    }
    // Any HTTP response proves the address is reachable. Local resource
    // errors, DNS failures, and certificate errors do not prove a store died.
    fn failedProbe(self: Client, a: std.mem.Allocator, endpoint: []const u8) !bool {
        const uri = try std.fmt.allocPrint(a, "{s}/healthz", .{std.mem.trimEnd(u8, endpoint, "/")});
        var response = self.executor.execute(a, .{
            .method = .GET,
            .uri = uri,
            .timeout_ms = 400,
            .max_response_bytes = 4096,
        }) catch |err| switch (err) {
            error.Canceled, error.Cancelled, error.OutOfMemory => return err,
            error.ConnectionRefused, error.ConnectionTimedOut, error.NetworkUnreachable, error.HostUnreachable, error.Timeout => return true,
            else => return false,
        };
        response.deinit(a);
        return false;
    }
};

const Cursor = struct {
    bytes: [successor.PlanPage.max_cursor_bytes]u8 = undefined,
    len: usize = 0,

    fn after(self: *const Cursor) ?[]const u8 {
        return if (self.len == 0) null else self.bytes[0..self.len];
    }

    fn advance(self: *Cursor, next: ?[]const u8) !void {
        const bytes = next orelse "";
        if (bytes.len > self.bytes.len) return error.InvalidSuccessorPlan;
        @memcpy(self.bytes[0..bytes.len], bytes);
        self.len = bytes.len;
    }
};

const FailureTracker = struct {
    const grace_ns = 6 * std.time.ns_per_s;
    const expiry_ns = 30 * std.time.ns_per_s;
    const Observation = successor.StoreObservation;
    const Sample = struct {
        store: Observation,
        first_ns: u64,
        last_ns: u64,
        count: u8 = 1,
    };

    samples: [Observation.max_failures]?Sample = @splat(null),

    fn observe(self: *FailureTracker, store: Observation, failed: bool, now: u64) void {
        var free: ?*?Sample = null;
        for (&self.samples) |*slot| {
            if (slot.*) |sample| {
                if (sample.store.store_id == store.store_id) {
                    if (!failed) {
                        slot.* = null;
                    } else if (!std.meta.eql(sample.store, store) or now -| sample.last_ns > expiry_ns) {
                        slot.* = .{ .store = store, .first_ns = now, .last_ns = now };
                    } else {
                        slot.*.?.last_ns = now;
                        slot.*.?.count +|= 1;
                    }
                    return;
                }
                if (now -| sample.last_ns <= expiry_ns) continue;
                slot.* = null;
            }
            if (free == null) free = slot;
        }
        if (failed) {
            if (free) |slot| slot.* = .{ .store = store, .first_ns = now, .last_ns = now };
        }
    }

    fn confirmed(self: *const FailureTracker, now: u64, output: *[Observation.max_failures]Observation) []const Observation {
        var count: usize = 0;
        for (self.samples) |slot| {
            const sample = slot orelse continue;
            if (sample.count < 3 or now -| sample.first_ns < grace_ns or now -| sample.last_ns > expiry_ns) continue;
            output[count] = sample.store;
            count += 1;
        }
        return output[0..count];
    }
};

pub const Reconciler = struct {
    pending: Cursor = .{},
    saw_pending: bool = false,
    repairs: Cursor = .{},
    balance: Cursor = .{},
    reallocation_id: ?u128 = null,
    range_planner: ?*@import("reconciler.zig").Reconciler = null,
    probes: Cursor = .{},
    failures: FailureTracker = .{},
    probe_owner: ?jobs.WorkToken = null,
    last_probe_ns: ?u64 = null,

    pub fn reconcile(self: *Reconciler, group: anytype, client: Client, repair_placements: bool, repair_failed_stores: bool) !bool {
        for (0..4) |attempt| {
            const work = try group.acquireWork();
            if (self.step(group, work, client, repair_placements, repair_failed_stores)) |worked| {
                if (worked and attempt != 0)
                    std.log.debug("QuePaxa voter replacement replanned after catalog changes retries={d}", .{attempt});
                return worked;
            } else |err| switch (err) {
                error.PrefixChanged => {
                    // Resume from durable pending plans on the new cut. A
                    // concurrent mutation can affect a range behind any of
                    // these cursors. Keep transport failure observations.
                    self.pending = .{};
                    self.saw_pending = false;
                    self.repairs = .{};
                    self.balance = .{};
                },
                else => return err,
            }
        }
        // Let the worker's regular delay bound traffic under sustained
        // contention rather than spinning on the catalog.
        return error.PrefixChanged;
    }

    fn step(self: *Reconciler, group: anytype, work: jobs.WorkToken, client: Client, repair_placements: bool, repair_failed_stores: bool) !bool {
        var arena = std.heap.ArenaAllocator.init(group.peer.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        var cut = try group.readWorkCut(work);
        const bytes = try group.store.pendingQuePaxaSuccessorJson(a, cut.group, self.pending.after());
        const page = try std.json.parseFromSliceLeaky(successor.PlanPage, a, bytes, .{});
        try self.pending.advance(page.after);
        if (page.plan != null) self.saw_pending = true;
        const pending_clear = page.after == null and !self.saw_pending;
        if (page.after == null) self.saw_pending = false;
        const plan = page.plan orelse repair: {
            if (!repair_placements and !repair_failed_stores) return false;
            if (repair_failed_stores and try self.probeStores(a, group, cut.group, work, client))
                cut = try group.readWorkCut(work);
            var confirmed: [successor.StoreObservation.max_failures]successor.StoreObservation = undefined;
            const failures = if (repair_failed_stores) self.failures.confirmed(time.monotonicNs(), &confirmed) else &.{};
            var query: successor.RepairQuery = .{ .after = self.repairs.after(), .failures = failures };
            if (comptime @hasField(@TypeOf(group.*), "tenant_profile")) {
                if (group.tenant_profile) |profile| try query.attach(a, profile);
            }
            const candidates = try group.store.quepaxaRepairCandidatePageJson(a, cut.group, query);
            const repairs = try std.json.parseFromSliceLeaky(successor.PlanPage, a, candidates, .{});
            const candidate = if (repairs.plan) |candidate| selected: {
                try group.reserveRepairAt(cut, candidate);
                try self.repairs.advance(repairs.after);
                self.balance = .{};
                break :selected candidate;
            } else selected: {
                try self.repairs.advance(repairs.after);
                if (!repair_placements) return false;
                const request = (try group.activeReallocation(cut)) orelse return false;
                if (!pending_clear) return page.after != null;
                if (self.reallocation_id != @as(?u128, request.request_id)) {
                    self.reallocation_id = request.request_id;
                    self.balance = .{};
                }
                query.after = self.balance.after();
                query.rebalance = true;
                const moves = try group.store.quepaxaRepairCandidatePageJson(a, cut.group, query);
                const relocation = try std.json.parseFromSliceLeaky(successor.PlanPage, a, moves, .{});
                const next = relocation.plan orelse {
                    try self.balance.advance(relocation.after);
                    if (relocation.after == null) {
                        if (self.range_planner) |planner| {
                            var api = @import("../api/http_client.zig").ApiHttpClient.init(a, group.peer.transport);
                            _ = api.withInternalServiceAuth(client.service.secret, client.service.issuer);
                            if (!try @import("quepaxa_split_reconciliation.zig").planRanges(group, work, &api, planner, .{
                                .cut = cut,
                                .request_id = request.request_id,
                            })) return false;
                        }
                        try group.completeReallocationAt(work, cut, request.request_id);
                    }
                    return true;
                };
                try group.reserveRepairAt(cut, next);
                // An activation changes load on two nodes and may make an
                // earlier range eligible again. Recheck the full inventory.
                self.balance = .{};
                break :selected next;
            };
            // Reservation changed the prefix. Start the sealed handoff
            // from a new ownership-checked cut in this same step.
            self.pending = .{};
            self.saw_pending = false;
            cut = try group.readWorkCut(work);
            break :repair candidate;
        };
        if (plan.metadata_group != cut.group or !std.meta.eql(plan.metadata_incarnation, cut.incarnation) or
            !@import("initial_placement.zig").supportsHostedVoterCount(plan.predecessor.len) or plan.successor.len != plan.predecessor.len) return error.InvalidSuccessorPlan;

        // Once the majority proof is committed, activation needs only the
        // catalog. The original donor may already have stopped.
        if (try group.store.quepaxaSuccessorReadyCut(cut.group, plan.group, plan.predecessor_epoch)) |ready| {
            _ = try group.activateSuccessorWithWork(ready, work);
            return true;
        }
        if (try group.store.quepaxaSuccessorActiveCut(cut.group, plan.group, plan.predecessor_epoch) != null) return false;
        const table = (try group.store.getTable(a, cut.group, plan.table_id)) orelse return false;
        const path = try std.fmt.allocPrint(a, "/internal/v1/groups/{d}/tables/{s}{s}", .{
            plan.group,
            try @import("http_client.zig").percentEncodePathComponent(a, table.name),
            control.suffix,
        });
        var request: control.Command = .{
            .group = plan.group,
            .table = table.name,
            .predecessor_epoch = plan.predecessor_epoch,
            .plan_digest = try plan.digest(),
            .action = .{ .seal = {} },
        };

        if (!try group.store.consensusQuorumEnrolled(cut.group, cut.incarnation, plan.successor)) return false;
        // Each data request is constrained to the exact reserved plan. An
        // in-flight retry can only help finish that plan after a handoff.
        _ = try group.readWorkCut(work);
        try precopyLearners(a, group.store, plan, client, path, request);
        _ = try group.readWorkCut(work);
        const majority = plan.successor.len / 2 + 1;
        const receipts = try a.alloc(successor.ReadyReceipt, plan.successor.len);
        defer a.free(receipts);
        var staged: [@import("initial_placement.zig").max_hosted_voters]bool = @splat(false);
        var count: usize = 0;
        var sealed: ?successor.ReadyCut = null;
        var decoder_unavailable = false;
        for (plan.predecessor) |donor| {
            const donor_endpoint = (try endpointFor(a, group.store, cut.group, donor, .donor)) orelse continue;
            request.action = .{ .seal = {} };
            // A single voter can lack the decoder during a rolling upgrade.
            // Try every donor before reporting a blocked seal to the operator.
            const ready = (client.attempt(successor.ReadyCut, a, donor_endpoint, path, request) catch |err| switch (err) {
                error.ApplicationDecoderUnavailable => {
                    decoder_unavailable = true;
                    continue;
                },
                else => return err,
            }) orelse continue;
            if (!std.meta.eql(try successor.ReadyCut.init(plan, ready.cut), ready)) return error.InvalidSuccessorReadiness;
            if (sealed) |previous| {
                if (!std.meta.eql(previous, ready)) return error.InvalidSuccessorReadiness;
            } else {
                sealed = ready;
            }

            _ = try group.readWorkCut(work);
            request.action = .{ .stage = .{ .donor_node = donor.node_id, .cut = ready.cut } };
            // Stage new roots first so a healthy spare is admitted before the
            // retained roots can form a majority by themselves. If a donor
            // vanishes during download, keep valid receipts from its sealed
            // cut and let another predecessor finish the remaining roots.
            for ([_]bool{ false, true }) |retained| {
                for (plan.successor, 0..) |member, ordinal| {
                    if (staged[ordinal]) continue;
                    const was_voter = for (plan.predecessor) |old| {
                        if (std.meta.eql(old, member)) break true;
                    } else false;
                    if (was_voter != retained) continue;
                    const endpoint = (try endpointFor(a, group.store, cut.group, member, .receiver)) orelse continue;
                    const receipt = (try client.attempt(successor.ReadyReceipt, a, endpoint, path, request)) orelse continue;
                    const pin = (try group.store.consensusMemberPin(cut.group, cut.incarnation, member)) orelse continue;
                    receipt.verify(ready, member) catch continue;
                    if (!std.meta.eql(pin, try receipt.proof.keyId())) continue;
                    staged[ordinal] = true;
                    receipts[count] = receipt;
                    count += 1;
                }
            }
            // Finish this donor's pass before activation. Stopping at the
            // first majority leaves a healthy retained voter dependent on
            // a predecessor that may disappear immediately after drain.
            // An unreachable minority must not prevent quorum cutover.
            if (count >= majority) {
                _ = try group.recordSuccessorReadinessWithWork(.{ .ready = ready, .receipts = receipts[0..count] }, work);
                _ = try group.activateSuccessorWithWork(ready, work);
                return true;
            }
        }
        if (sealed == null) return if (decoder_unavailable) error.ApplicationDecoderUnavailable else error.SuccessorControlUnavailable;
        return error.IncompleteSuccessorReadiness;
    }

    fn probeStores(self: *Reconciler, a: std.mem.Allocator, group: anytype, metadata_group: u64, work: jobs.WorkToken, client: Client) !bool {
        if (!std.meta.eql(self.probe_owner, @as(?jobs.WorkToken, work))) {
            self.probe_owner = work;
            self.probes = .{};
            self.failures = .{};
            self.last_probe_ns = null;
        }
        const now = time.monotonicNs();
        if (self.last_probe_ns) |last| if (now -| last < std.time.ns_per_s) return false;
        const bytes = try group.store.quepaxaStoreProbePageJson(a, metadata_group, self.probes.after());
        const page = try std.json.parseFromSliceLeaky(successor.ProbePage, a, bytes, .{});
        for (page.targets) |target| {
            const failed = (try client.failedProbe(a, target.api_url)) and (try client.failedProbe(a, target.peer_url));
            self.failures.observe(target.observed, failed, time.monotonicNs());
        }
        try self.probes.advance(page.after);
        self.last_probe_ns = now;
        return true;
    }
};

fn precopyLearners(a: std.mem.Allocator, store: anytype, plan: successor.Plan, client: Client, path: []const u8, command: control.Command) !void {
    var targets: [@import("initial_placement.zig").max_hosted_voters]?[]const u8 = @splat(null);
    var remaining: usize = 0;
    for (plan.successor, targets[0..plan.successor.len]) |learner, *target| {
        for (plan.predecessor) |old| {
            if (std.meta.eql(old, learner)) break;
        } else {
            target.* = try endpointFor(a, store, plan.metadata_group, learner, .receiver);
            if (target.* != null) remaining += 1;
        }
    }
    var request = command;
    for (plan.predecessor) |donor| {
        if (remaining == 0) break;
        const endpoint = (try endpointFor(a, store, plan.metadata_group, donor, .donor)) orelse continue;
        request.action = .{ .prepare_learner = {} };
        const image = (try client.attempt(control.LearnerCheckpoint, a, endpoint, path, request)) orelse continue;
        if (image.index == 0) continue;
        request.action = .{ .copy_learner = .{ .donor_node = donor.node_id, .index = image.index } };
        for (targets[0..plan.successor.len]) |*target| {
            const receiver = target.* orelse continue;
            const copied = (try client.attempt(control.LearnerCheckpoint, a, receiver, path, request)) orelse continue;
            // A successful prepare does not prove this learner can fetch
            // from that donor. Retry failed copies with the next predecessor.
            if (copied.index != image.index) continue;
            target.* = null;
            remaining -= 1;
        }
    }
}

fn endpointFor(arena: std.mem.Allocator, store: anytype, group: u64, member: @import("initial_placement.zig").Genesis.Member, role: enum { donor, receiver }) !?[]const u8 {
    const header = (try store.readStore(arena, group, member.store_id, false)) orelse return null;
    if (!member.matchesStore(header) or !header.live or
        (role == .receiver and header.drain_requested) or header.api_url.len == 0) return null;
    return header.api_url;
}

test "metadata QuePaxa learner pre-copy tries another donor after a failed transfer" {
    const Member = @import("initial_placement.zig").Genesis.Member;
    const Store = @import("table_manager.zig").StoreRecord;
    const members: [4]Member = .{
        .{ .node_id = 1, .store_id = 1, .root_incarnation = 1, .root_public_key = @splat(1) },
        .{ .node_id = 2, .store_id = 2, .root_incarnation = 2, .root_public_key = @splat(2) },
        .{ .node_id = 3, .store_id = 3, .root_incarnation = 3, .root_public_key = @splat(3) },
        .{ .node_id = 4, .store_id = 4, .root_incarnation = 4, .root_public_key = @splat(4) },
    };
    const Fixture = struct {
        const urls = [_][]const u8{ "http://first", "http://second", "http://third", "http://learner" };
        const calls = [_]struct { uri: []const u8, action: @FieldType(control.Command, "action"), status: u16, body: []const u8 }{
            .{ .uri = "http://first/internal/v1/test", .action = .{ .prepare_learner = {} }, .status = 200, .body = "{\"index\":12}" },
            .{ .uri = "http://learner/internal/v1/test", .action = .{ .copy_learner = .{ .donor_node = 1, .index = 12 } }, .status = 503, .body = "TransitionDestinationProvisioningBusy" },
            .{ .uri = "http://learner/internal/v1/test", .action = .{ .copy_learner = .{ .donor_node = 1, .index = 12 } }, .status = 503, .body = "" },
            .{ .uri = "http://second/internal/v1/test", .action = .{ .prepare_learner = {} }, .status = 200, .body = "{\"index\":14}" },
            .{ .uri = "http://learner/internal/v1/test", .action = .{ .copy_learner = .{ .donor_node = 2, .index = 14 } }, .status = 200, .body = "{\"index\":14}" },
            .{ .uri = "http://first/internal/v1/test", .action = .{ .seal = {} }, .status = 426, .body = "ApplicationDecoderUnavailable" },
            .{ .uri = "http://second/internal/v1/test", .action = .{ .seal = {} }, .status = 503, .body = "ApplicationDecoderUnavailable" },
        };
        next: usize = 0,
        mismatched: bool = false,

        pub fn readStore(_: *@This(), _: std.mem.Allocator, _: u64, store_id: u64, _: bool) !?Store {
            const index = store_id - 1;
            const member = members[index];
            return .{ .node_id = member.node_id, .store_id = member.store_id, .replica_root_incarnation = member.root_incarnation, .replica_root_public_key = member.root_public_key, .live = true, .api_url = urls[index] };
        }

        fn execute(raw: *anyopaque, a: std.mem.Allocator, req: http.HttpRequest) !http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.next >= calls.len) {
                self.mismatched = true;
                return error.UnexpectedRequest;
            }
            const expected = calls[self.next];
            self.next += 1;
            const parsed = try std.json.parseFromSlice(control.Command, a, req.body, .{});
            defer parsed.deinit();
            self.mismatched = self.mismatched or !std.mem.eql(u8, expected.uri, req.uri) or
                !std.meta.eql(expected.action, parsed.value.action);
            return .{ .status = expected.status, .body = try a.dupe(u8, expected.body) };
        }
    };
    const plan: successor.Plan = .{ .metadata_group = 1, .metadata_incarnation = @splat(1), .table_id = 1, .group = 1025, .application = 1, .predecessor_epoch = 1, .predecessor = members[0..3], .successor = members[1..4] };
    const command: control.Command = .{ .group = plan.group, .table = "placed", .predecessor_epoch = plan.predecessor_epoch, .plan_digest = @splat(1), .action = .{ .seal = {} } };
    const secret = "abcdefghijklmnopqrstuvwxyz012345";
    var fixture: Fixture = .{};
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const client: Client = .{
        .io = std.testing.io,
        .executor = .{ .ptr = &fixture, .vtable = &.{ .execute = Fixture.execute } },
        .service = .{ .secret = secret, .issuer = "test" },
        .setting_secret = secret,
        .setting_issuer = "test",
    };
    try precopyLearners(arena.allocator(), &fixture, plan, client, "/internal/v1/test", command);
    try std.testing.expectError(error.ApplicationDecoderUnavailable, client.attempt(successor.ReadyCut, arena.allocator(), Fixture.urls[0], "/internal/v1/test", command));
    try std.testing.expect(try client.attempt(successor.ReadyCut, arena.allocator(), Fixture.urls[1], "/internal/v1/test", command) == null);
    try std.testing.expectEqual(Fixture.calls.len, fixture.next);
    try std.testing.expect(!fixture.mismatched);
}
