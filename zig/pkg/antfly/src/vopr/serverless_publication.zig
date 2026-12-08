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

//! Concurrent serverless publication over production code. Two publisher
//! workers (ManagedRuntime.runOnce: BackgroundPublisher + Compactor with
//! ObjectWorkLeaseStore leases), one retention worker
//! (Pruner.pruneNamespaceUntil) and one reader (QueryRuntime.openHeadSession)
//! run as VoprIo tasks over one shared in-memory object store. Every actor
//! reaches the store through its own client, which yields to the VOPR
//! scheduler before each publication-protocol operation (HEAD, HEAD_FENCE,
//! MANIFEST_GC_FLOOR, READ_PINS, manifests, artifacts), so VOPR chooses the
//! interleaving at object-store granularity. Faults: worker crash (every
//! later operation of that worker fails, so deferred releases never land)
//! and a realtime jump past the current HEAD lease expiry. Ingests wait for
//! earlier ones to be published, the reader starts once a HEAD exists, and
//! vacuum rounds follow HEAD. After every publisher and reader round, one
//! pins-expire step moves the pruner's read-lease clock (Pruner.
//! read_lease_clock; 0 = retain every pin until then) past every stored pin
//! deadline, and a final vacuum round collects old manifests and pins.
//!
//! With a TraceContext (replay through `vopr tla --domain serverless`) each
//! committed protocol operation is written as one NDJSON line, tag
//! "antfly-trace", for TraceAntflyServerlessPublication.tla. Tracing only
//! observes completed operations; it never changes results or yields.

const std = @import("std");
const vopr = @import("vopr");
const objectstore = @import("objectstore");
const artifacts_object_store = @import("../serverless/artifacts/object_store.zig");
const manifest_object_store = @import("../serverless/manifest/object_store.zig");
const manifest_codec = @import("../serverless/manifest/codec.zig");
const wal_object_store = @import("../serverless/wal/object_store.zig");
const progress_object_store = @import("../serverless/catalog/object_progress_store.zig");
const catalog_object_store = @import("../serverless/catalog/object_store.zig");
const artifacts_mod = @import("../serverless/artifacts/mod.zig");
const manifest_mod = @import("../serverless/manifest/mod.zig");
const wal_mod = @import("../serverless/wal/mod.zig");
const catalog_mod = @import("../serverless/catalog/mod.zig");
const build_mod = @import("../serverless/build/mod.zig");
const api_mod = @import("../serverless/api/mod.zig");
const query_mod = @import("../serverless/query/mod.zig");
const runtime_manager = @import("../serverless/runtime/manager.zig");
const head_coordination = @import("../serverless/head_coordination.zig");
const maintenance_cancellation = @import("../serverless/maintenance_cancellation.zig");
const graph_segment_mod = @import("../serverless/graph_segment/mod.zig");
const read_lease = @import("../serverless/manifest/read_lease.zig");

const Allocator = std.mem.Allocator;

const artifact_bucket = "race-artifacts";
const manifest_bucket = "race-manifests";
const wal_bucket = "race-wal";
const progress_bucket = "race-progress";
const catalog_bucket = "race-catalog";
const store_prefix = "tenant";
const namespace = "docs";
const publisher_lease_ttl_ns: u64 = 10 * std.time.ns_per_s;

pub const Scenario = struct {
    pub const name: []const u8 = "serverless-publication-race";
    pub const version: u32 = 3;

    const head_durable_id = vopr.id.stable(name, "head-manifest-artifacts-present");
    const head_monotonic_id = vopr.id.stable(name, "head-never-moves-backwards");
    const errors_expected_id = vopr.id.stable(name, "worker-errors-are-expected-contention");
    const published_id = vopr.id.stable(name, "some-publication-commits");

    pub const properties = &[_]vopr.property.Declaration{
        .{ .id = head_durable_id, .name = name ++ ".head-manifest-artifacts-present", .kind = .always },
        .{ .id = head_monotonic_id, .name = name ++ ".head-never-moves-backwards", .kind = .always },
        .{ .id = errors_expected_id, .name = name ++ ".worker-errors-are-expected-contention", .kind = .always },
        .{ .id = published_id, .name = name ++ ".some-publication-commits", .kind = .reachable },
    };

    pub const Actor = enum {
        pub_a,
        pub_b,
        vac,
        reader,

        fn traceName(self: Actor) []const u8 {
            return switch (self) {
                .pub_a => "p1",
                .pub_b => "p2",
                .vac => "vac",
                .reader => "reader",
            };
        }

        fn ownerId(self: Actor) []const u8 {
            return switch (self) {
                .pub_a => "pub-a",
                .pub_b => "pub-b",
                .vac, .reader => "",
            };
        }
    };
    const actor_count = std.meta.tags(Actor).len;
    const round_budget = [actor_count]u8{ 4, 4, 4, 3 };
    const ingest_budget: u8 = 5;
    const crash_budget: u8 = 3;
    const expire_budget: u8 = 2;

    const start_ids = [actor_count]vopr.id.StableId{
        vopr.id.stable(name, "start.pub-a"),
        vopr.id.stable(name, "start.pub-b"),
        vopr.id.stable(name, "start.vac"),
        vopr.id.stable(name, "start.reader"),
    };
    const start_names = [actor_count][]const u8{
        name ++ ".start.pub-a",
        name ++ ".start.pub-b",
        name ++ ".start.vac",
        name ++ ".start.reader",
    };
    const crash_ids = [actor_count]vopr.id.StableId{
        vopr.id.stable(name, "crash.pub-a"),
        vopr.id.stable(name, "crash.pub-b"),
        vopr.id.stable(name, "crash.vac"),
        vopr.id.stable(name, "crash.reader"),
    };
    const crash_names = [actor_count][]const u8{
        name ++ ".crash.pub-a",
        name ++ ".crash.pub-b",
        name ++ ".crash.vac",
        name ++ ".crash.reader",
    };
    const ingest_id = vopr.id.stable(name, "ingest");
    const expire_id = vopr.id.stable(name, "lease-expire");
    const pins_expire_id = vopr.id.stable(name, "pins-expire");

    pub const TraceContext = struct { writer: *std.Io.Writer };

    const KeyKind = union(enum) {
        head,
        fence,
        floor,
        pin: u64,
        manifest: u64,
        manifest_list,
        artifact,
        other,
    };

    fn classify(bucket: []const u8, key: []const u8) KeyKind {
        if (std.mem.eql(u8, bucket, progress_bucket)) {
            if (std.mem.endsWith(u8, key, "/HEAD")) return .head;
            if (std.mem.endsWith(u8, key, "/HEAD_FENCE")) return .fence;
            if (std.mem.endsWith(u8, key, "/MANIFEST_GC_FLOOR")) return .floor;
            if (std.mem.indexOf(u8, key, "/READ_PINS/")) |at| {
                const leaf = key[at + "/READ_PINS/".len ..];
                const value = std.fmt.parseInt(u64, leaf, 10) catch return .other;
                return .{ .pin = value };
            }
            return .other;
        }
        if (std.mem.eql(u8, bucket, manifest_bucket)) {
            if (std.mem.indexOf(u8, key, "/manifests/")) |at| {
                const leaf = key[at + "/manifests/".len ..];
                if (!std.mem.endsWith(u8, leaf, ".bin")) return .other;
                const value = std.fmt.parseInt(u64, leaf[0 .. leaf.len - 4], 10) catch return .other;
                return .{ .manifest = value };
            }
            return .other;
        }
        if (std.mem.eql(u8, bucket, artifact_bucket)) return .artifact;
        return .other;
    }

    fn listIsManifests(bucket: []const u8) bool {
        return std.mem.eql(u8, bucket, manifest_bucket);
    }

    /// Short artifact identity shared by object keys and manifest refs: the
    /// first 12 hex digits of the content checksum, "g"-prefixed if scoped.
    fn shortArtifactFromKey(key: []const u8, out: *[13]u8) []const u8 {
        if (std.mem.indexOf(u8, key, "/sha256/")) |at| {
            const rest = key[at + "/sha256/".len ..];
            // "<2 hex>/<62 hex>"
            if (rest.len >= 3 + 10 and rest[2] == '/') {
                out[0] = rest[0];
                out[1] = rest[1];
                @memcpy(out[2..12], rest[3..13]);
                return out[0..12];
            }
        }
        if (std.mem.indexOf(u8, key, "/graph/")) |_| {
            const leaf_start = (std.mem.lastIndexOfScalar(u8, key, '/') orelse 0) + 1;
            const leaf = key[leaf_start..];
            if (leaf.len >= 12) {
                out[0] = 'g';
                @memcpy(out[1..13], leaf[0..12]);
                return out[0..13];
            }
        }
        const n = @min(key.len, 12);
        @memcpy(out[0..n], key[key.len - n ..]);
        return out[0..n];
    }

    fn shortArtifactFromId(id: []const u8, out: *[13]u8) []const u8 {
        if (std.mem.startsWith(u8, id, "sha256:") and id.len >= 19) {
            if (id.len > 71) {
                out[0] = 'g';
                @memcpy(out[1..13], id[7..19]);
                return out[0..13];
            }
            @memcpy(out[0..12], id[7..19]);
            return out[0..12];
        }
        const n = @min(id.len, 12);
        @memcpy(out[0..n], id[0..n]);
        return out[0..n];
    }

    /// One actor's view of the shared store. It yields before every
    /// publication-protocol operation and fails every operation after a crash.
    const ActorClient = struct {
        state: *State,
        actor: Actor,
        crashed: bool = false,
        protocol_ops: u32 = 0,

        fn client(self: *ActorClient, alloc: Allocator) objectstore.Client {
            return .{ .allocator = alloc, .ptr = self, .vtable = &vtable };
        }

        fn backing(self: *ActorClient) objectstore.Client {
            return self.state.memory.client();
        }

        fn gate(self: *ActorClient, protocol: bool) !void {
            // sleep(.zero) returns without yielding (its deadline has passed);
            // a runnable yield makes the scheduler choose the next operation.
            if (protocol) {
                self.state.sim.tasks.yieldCurrentTask() catch return error.Canceled;
                self.protocol_ops += 1;
            }
            if (self.crashed) return error.ConnectionResetByPeer;
        }

        fn erasedDeinit(_: Allocator, _: *anyopaque) void {}

        fn bucketExists(ptr: *anyopaque, bucket: []const u8, options: objectstore.BucketOptions) !bool {
            const self: *ActorClient = @ptrCast(@alignCast(ptr));
            try self.gate(false);
            const inner = self.backing();
            return inner.vtable.bucket_exists(inner.ptr, bucket, options);
        }

        fn makeBucket(ptr: *anyopaque, bucket: []const u8, options: objectstore.BucketOptions) !void {
            const self: *ActorClient = @ptrCast(@alignCast(ptr));
            try self.gate(false);
            const inner = self.backing();
            try inner.vtable.make_bucket(inner.ptr, bucket, options);
        }

        fn putObject(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, body: []const u8, options: objectstore.PutOptions) !objectstore.PutResult {
            const self: *ActorClient = @ptrCast(@alignCast(ptr));
            const kind = classify(bucket, key);
            try self.gate(kind != .other);
            const inner = self.backing();
            const result = try inner.vtable.put_object(inner.ptr, alloc, bucket, key, body, options);
            self.state.tracePut(self.actor, kind, key, body, options);
            return result;
        }

        fn getObject(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, options: objectstore.GetOptions) !objectstore.GetResult {
            const self: *ActorClient = @ptrCast(@alignCast(ptr));
            const kind = classify(bucket, key);
            const protocol = switch (kind) {
                .head, .fence, .floor, .pin, .manifest => true,
                .artifact => self.actor == .reader,
                else => false,
            };
            try self.gate(protocol);
            const inner = self.backing();
            const result = inner.vtable.get_object(inner.ptr, alloc, bucket, key, options) catch |err| {
                if (err == error.FileNotFound) self.state.traceGetMissing(self.actor, kind, key);
                return err;
            };
            self.state.traceGet(self.actor, kind, key, result);
            return result;
        }

        fn getObjectAttributes(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8) !objectstore.ObjectAttributes {
            const self: *ActorClient = @ptrCast(@alignCast(ptr));
            try self.gate(false);
            const inner = self.backing();
            return inner.vtable.get_object_attributes(inner.ptr, alloc, bucket, key);
        }

        fn statObject(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8) !objectstore.ObjectMetadata {
            const self: *ActorClient = @ptrCast(@alignCast(ptr));
            try self.gate(false);
            const inner = self.backing();
            return inner.vtable.stat_object(inner.ptr, alloc, bucket, key);
        }

        fn deleteObject(ptr: *anyopaque, bucket: []const u8, key: []const u8, options: objectstore.DeleteOptions) !void {
            const self: *ActorClient = @ptrCast(@alignCast(ptr));
            const kind = classify(bucket, key);
            try self.gate(kind != .other);
            const inner = self.backing();
            try inner.vtable.delete_object(inner.ptr, bucket, key, options);
            self.state.traceDelete(self.actor, kind, key);
        }

        fn listObjects(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, options: objectstore.ListOptions) !objectstore.ListResult {
            const self: *ActorClient = @ptrCast(@alignCast(ptr));
            try self.gate(listIsManifests(bucket));
            const inner = self.backing();
            return inner.vtable.list_objects(inner.ptr, alloc, bucket, options);
        }

        const vtable: objectstore.client.Client.VTable = .{
            .deinit = erasedDeinit,
            .bucket_exists = bucketExists,
            .make_bucket = makeBucket,
            .put_object = putObject,
            .get_object = getObject,
            .get_object_attributes = getObjectAttributes,
            .stat_object = statObject,
            .delete_object = deleteObject,
            .list_objects = listObjects,
        };
    };

    /// Production store graph over one client. Must not move after init.
    const Stores = struct {
        artifact_impl: artifacts_object_store.ObjectStore,
        artifacts: artifacts_mod.ArtifactStore,
        manifest_impl: manifest_object_store.ObjectStore,
        manifests: manifest_mod.ManifestStore,
        wal_impl: wal_object_store.ObjectStore,
        wal: wal_mod.WalStore,
        progress_impl: progress_object_store.ObjectProgressStore,
        progress: catalog_mod.ProgressStore,
        catalog_impl: catalog_object_store.ObjectStore,
        catalog_store: catalog_mod.CatalogStore,
        builder: build_mod.Builder,
        catalog: catalog_mod.CatalogService,

        fn init(self: *Stores, alloc: Allocator, client: objectstore.Client) !void {
            self.artifact_impl = try artifacts_object_store.ObjectStore.initWithClient(alloc, client, artifact_bucket, store_prefix);
            self.artifacts = self.artifact_impl.artifactStore();
            errdefer self.artifacts.deinit();
            self.manifest_impl = try manifest_object_store.ObjectStore.initWithClient(alloc, client, manifest_bucket, store_prefix);
            self.manifests = self.manifest_impl.manifestStore();
            errdefer self.manifests.deinit();
            self.wal_impl = try wal_object_store.ObjectStore.initWithClient(alloc, client, wal_bucket, store_prefix);
            self.wal = self.wal_impl.walStore();
            errdefer self.wal.deinit();
            self.progress_impl = try progress_object_store.ObjectProgressStore.initWithClient(alloc, client, progress_bucket, store_prefix);
            self.progress = self.progress_impl.progressStore();
            errdefer self.progress.deinit();
            self.catalog_impl = try catalog_object_store.ObjectStore.initWithClient(alloc, client, catalog_bucket, store_prefix);
            self.catalog_store = self.catalog_impl.catalogStore();
            errdefer self.catalog_store.deinit();
            self.builder = build_mod.Builder.init(alloc, &self.artifacts, &self.manifests, &self.progress, &self.wal);
            self.catalog = catalog_mod.CatalogService.init(
                alloc,
                &self.artifacts,
                &self.manifests,
                &self.progress,
                &self.wal,
                &self.builder,
                &self.catalog_store,
            );
        }

        fn deinit(self: *Stores) void {
            self.catalog.deinit();
            self.catalog_store.deinit();
            self.progress.deinit();
            self.wal.deinit();
            self.manifests.deinit();
            self.artifacts.deinit();
        }
    };

    /// One worker incarnation: a fresh process with its own stores, run as
    /// one VoprIo task. Its arena is freed when the task has finished.
    const Round = struct {
        state: *State,
        actor: Actor,
        arena: std.heap.ArenaAllocator,
        client: ActorClient,
        finished: bool = false,
        failure: ?anyerror = null,

        fn run(self: *Round) void {
            self.failure = if (self.body()) |_| null else |err| err;
            self.finished = true;
        }

        fn body(self: *Round) !void {
            const alloc = self.arena.allocator();
            const io = self.state.sim.io();
            const stores = try alloc.create(Stores);
            try stores.init(alloc, self.client.client(alloc));
            defer stores.deinit();
            switch (self.actor) {
                .pub_a, .pub_b => {
                    var lease_store = try build_mod.ObjectWorkLeaseStore.initWithClient(
                        alloc,
                        self.client.client(alloc),
                        progress_bucket,
                        store_prefix,
                    );
                    defer lease_store.deinit();
                    var runtime = runtime_manager.ManagedRuntime.initWithIo(alloc, io, .{
                        .tick_interval_ms = 1,
                        .publish_enabled = true,
                        .compaction_enabled = true,
                        .prune_enabled = false,
                        .enrichment_enabled = false,
                    }, &stores.catalog, build_mod.Pruner.init(
                        alloc,
                        &stores.artifacts,
                        &stores.manifests,
                        &stores.progress,
                        &stores.wal,
                    ));
                    defer runtime.deinit();
                    try runtime.configureWorkLease(lease_store.provider(), self.actor.ownerId(), publisher_lease_ttl_ns);
                    runtime.setCompactor(build_mod.Compactor.init(alloc, &stores.artifacts, &stores.manifests, &stores.progress));
                    _ = try runtime.runOnce();
                },
                .vac => {
                    var pruner = build_mod.Pruner.init(alloc, &stores.artifacts, &stores.manifests, &stores.progress, &stores.wal);
                    pruner.read_lease_clock = .{ .ptr = self.state, .unix_fn = State.pinClock };
                    var result = try pruner.pruneNamespaceUntil(namespace, 1, maintenance_cancellation.Token{ .io = io });
                    result.deinit(alloc);
                },
                .reader => {
                    var query = query_mod.QueryRuntime.init(alloc, &stores.artifacts, &stores.manifests, &stores.progress);
                    defer query.deinit();
                    var session = try query.openHeadSession(namespace);
                    defer session.deinit();
                    const index = session.findArtifactIndex(.document_segment) orelse return error.DocumentSegmentNotFound;
                    const payload = try session.fetchArtifactAlloc(index);
                    alloc.free(payload);
                },
            }
        }
    };

    const State = struct {
        alloc: Allocator,
        sim: vopr.vopr_io.VoprIo,
        memory: objectstore.MemoryClient,
        setup: *Stores,
        setup_api: api_mod.Service,
        rounds: [actor_count]?*Round = @splat(null),
        rounds_started: [actor_count]u8 = @splat(0),
        rounds_failed: [actor_count]u8 = @splat(0),
        ingests: u8 = 0,
        crashes: u8 = 0,
        expiries: u8 = 0,
        max_head: u64 = 0,
        head_regressed: bool = false,
        unexpected_error: bool = false,
        trace: ?*std.Io.Writer = null,
        trace_failed: bool = false,
        last_expired_token: u64 = 0,
        last_expired_at: u64 = 0,
        /// The pruner's read-lease clock. 0 (protects() retains every pin)
        /// until the final pins-expire step moves it past every pin deadline.
        pin_now_ns: u64 = 0,
        pins_expired: bool = false,

        fn pinClock(ptr: *const anyopaque) u64 {
            const self: *const State = @ptrCast(@alignCast(ptr));
            return self.pin_now_ns;
        }

        fn pinProtects(self: *const State, body: []const u8) bool {
            const deadline = std.fmt.parseInt(u64, std.mem.trim(u8, body, " \t\r\n"), 10) catch return false;
            return read_lease.protects(deadline, self.pin_now_ns);
        }

        fn publishersExhausted(self: *const State) bool {
            for ([_]Actor{ .pub_a, .pub_b }) |actor| {
                const index = @backingInt(actor);
                if (!self.idle(actor) or self.rounds_started[index] < round_budget[index]) return false;
            }
            return true;
        }

        /// Reader and publishers are finished: no pin can be reused any more.
        fn readersExhausted(self: *const State) bool {
            const reader = @backingInt(Actor.reader);
            return self.publishersExhausted() and self.idle(.reader) and
                (self.rounds_started[reader] >= round_budget[reader] or self.max_head == 0);
        }

        /// Start gates: the reader needs a HEAD; vacuum round n waits for
        /// HEAD >= n-1, and its last round follows the pins-expire step.
        fn startOpen(self: *const State, actor: Actor) bool {
            const index = @backingInt(actor);
            return switch (actor) {
                .pub_a, .pub_b => true,
                .reader => self.max_head > 0,
                .vac => if (self.rounds_started[index] + 1 >= round_budget[index])
                    self.pins_expired
                else
                    self.max_head >= self.rounds_started[index] or self.publishersExhausted(),
            };
        }

        /// Final phase only: move the pruner's pin clock past every stored
        /// pin deadline plus grace (PinExpire for each pinned version).
        fn expirePins(self: *State, allocator: Allocator) !void {
            var arena = std.heap.ArenaAllocator.init(allocator);
            defer arena.deinit();
            const alloc = arena.allocator();
            var raw = self.memory.client();
            raw.allocator = alloc;
            const prefix = store_prefix ++ "/" ++ namespace ++ "/READ_PINS/";
            var page = try raw.listObjects(progress_bucket, .{ .prefix = prefix, .recursive = true, .max_keys = 1000 });
            defer page.deinit(alloc);
            var versions: std.Io.Writer.Allocating = .init(alloc);
            var latest: u64 = 0;
            var first = true;
            for (page.entries) |entry| {
                const pinned_version = std.fmt.parseInt(u64, entry.key[prefix.len..], 10) catch continue;
                var result = try raw.getObject(progress_bucket, entry.key, .{});
                defer result.deinit(alloc);
                const deadline = std.fmt.parseInt(u64, std.mem.trim(u8, result.body, " \t\r\n"), 10) catch continue;
                latest = @max(latest, deadline);
                try versions.writer.print("{s}{d}", .{ if (first) "" else ",", pinned_version });
                first = false;
            }
            self.pin_now_ns = @max(self.pin_now_ns, latest +| read_lease.gc_grace_ns +| 1);
            self.pins_expired = true;
            self.emit("\"name\":\"pins_expired\",\"versions\":[{s}]", .{versions.written()});
        }

        fn emit(self: *State, comptime fmt: []const u8, args: anytype) void {
            const writer = self.trace orelse return;
            writer.print("{{\"tag\":\"antfly-trace\",\"event\":{{" ++ fmt ++ "}}}}\n", args) catch {
                self.trace_failed = true;
            };
        }

        fn emitRecord(self: *State, event_name: []const u8, actor: Actor, record: head_coordination.Record) void {
            const now = self.realtimeNs();
            self.emit("\"name\":\"{s}\",\"proc\":\"{s}\",\"head\":{d},\"owner\":\"{s}\",\"token\":{d},\"released\":{},\"expired\":{}", .{
                event_name,
                actor.traceName(),
                record.head_version,
                ownerTraceName(record.owner_id),
                record.fencing_token,
                record.released,
                !record.released and record.expires_at_unix_ns <= now,
            });
        }

        fn ownerTraceName(owner: ?[]const u8) []const u8 {
            const value = owner orelse return "";
            if (std.mem.eql(u8, value, "pub-a")) return "p1";
            if (std.mem.eql(u8, value, "pub-b")) return "p2";
            return "vac";
        }

        fn realtimeNs(self: *State) u64 {
            return @intCast(@max(std.Io.Timestamp.now(self.sim.io(), .real).toNanoseconds(), 0));
        }

        fn tracePut(self: *State, actor: Actor, kind: KeyKind, key: []const u8, body: []const u8, options: objectstore.PutOptions) void {
            if (self.trace == null) return;
            var scratch: [4096]u8 = undefined;
            var fba = std.heap.FixedBufferAllocator.init(&scratch);
            switch (kind) {
                .head => {
                    var parsed = (head_coordination.parseContentTypeAlloc(fba.allocator(), options.content_type) catch null) orelse {
                        self.trace_failed = true;
                        return;
                    };
                    defer parsed.deinit();
                    self.emitRecord("head_write", actor, parsed.value);
                },
                .fence => {
                    const token = std.fmt.parseInt(u64, std.mem.trim(u8, body, " \t\r\n"), 10) catch 0;
                    self.emit("\"name\":\"fence_write\",\"proc\":\"{s}\",\"token\":{d}", .{ actor.traceName(), token });
                },
                .floor => {
                    const floor = std.fmt.parseInt(u64, std.mem.trim(u8, body, " \t\r\n"), 10) catch 0;
                    self.emit("\"name\":\"floor_write\",\"proc\":\"{s}\",\"floor\":{d}", .{ actor.traceName(), floor });
                },
                .pin => |pinned| self.emit("\"name\":\"pin_write\",\"proc\":\"{s}\",\"version\":{d}", .{ actor.traceName(), pinned }),
                .manifest => self.traceManifestPut(actor, body),
                .artifact => {
                    var short: [13]u8 = undefined;
                    self.emit("\"name\":\"artifact_put\",\"proc\":\"{s}\",\"id\":\"{s}\"", .{ actor.traceName(), shortArtifactFromKey(key, &short) });
                },
                .manifest_list, .other => {},
            }
        }

        fn traceManifestPut(self: *State, actor: Actor, body: []const u8) void {
            var manifest = manifest_codec.decodeAlloc(self.alloc, body) catch {
                self.trace_failed = true;
                return;
            };
            defer manifest.deinit(self.alloc);
            var refs: std.Io.Writer.Allocating = .init(self.alloc);
            defer refs.deinit();
            for (manifest.artifacts, 0..) |artifact, index| {
                var short: [13]u8 = undefined;
                refs.writer.print("{s}\"{s}\"", .{ if (index == 0) "" else ",", shortArtifactFromId(artifact.artifact_id, &short) }) catch {
                    self.trace_failed = true;
                    return;
                };
            }
            const parent: i64 = if (manifest.publication_parent_version) |value| @intCast(value) else -1;
            self.emit("\"name\":\"manifest_put\",\"proc\":\"{s}\",\"version\":{d},\"token\":{d},\"parent\":{d},\"lineage\":{},\"refs\":[{s}]", .{
                actor.traceName(),
                manifest.version,
                manifest.publication_fencing_token,
                parent,
                manifest.publication_lineage_tracked,
                refs.written(),
            });
        }

        fn traceGet(self: *State, actor: Actor, kind: KeyKind, key: []const u8, result: objectstore.GetResult) void {
            if (self.trace == null) return;
            if (actor != .vac and actor != .reader) return;
            var scratch: [4096]u8 = undefined;
            var fba = std.heap.FixedBufferAllocator.init(&scratch);
            switch (kind) {
                .head => {
                    var parsed = (head_coordination.parseContentTypeAlloc(fba.allocator(), result.metadata.content_type) catch null) orelse return;
                    defer parsed.deinit();
                    self.emitRecord("head_read", actor, parsed.value);
                },
                .floor => {
                    const floor = std.fmt.parseInt(u64, std.mem.trim(u8, result.body, " \t\r\n"), 10) catch 0;
                    self.emit("\"name\":\"floor_read\",\"proc\":\"{s}\",\"floor\":{d}", .{ actor.traceName(), floor });
                },
                .pin => |pinned| self.emit("\"name\":\"pin_read\",\"proc\":\"{s}\",\"version\":{d},\"found\":{}", .{ actor.traceName(), pinned, self.pinProtects(result.body) }),
                .manifest => |found_version| self.emit("\"name\":\"manifest_get\",\"proc\":\"{s}\",\"version\":{d},\"found\":true,\"pinned\":{}", .{ actor.traceName(), found_version, self.manifestPins(result.body) }),
                .artifact => if (actor == .reader) {
                    var short: [13]u8 = undefined;
                    self.emit("\"name\":\"artifact_get\",\"proc\":\"{s}\",\"id\":\"{s}\",\"found\":true", .{ actor.traceName(), shortArtifactFromKey(key, &short) });
                },
                else => {},
            }
        }

        /// Whether QueryRuntime.openVersionSession takes a read lease (pin)
        /// for this manifest: it has document_facts or a paged graph root.
        fn manifestPins(self: *State, body: []const u8) bool {
            var manifest = manifest_codec.decodeAlloc(self.alloc, body) catch {
                self.trace_failed = true;
                return false;
            };
            defer manifest.deinit(self.alloc);
            for (manifest.artifacts) |artifact| {
                if (artifact.kind == .document_facts or (artifact.kind == .graph_segment and
                    artifact.metadata_version == graph_segment_mod.page_graph.Root.metadata_version)) return true;
            }
            return false;
        }

        fn traceGetMissing(self: *State, actor: Actor, kind: KeyKind, key: []const u8) void {
            if (self.trace == null) return;
            if (actor != .vac and actor != .reader) return;
            switch (kind) {
                .head => self.emit("\"name\":\"head_read\",\"proc\":\"{s}\",\"head\":0,\"owner\":\"\",\"token\":0,\"released\":true,\"expired\":false", .{actor.traceName()}),
                .floor => self.emit("\"name\":\"floor_read\",\"proc\":\"{s}\",\"floor\":-1", .{actor.traceName()}),
                .pin => |pinned| self.emit("\"name\":\"pin_read\",\"proc\":\"{s}\",\"version\":{d},\"found\":false", .{ actor.traceName(), pinned }),
                .manifest => |missing| self.emit("\"name\":\"manifest_get\",\"proc\":\"{s}\",\"version\":{d},\"found\":false,\"pinned\":false", .{ actor.traceName(), missing }),
                .artifact => if (actor == .reader) {
                    var short: [13]u8 = undefined;
                    self.emit("\"name\":\"artifact_get\",\"proc\":\"{s}\",\"id\":\"{s}\",\"found\":false", .{ actor.traceName(), shortArtifactFromKey(key, &short) });
                },
                else => {},
            }
        }

        fn traceDelete(self: *State, actor: Actor, kind: KeyKind, key: []const u8) void {
            if (self.trace == null) return;
            switch (kind) {
                .manifest => |deleted| self.emit("\"name\":\"manifest_delete\",\"proc\":\"{s}\",\"version\":{d}", .{ actor.traceName(), deleted }),
                .pin => |deleted| self.emit("\"name\":\"pin_delete\",\"proc\":\"{s}\",\"version\":{d}", .{ actor.traceName(), deleted }),
                .artifact => {
                    var short: [13]u8 = undefined;
                    self.emit("\"name\":\"artifact_delete\",\"proc\":\"{s}\",\"id\":\"{s}\"", .{ actor.traceName(), shortArtifactFromKey(key, &short) });
                },
                .head, .fence, .floor => self.emit("\"name\":\"protocol_delete\",\"proc\":\"{s}\"", .{actor.traceName()}),
                .manifest_list, .other => {},
            }
        }

        /// Raw HEAD record, read without yielding or tracing.
        fn currentRecord(self: *State, alloc: Allocator) !?std.json.Parsed(head_coordination.Record) {
            var raw = self.memory.client();
            raw.allocator = alloc;
            var result = raw.getObject(progress_bucket, store_prefix ++ "/" ++ namespace ++ "/HEAD", .{}) catch |err| switch (err) {
                error.FileNotFound => return null,
                else => return err,
            };
            defer result.deinit(alloc);
            return try head_coordination.parseContentTypeAlloc(alloc, result.metadata.content_type);
        }

        /// The next ingest waits until the previous ones are published, so the
        /// history has several publications, unless no publisher can run.
        fn ingestEnabled(self: *const State) bool {
            if (self.ingests >= ingest_budget) return false;
            if (self.ingests <= self.max_head + 1) return true;
            return self.publishersExhausted();
        }

        fn idle(self: *const State, actor: Actor) bool {
            return self.rounds[@backingInt(actor)] == null;
        }

        fn finishRounds(self: *State) void {
            for (&self.rounds, 0..) |*slot, index| {
                const round = slot.* orelse continue;
                if (!round.finished) continue;
                const actor: Actor = @fromBackingInt(@intCast(index));
                if (round.failure) |err| {
                    self.rounds_failed[index] += 1;
                    if (!expectedFailure(actor, err)) self.unexpected_error = true;
                    self.emit("\"name\":\"round_end\",\"proc\":\"{s}\",\"error\":\"{s}\"", .{ actor.traceName(), @errorName(err) });
                } else {
                    self.emit("\"name\":\"round_end\",\"proc\":\"{s}\",\"error\":\"\"", .{actor.traceName()});
                }
                round.arena.deinit();
                self.alloc.destroy(round);
                slot.* = null;
            }
        }

        fn expectedFailure(actor: Actor, err: anyerror) bool {
            return switch (err) {
                error.ConnectionResetByPeer, error.WorkLeaseLost, error.HeadChanged, error.Canceled => true,
                error.FileNotFound, error.ManifestVersionRetired, error.ManifestReadLeaseContended => actor == .reader or actor == .vac,
                else => false,
            };
        }

        fn observeHead(self: *State) !void {
            var arena = std.heap.ArenaAllocator.init(self.alloc);
            defer arena.deinit();
            var record = (try self.currentRecord(arena.allocator())) orelse return;
            defer record.deinit();
            if (record.value.head_version < self.max_head) self.head_regressed = true;
            self.max_head = @max(self.max_head, record.value.head_version);
        }

        /// HEAD names a manifest whose artifacts are all present.
        fn headDurable(self: *State) !bool {
            var arena = std.heap.ArenaAllocator.init(self.alloc);
            defer arena.deinit();
            const alloc = arena.allocator();
            var record = (try self.currentRecord(alloc)) orelse return true;
            defer record.deinit();
            const head = record.value.head_version;
            if (head == 0) return true;
            var manifest = self.setup.manifests.getAlloc(namespace, head) catch |err| switch (err) {
                error.FileNotFound => return false,
                else => return err,
            };
            defer manifest.deinit(self.setup.manifests.allocator);
            for (manifest.artifacts) |artifact| {
                const payload = self.setup.artifacts.getAlloc(artifact.artifact_id) catch |err| switch (err) {
                    error.FileNotFound => return false,
                    else => return err,
                };
                self.setup.artifacts.allocator.free(payload);
            }
            return true;
        }
    };

    pub const World = struct { state: *State };

    pub fn init(allocator: Allocator) !World {
        return initWithContext(allocator, null);
    }

    pub fn initWithContext(allocator: Allocator, opaque_context: ?*anyopaque) !World {
        const state = try allocator.create(State);
        errdefer allocator.destroy(state);
        state.* = .{
            .alloc = allocator,
            .sim = undefined,
            .memory = undefined,
            .setup = undefined,
            .setup_api = undefined,
        };
        state.sim = try vopr.vopr_io.VoprIo.init(.{
            .seed = 0x5052_4143,
            .realtime_ns = 1_000_000,
            .instrumentation = .{ .enabled = false, .map_digest = 0x5052_4143 },
        });
        errdefer state.sim.deinit();
        state.memory = objectstore.MemoryClient.init(allocator);
        errdefer state.memory.deinit();
        state.setup = try allocator.create(Stores);
        errdefer allocator.destroy(state.setup);
        try state.setup.init(allocator, state.memory.client());
        errdefer state.setup.deinit();
        state.setup_api = api_mod.Service.init(allocator, &state.setup.wal, &state.setup.builder);
        if (!try state.setup.catalog.ensureTableWithPolicy(namespace, 100, .{
            .keep_latest_versions = 1,
            .max_pending_records = 1,
            .compaction_enabled = true,
            .compaction_trigger_version_count = 2,
        })) return error.ServerlessPublicationTableNotCreated;
        if (opaque_context) |context_ptr| {
            const context: *TraceContext = @ptrCast(@alignCast(context_ptr));
            state.trace = context.writer;
        }
        return .{ .state = state };
    }

    pub fn deinit(world: *World, allocator: Allocator) void {
        const state = world.state;
        // Cancel and unwind unfinished worker tasks before freeing their arenas.
        state.sim.deinit();
        for (&state.rounds) |*slot| if (slot.*) |round| {
            round.arena.deinit();
            allocator.destroy(round);
            slot.* = null;
        };
        state.setup.deinit();
        allocator.destroy(state.setup);
        state.memory.deinit();
        allocator.destroy(state);
        world.* = undefined;
    }

    fn add(list: *vopr.transition.List, allocator: Allocator, id: vopr.id.StableId, transition_name: []const u8, kind: vopr.transition.Kind) !void {
        try list.append(allocator, .{ .id = id, .name = transition_name, .kind = kind });
    }

    pub fn enumerate(world: *World, list: *vopr.transition.List, allocator: Allocator) !void {
        const state = world.state;
        try state.sim.scheduler().enumerateReady(list, allocator);
        if (state.ingestEnabled()) try add(list, allocator, ingest_id, name ++ ".ingest", .workload);
        inline for (std.meta.tags(Actor), 0..) |actor, index| {
            if (state.idle(actor) and state.rounds_started[index] < round_budget[index] and state.startOpen(actor))
                try add(list, allocator, start_ids[index], start_names[index], .workload);
            // A crash lands after the worker's first protocol operation.
            if (actor != .reader and !state.idle(actor) and state.crashes < crash_budget and
                state.rounds[index].?.client.protocol_ops > 0 and
                !state.rounds[index].?.client.crashed and !state.rounds[index].?.finished)
                try add(list, allocator, crash_ids[index], crash_names[index], .fault);
        }
        if (!state.pins_expired and state.readersExhausted())
            try add(list, allocator, pins_expire_id, name ++ ".pins-expire", .fault);
        if (state.expiries < expire_budget) {
            var arena = std.heap.ArenaAllocator.init(allocator);
            defer arena.deinit();
            if (try state.currentRecord(arena.allocator())) |parsed| {
                var record = parsed;
                defer record.deinit();
                if (!record.value.released and record.value.expires_at_unix_ns > state.realtimeNs())
                    try add(list, allocator, expire_id, name ++ ".lease-expire", .fault);
            }
        }
    }

    pub fn execute(
        world: *World,
        selected: vopr.transition.Transition,
        events: *vopr.event.Sink,
        allocator: Allocator,
    ) !vopr.outcome.TransitionOutcome {
        const state = world.state;
        var handled = false;
        if (selected.id == ingest_id) {
            handled = true;
            state.ingests += 1;
            var doc_id_buf: [16]u8 = undefined;
            const doc_id = try std.fmt.bufPrint(&doc_id_buf, "doc-{d}", .{state.ingests});
            const mutations = [_]api_mod.DocumentMutation{.{ .kind = .upsert, .doc_id = doc_id, .body = "alpha beta" }};
            var result = try state.setup_api.ingestBatch(.{
                .namespace = namespace,
                .timestamp_ns = 100 * @as(u64, state.ingests),
                .mutations = &mutations,
            });
            result.deinit(state.alloc);
            state.emit("\"name\":\"ingest\",\"doc\":{d}", .{state.ingests});
        } else if (selected.id == pins_expire_id) {
            handled = true;
            try state.expirePins(allocator);
        } else if (selected.id == expire_id) {
            handled = true;
            state.expiries += 1;
            var arena = std.heap.ArenaAllocator.init(allocator);
            defer arena.deinit();
            var record = (try state.currentRecord(arena.allocator())) orelse return error.ServerlessPublicationNoLease;
            defer record.deinit();
            const now = state.realtimeNs();
            const expires = record.value.expires_at_unix_ns;
            if (expires > now) try state.sim.jumpRealtime(@intCast(expires - now));
            state.emit("\"name\":\"lease_expired\",\"owner\":\"{s}\",\"token\":{d}", .{
                State.ownerTraceName(record.value.owner_id),
                record.value.fencing_token,
            });
        } else {
            inline for (std.meta.tags(Actor), 0..) |actor, index| {
                if (selected.id == start_ids[index]) {
                    handled = true;
                    const round = try state.alloc.create(Round);
                    round.* = .{
                        .state = state,
                        .actor = actor,
                        .arena = std.heap.ArenaAllocator.init(state.alloc),
                        .client = .{ .state = state, .actor = actor },
                    };
                    state.rounds[index] = round;
                    state.rounds_started[index] += 1;
                    state.emit("\"name\":\"round_start\",\"proc\":\"{s}\",\"round\":{d}", .{ actor.traceName(), state.rounds_started[index] });
                    _ = state.sim.io().async(Round.run, .{round});
                } else if (selected.id == crash_ids[index]) {
                    handled = true;
                    state.crashes += 1;
                    state.rounds[index].?.client.crashed = true;
                    state.emit("\"name\":\"crash\",\"proc\":\"{s}\"", .{actor.traceName()});
                }
            }
        }
        if (!handled) try state.sim.scheduler().executeReady(selected.id, events, allocator);
        state.finishRounds();
        try state.observeHead();
        if (state.trace_failed) return error.ServerlessPublicationTraceWriteFailed;
        try events.emitNamed(allocator, .domain, selected.name, state.max_head);
        return .applied();
    }

    pub fn observe(world: *World, builder: *vopr.observation.Builder, allocator: Allocator) !void {
        const state = world.state;
        try builder.addNamed(allocator, name ++ ".head", @intCast(state.max_head));
        try builder.addNamed(allocator, name ++ ".ingests", @intCast(state.ingests));
        try builder.addNamed(allocator, name ++ ".crashes", @intCast(state.crashes));
        try builder.addNamed(allocator, name ++ ".expiries", @intCast(state.expiries));
        inline for (@typeInfo(Actor).@"enum".field_names, 0..) |field_name, index| {
            try builder.addNamed(allocator, name ++ ".rounds." ++ field_name, @intCast(state.rounds_started[index]));
            try builder.addNamed(allocator, name ++ ".failed." ++ field_name, @intCast(state.rounds_failed[index]));
        }
    }

    pub fn evaluate(world: *World, sink: *vopr.property.Sink, allocator: Allocator) !void {
        const state = world.state;
        try sink.check(allocator, head_durable_id, try state.headDurable());
        try sink.check(allocator, head_monotonic_id, !state.head_regressed);
        try sink.check(allocator, errors_expected_id, !state.unexpected_error);
        try sink.check(allocator, published_id, state.max_head > 0);
    }

    pub fn done(world: *World) bool {
        const state = world.state;
        if (state.ingests < ingest_budget) return false;
        if (!state.pins_expired) return false;
        for (state.rounds, state.rounds_started, round_budget, 0..) |slot, started, budget, index| {
            if (slot != null) return false;
            // With no HEAD the reader cannot start; do not wait for it.
            if (started < budget and !(index == @backingInt(Actor.reader) and state.max_head == 0)) return false;
        }
        return true;
    }
};

pub fn replayToTrace(allocator: Allocator, artifact: *const vopr.trace.Trace, writer: *std.Io.Writer) !vopr.trace.Trace {
    if (!std.mem.eql(u8, artifact.header.scenario, Scenario.name)) return error.UnsupportedDomainScenario;
    var context = Scenario.TraceContext{ .writer = writer };
    return vopr.replay.exactWithContext(Scenario, allocator, artifact, &context);
}
