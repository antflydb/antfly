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

//! A model change selects existing work by its provenance. Source version
//! predicates alone cannot fence a seed-only mutation. Keep one row's point
//! witnesses until admission, without retaining an MVCC lease over inference.
const std = @import("std");
const publication = @import("artifact_publication.zig");
const readiness = @import("artifact_producer_readiness.zig");
const Digest = [32]u8;
const Rotation = @import("types.zig").ModelRotation;

/// A scan retains identifiers only. Its lookahead never owns the next
/// row, including when one oversized first ID fills the entire page.
pub const KeyPage = struct {
    arena: std.mem.Allocator,
    name: []const u8,
    limit: u32,
    remaining: usize = publication.InvocationPage.page_bytes,
    keys: std.ArrayListUnmanaged([]const u8) = .empty,
    more: bool = false,

    pub fn append(self: *KeyPage, key: []const u8) !bool {
        if (self.more) return false;
        const bytes = publication.InvocationPage.retainedBytes(self.name, key);
        if (self.keys.items.len >= self.limit or (self.keys.items.len != 0 and bytes > self.remaining)) {
            self.more = true;
            return false;
        }
        try self.keys.append(self.arena, try self.arena.dupe(u8, key));
        self.remaining -|= bytes;
        return true;
    }

    pub fn visit(ptr: ?*anyopaque, row: @import("types.zig").ScanVisitEntry) !void {
        const self: *KeyPage = @ptrCast(@alignCast(ptr.?));
        if (!try self.append(row.id)) return error.Canceled;
    }
};

/// A replay limit counts visible rows. A range can contain arbitrarily
/// many expired documents or unpublished privacy projections. Keep these
/// point results off the snapshot's transaction-lifetime read cache.
pub const Visibility = struct {
    const Scope = @import("../backend_erased.zig").ReadScope;
    const Txn = @import("../docstore.zig").DocStore.Txn;
    const max_rows = 64;
    const max_bytes = 64 * 1024;
    const Timestamps = struct {
        ids: [max_rows][]const u8 = undefined,
        keys: [max_rows][]const u8 = undefined,
        count: usize = 0,
        bytes: usize = 0,
        retained: usize = 0,
        window: usize = 1,
        scratch: std.heap.ArenaAllocator,
    };

    page: *KeyPage,
    txn: *Txn,
    alloc: std.mem.Allocator,
    now: u64,
    duration: u64,
    keys_only: bool,
    scope: ?Scope = null,
    pending: ?*Timestamps = null,

    pub fn deinit(self: *Visibility) void {
        if (self.scope) |*s| s.close();
        if (self.pending) |batch| {
            batch.scratch.deinit();
            self.alloc.destroy(batch);
        }
    }

    /// Reuse one result scope per protected row or sorted timestamp batch.
    pub fn nextScope(self: *Visibility) !*Scope {
        if (self.scope) |*s| {
            s.reset() catch |err| {
                if (err != error.ReadScopeResetUnsupported) return err;
                s.close();
                self.scope = null;
            };
        }
        if (self.scope == null) self.scope = try self.txn.openReadScope(self.alloc);
        return &self.scope.?;
    }

    pub fn queueTimestamp(self: *Visibility, primary: []const u8, id: []const u8) !bool {
        if (self.pending == null) {
            const batch = try self.alloc.create(Timestamps);
            batch.* = .{ .scratch = .init(self.alloc) };
            self.pending = batch;
        }
        const batch = self.pending.?;
        // The decoder borrows unescaped IDs directly from the primary.
        // Only escaped IDs need storage beyond the timestamp key copy.
        const borrowed = id.ptr == primary[1..].ptr;
        const size = primary.len +| (if (borrowed) 0 else id.len);
        if (batch.bytes +| size > max_bytes and !try self.flush()) return false;
        const a = batch.scratch.allocator();
        // A primary and its timestamp share the escaped owner prefix.
        // Replacing the final kind preserves cursor order, even for NUL IDs.
        const ttl = try a.dupe(u8, primary);
        ttl[ttl.len - 1] = @import("../internal_keys.zig").ttl_kind;
        batch.keys[batch.count] = ttl;
        batch.ids[batch.count] = if (borrowed) ttl[1..][0..id.len] else try a.dupe(u8, id);
        batch.bytes +|= size;
        batch.retained +|= publication.InvocationPage.retainedBytes(self.page.name, id);
        batch.count += 1;
        // A dense range needs only one lookahead, even if the page
        // ended exactly on the preceding batch boundary.
        const full = batch.count > self.page.limit -| self.page.keys.items.len or batch.retained > self.page.remaining;
        if (batch.count == max_rows or batch.bytes >= max_bytes or (full and batch.count >= batch.window)) return self.flush();
        return true;
    }

    pub fn flush(self: *Visibility) !bool {
        const ttl = @import("../ttl.zig");
        if (self.page.more) return false;
        const batch = self.pending orelse return true;
        if (batch.count == 0) return true;
        const scope = try self.nextScope();
        var values: [max_rows]?[]const u8 = undefined;
        try scope.getManySorted(batch.keys[0..batch.count], values[0..batch.count]);
        const before = self.page.keys.items.len;
        for (batch.ids[0..batch.count], values[0..batch.count]) |id, value| {
            if (value) |raw| if (ttl.sourceTimestamp(raw)) |instant| {
                if (ttl.isExpired(instant, self.duration, self.now)) continue;
            };
            if (!try self.page.append(id)) return false;
        }
        // An expired run should still benefit from sorted reads for a
        // one-row page. Never speculate past a protected projection.
        batch.window = if (self.keys_only and before == self.page.keys.items.len) @min(max_rows, 2 * batch.count) else 1;
        batch.count = 0;
        batch.bytes = 0;
        batch.retained = 0;
        if (!batch.scratch.reset(.{ .retain_with_limit = max_bytes })) _ = batch.scratch.reset(.free_all);
        return true;
    }
};

test "content aware OCR model replay bounds long keys before copying the next ID" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const budget = publication.InvocationPage.page_bytes;
    const key = try a.alloc(u8, budget + 1);
    defer a.free(key);
    @memset(key, 'a');
    var initial: KeyPage = .{ .arena = arena.allocator(), .name = "brief", .limit = 100 };
    try std.testing.expect(try initial.append(""));
    // A columnar visitor must stop at the first unadmitted ID. Even
    // a primary fallback cannot advance the cursor beyond it.
    try std.testing.expectError(error.Canceled, KeyPage.visit(&initial, .{ .id = key, .hash = 0 }));
    try std.testing.expect(!try initial.append("short"));
    try std.testing.expect(initial.more and initial.keys.items.len == 1 and initial.keys.items[0].len == 0);
    try std.testing.expect(arena.queryCapacity() < 4096);
    var next: KeyPage = .{ .arena = arena.allocator(), .name = "brief", .limit = 100 };
    try std.testing.expect(try next.append(key));
    try std.testing.expect(!try next.append("z"));
    try std.testing.expect(next.more and next.keys.items.len == 1);
    try std.testing.expectEqualStrings(key, next.keys.items[0]);
}

pub const Guard = struct {
    generation: u64,
    document: []const u8,
    output: []const u8,
    evidence: []const u8,
    marker: ?[]const u8 = null,
    expected: Witness = undefined,
    model_target: ?Digest = null,
    model_generation: u64 = 0,

    const Witness = struct {
        value: ?Digest,
        evidence: ?Digest,
        seed: ?Digest,
        primary: ?u64,
        authority: ?publication.Authority,
        input: ?publication.Position = null,
        artifact: ?publication.Position = null,
    };

    pub fn optional(txn: anytype, key: []const u8) !?[]const u8 {
        return txn.get(key) catch |err| if (err == error.NotFound) null else return err;
    }

    pub fn digest(bytes: ?[]const u8) ?Digest {
        var d: Digest = undefined;
        // The worker observes the same SHA-256 output precondition.
        std.crypto.hash.sha2.Sha256.hash(bytes orelse return null, &d, .{});
        return d;
    }

    pub fn observe(self: *const Guard, a: std.mem.Allocator, txn: anytype, value: ?[]const u8, evidence: ?[]const u8, seed: ?[]const u8) !Witness {
        var observed = try self.observeOrdered(txn, digest(value));
        observed.evidence = digest(evidence);
        observed.seed = digest(seed);
        observed.primary = try readiness.localPrimaryRevision(a, txn, self.document);
        return observed;
    }

    // Ordered workers use source/output positions instead of the local
    // revision and receipt. A hosted page never needs the local write CAS.
    pub fn observeOrdered(self: *const Guard, txn: anytype, output_digest: ?Digest) !Witness {
        var observed: Witness = .{
            .value = output_digest,
            .evidence = null,
            .seed = null,
            .primary = null,
            .authority = try publication.authority(txn),
        };
        if (observed.authority) |owner| {
            observed.input = try publication.inputRevision(txn, owner.namespace, self.document);
            observed.artifact = try publication.artifactRevision(txn, owner.namespace, self.output);
        }
        return observed;
    }

    // Admission and execution are separated by a durable queue. Compare
    // the same source/output revisions at dispatch, including absent and
    // pre-authority outputs. No additional reads or retained payloads.
    fn target(binding: *const Digest, input: ?publication.Position, artifact: ?publication.Position, output: ?Digest) !Digest {
        var h = std.crypto.hash.Blake3.init(.{});
        h.update("antfly-direct-replay-v1\x00");
        h.update(binding);
        for ([_]?publication.Position{ input, artifact }) |pos| {
            h.update(&.{@intFromBool(pos != null)});
            if (pos) |value| h.update(&try value.encode());
        }
        if (output) |bytes| h.update(&bytes);
        var result: Digest = undefined;
        h.final(&result);
        return result;
    }

    // Local revisions and the exact prior provenance let a worker
    // distinguish even a same-bytes seed, edit, or intervening replay.
    pub fn localTarget(self: *const Guard, binding: *const Rotation.Binding) Digest {
        const witness = self.expected;
        return localDigest(.selected, binding, witness.primary, witness.value, witness.evidence, witness.seed);
    }

    fn localDigest(phase: enum { selected, published }, binding: *const Rotation.Binding, primary: ?u64, output: ?Digest, evidence: ?Digest, marker: ?Digest) Digest {
        var h = std.crypto.hash.sha2.Sha256.init(.{});
        h.update("antfly-local-direct-replay-v1\x00");
        h.update(&.{@backingInt(phase)});
        h.update(binding[33..]);
        h.update(&.{@intFromBool(primary != null)});
        if (primary) |revision| {
            var bytes: [8]u8 = undefined;
            std.mem.writeInt(u64, &bytes, revision, .little);
            h.update(&bytes);
        }
        for ([_]?Digest{ output, evidence, marker }) |part| {
            h.update(&.{@intFromBool(part != null)});
            if (part) |bytes| h.update(&bytes);
        }
        var result: Digest = undefined;
        h.final(&result);
        return result;
    }

    /// Borrow the batch keys and prepare the deployment outside the
    /// writer. Validate against one snapshot before dispatch and again
    /// in the same storage transaction as output (or absence).
    pub const Local = struct {
        target: *const Rotation.InvocationTarget,
        binding: Rotation.Binding,
        execution: []const u8,
        output: []const u8,
        state: []const u8,
        marker: []u8,

        pub fn init(a: std.mem.Allocator, request: @import("enrichment/enrichment_types.zig").GeneratedEnrichmentRequest, output: []const u8, state: []const u8) !?Local {
            const selected = request.model_replay_target orelse return null;
            if (selected.epoch != 0) return error.ArtifactPublicationPending;
            const policy = try @import("enrichment/execution_policy.zig").parseExecutionPolicyJson(a, request.execution_json);
            if (policy.invocation_model == null or policy.model_generation != selected.generation or selected.generation == 0)
                return error.ModelReplaySuperseded;
            return .{
                .target = selected,
                .binding = Rotation.activeBinding(Rotation.invocation, request.producer_json, policy),
                .execution = request.execution_json,
                .output = output,
                .state = state,
                .marker = try @import("artifact_seed_chunks.zig").assetKeyAlloc(a, request.doc_key, @import("enrichment/enrichment_types.zig").requestArtifactName(request)),
            };
        }

        pub fn deinit(self: *const Local, a: std.mem.Allocator) void {
            a.free(self.marker);
        }

        pub const Status = union(enum) {
            selected: Digest,
            published: []const u8,
            superseded,
        };

        pub fn status(self: *const Local, a: std.mem.Allocator, txn: anytype, doc: []const u8) !Status {
            const primary = try readiness.localPrimaryRevision(a, txn, doc);
            const marker = digest(try optional(txn, self.marker));
            // Bind the receipt to the exact request and revision, including
            // a primary rewrite that happens to produce identical text.
            const token = localDigest(.published, &self.binding, primary, null, self.target.digest, marker);
            const receipt = @import("enrichment/asset_producer.zig").ModelReceipt;
            const state_bytes = try optional(txn, self.state);
            const completed = if (state_bytes) |bytes| receipt.completedOutput(bytes, &token) else null;
            const evidence = digest(state_bytes);
            const output_bytes = try optional(txn, self.output);
            const output = digest(output_bytes);
            if (completed) |expected| {
                if (std.mem.eql(u8, &expected, &(output orelse return .superseded))) return .{ .published = output_bytes.? };
                return .superseded;
            }
            const selected = localDigest(.selected, &self.binding, primary, output, evidence, marker);
            if (std.mem.eql(u8, &self.target.digest, &selected)) return .{ .selected = token };
            return .superseded;
        }

        pub fn matches(self: *const Local, a: std.mem.Allocator, txn: anytype, doc: []const u8) !bool {
            return try self.status(a, txn, doc) == .selected;
        }
    };

    pub fn selectInvocation(self: *Guard, binding: *const Rotation.Binding) !void {
        self.model_generation = Rotation.generation(binding);
        self.model_target = try target(binding[33..65], self.expected.input, self.expected.artifact, self.expected.value);
    }

    pub fn invocationTarget(self: *const Guard) !Rotation.InvocationTarget {
        const owner = self.expected.authority orelse return error.ArtifactPublicationPending;
        return .{ .digest = self.model_target orelse return error.InvalidBatchRequest, .generation = self.model_generation, .epoch = owner.epoch };
    }

    pub fn matchesInvocation(selected: *const Digest, binding: *const Digest, source: publication.Source, outputs: []const publication.ArtifactSource) !bool {
        if (!source.exists or outputs.len != 1) return false;
        return std.mem.eql(u8, selected, &try target(binding, source.input_position, outputs[0].input_position, outputs[0].content_digest));
    }

    pub fn matchesExtraction(selected: *const Digest, binding: *const Digest, source: publication.Source, guards: []const publication.ArtifactSource) !bool {
        if (guards.len != 2) return false;
        for (guards) |*candidate| {
            if (@import("../internal_keys.zig").isAssetArtifactKey(candidate.key))
                return matchesInvocation(selected, binding, source, &.{candidate.*});
        }
        return false;
    }

    pub fn check(self: *const Guard, a: std.mem.Allocator, store: anytype, generation: u64) !void {
        if (generation != self.generation) return error.EnrichmentSourceChanged;
        var txn = try store.beginProbeTxn();
        defer txn.abort();
        const current = try self.observe(a, &txn, try optional(&txn, self.output), try optional(&txn, self.evidence), if (self.marker) |key| try optional(&txn, key) else null);
        if (!std.meta.eql(current, self.expected)) return error.ModelReplaySuperseded;
    }
};

test "model replay rejects a seed-only change between selection and admission" {
    const Store = struct {
        output: ?[]const u8 = null,
        receipt: ?[]const u8 = null,
        marker: ?[]const u8 = null,
        pub fn beginProbeTxn(self: *@This()) !@This() {
            return self.*;
        }
        pub fn abort(_: *@This()) void {}
        pub fn get(self: *@This(), key: []const u8) error{ NotFound, ReadFailed }![]const u8 {
            if (std.mem.eql(u8, key, "out")) return self.output orelse error.NotFound;
            if (std.mem.eql(u8, key, "proof")) return self.receipt orelse error.NotFound;
            if (std.mem.eql(u8, key, "seed")) return self.marker orelse error.NotFound;
            return error.NotFound;
        }
    };
    const a = std.testing.allocator;
    var store: Store = .{};
    var guard: Guard = .{ .generation = 1, .document = "doc", .output = "out", .evidence = "proof", .marker = "seed" };
    guard.expected = try guard.observe(a, &store, null, null, null);
    try guard.check(a, &store, 1);
    store.output = "same text";
    try std.testing.expectError(error.ModelReplaySuperseded, guard.check(a, &store, 1));
    store.receipt = "generated";
    guard.expected = try guard.observe(a, &store, store.output, store.receipt, null);
    try guard.check(a, &store, 1);
    try std.testing.expectError(error.EnrichmentSourceChanged, guard.check(a, &store, 2));
    store.marker = "manual";
    try std.testing.expectError(error.ModelReplaySuperseded, guard.check(a, &store, 1));
    store.marker = null;
    store.receipt = "new model";
    try std.testing.expectError(error.ModelReplaySuperseded, guard.check(a, &store, 1));
}

test "model replay local journal target checks the exact source, receipt and deployment" {
    const Store = struct {
        revision_key: []const u8,
        revision: [8]u8 = @splat(0),
        output: ?[]const u8 = "unchanged",
        evidence: []const u8 = "prior receipt",
        marker: ?[]const u8 = null,
        pub fn get(self: *@This(), key: []const u8) error{NotFound}![]const u8 {
            if (std.mem.eql(u8, key, "out")) return self.output orelse error.NotFound;
            if (std.mem.eql(u8, key, "state")) return self.evidence;
            if (std.mem.eql(u8, key, self.revision_key)) return &self.revision;
            return self.marker orelse error.NotFound;
        }
    };
    const a = std.testing.allocator;
    var store: Store = .{ .revision_key = try readiness.localPrimaryRevisionKeyAlloc(a, "doc") };
    defer a.free(store.revision_key);
    store.revision[0] = 4;
    const selected: Guard = .{
        .generation = 8,
        .document = "doc",
        .output = "out",
        .evidence = "state",
        .expected = .{
            .value = Guard.digest(store.output),
            .evidence = Guard.digest(store.evidence),
            .primary = 4,
            .seed = null,
            .authority = null,
        },
    };
    const binding = Rotation.withGeneration(Rotation.bindRole(Rotation.invocation, "old", "recipe", "", "", "", "next"), 9);
    var target: Rotation.InvocationTarget = .{ .digest = selected.localTarget(&binding), .generation = 9, .epoch = 0 };
    const request: @import("enrichment/enrichment_types.zig").GeneratedEnrichmentRequest = .{
        .kind = .asset,
        .index_name = "",
        .artifact_name = "brief",
        .doc_key = "doc",
        .source_field = "body",
        .producer_json = "recipe",
        .execution_json = "{\"invocation_model\":\"next\",\"model_generation\":9}",
        .model_replay_target = &target,
    };
    const replay = (try Guard.Local.init(a, request, "out", "state")).?;
    defer replay.deinit(a);
    try std.testing.expect(try replay.matches(a, &store, "doc"));
    store.revision[0] = 5;
    try std.testing.expect(!try replay.matches(a, &store, "doc"));
    store.revision[0] = 4;
    store.output = null;
    try std.testing.expect(!try replay.matches(a, &store, "doc"));
    store.output = "unchanged";
    store.marker = "manual";
    try std.testing.expect(!try replay.matches(a, &store, "doc"));
    store.marker = null;
    store.evidence = "new receipt";
    try std.testing.expect(!try replay.matches(a, &store, "doc"));
    store.evidence = "prior receipt";
    const command = try replay.status(a, &store, "doc");
    var receipt = @import("enrichment/asset_producer.zig").ModelReceipt{};
    store.evidence = receipt.encodeReplay(&@as(Digest, @splat(4)), @splat(8), "unchanged", command.selected);
    try std.testing.expectEqualStrings("unchanged", (try replay.status(a, &store, "doc")).published);
    try std.testing.expect(!try replay.matches(a, &store, "doc"));
    store.output = "replacement";
    try std.testing.expect(try replay.status(a, &store, "doc") == .superseded);
    store.output = "unchanged";
    store.revision[0] = 6;
    try std.testing.expect(try replay.status(a, &store, "doc") == .superseded);
    target.generation = 10;
    try std.testing.expectError(error.ModelReplaySuperseded, Guard.Local.init(a, request, "out", "state"));
    target.epoch = 1;
    try std.testing.expectError(error.ArtifactPublicationPending, Guard.Local.init(a, request, "out", "state"));
}

test "content aware OCR direct replay refuses superseded source, output and invocation before provider dispatch" {
    const input: publication.Position = .{ .raft = .{ .term = 1, .index = 10 } };
    const next: publication.Position = .{ .raft = .{ .term = 1, .index = 11 } };
    const model: Digest = @splat(4);
    const output: Digest = @splat(7);
    const original = try Guard.target(&model, input, null, output);
    var source: publication.Source = .{ .document_key = "doc", .timestamp = 1, .content_digest = @splat(5), .input_position = input };
    var observed = [_]publication.ArtifactSource{.{ .key = "brief", .content_digest = output, .source_index = 0, .input_position = null }};
    try std.testing.expect(try Guard.matchesInvocation(&original, &model, source, &observed));
    try std.testing.expect(!try Guard.matchesInvocation(&original, &@as(Digest, @splat(8)), source, &observed));
    observed[0].content_digest = @splat(6);
    try std.testing.expect(!try Guard.matchesInvocation(&original, &model, source, &observed));
    observed[0].content_digest = output;
    observed[0].input_position = next;
    try std.testing.expect(!try Guard.matchesInvocation(&original, &model, source, &observed));
    observed[0].input_position = null;
    source.input_position = next;
    try std.testing.expect(!try Guard.matchesInvocation(&original, &model, source, &observed));

    const a = std.testing.allocator;
    const root = try @import("../internal_keys.zig").artifactNamedPrefixAlloc(a, "doc", "asset", "pages");
    defer a.free(root);
    var guards = [_]publication.ArtifactSource{ observed[0], .{ .key = root, .content_digest = output, .input_position = null, .source_index = 0 } };
    try std.testing.expect(!try Guard.matchesExtraction(&original, &model, source, &guards));
    source.input_position = input;
    try std.testing.expect(try Guard.matchesExtraction(&original, &model, source, &guards));
    guards[1].input_position = next;
    try std.testing.expect(!try Guard.matchesExtraction(&original, &model, source, &guards));
    guards[1].input_position = null;
    guards[1].content_digest = @splat(6);
    try std.testing.expect(!try Guard.matchesExtraction(&original, &model, source, &guards));
}
