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
        if (!self.more) _ = try self.append(row.id);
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
    try std.testing.expect(!try initial.append(key));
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
