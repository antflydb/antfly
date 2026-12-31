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

//! Moving a DAG ledger as part of an ordered two-parent merge.
//! The sender stays behind the reversible range seal. The receiver's
//! ledger remains private until its successor and expanded range commit.
const std = @import("std");
const A = std.mem.Allocator;
const dag = @import("../../graph/dag_authority.zig");
const handoff = dag.AuthorityHandoff;
const inventory = @import("artifact_inventory.zig");
const contract = @import("merge_contract.zig");
const Scope = contract.TimelineMergeScope;
const Copy = contract.TimelineCopy;
const bytes = @import("online_source_contract.zig").namespaceBytes;
const Namespace = @import("doc_identity_namespace.zig").Namespace;
const Publication = handoff.Publication;
const Digest = dag.Digest;

const Pull = union(enum) {
    manifest,
    rows: handoff.Timeline.Request,
};
const Frame = union(enum) {
    manifest: Publication,
    rows: handoff.Timeline.Step,
};

const pending_key = "\x00\x00__metadata__:statement-merge-dag-v1";
const Pending = struct {
    pin: Digest,
    attempt: @FieldType(@FieldType(Copy, "state"), "copy_attempt"),
    publication: Publication,
    // Each rollback page is itself an ordered command. Once rollback starts
    // no old continuation or completion can use the private ledger.
    retiring: ?u8 = null,

    fn read(a: A, txn: anytype, scope: Scope) !?Pending {
        const raw = txn.get(pending_key) catch |err| if (err == error.NotFound) return null else return err;
        const saved = try parse(Pending, a, raw);
        _ = try saved.publication.fence();
        const cut = saved.publication.manifests[0].cut;
        if (cut.transition != scope.transition or !std.meta.eql(cut.donor, bytes(scope.dagOwner(.donor))) or
            !std.meta.eql(cut.receiver, bytes(scope.dagOwner(.receiver)))) return error.MergeCopyFenced;
        return saved;
    }

    fn require(self: Pending, copy: Copy) !void {
        if (!std.meta.eql(copy.donor_copy, self.pin) or
            !std.meta.eql(copy.state.copy_attempt, self.attempt)) return error.MergeCopyFenced;
    }

    fn store(self: Pending, a: A, txn: anytype) !void {
        const raw = try encode(a, self);
        defer a.free(raw);
        try txn.put(pending_key, raw);
    }

    fn remaining(self: Pending, scratch: A, txn: anytype) !?Pull {
        if (self.retiring != null) return error.MergeCopyFenced;
        for (self.publication.manifests, 0..) |manifest, i| {
            const status = try handoff.Receiver.status(txn, manifest);
            if (status.activated) return error.MergeCopyFenced;
            if (!std.meta.eql(status.progress, manifest.final)) {
                return .{ .rows = .{
                    .ordinal = @intCast(i),
                    .expected = status.progress,
                    .after = try handoff.Receiver.exportCursor(scratch, txn, manifest),
                    .offset = if (status.partial) |part| part.received else 0,
                } };
            }
            if (status.partial != null) return error.InvalidMergeCheckpoint;
        }
        return null;
    }
};

fn encode(a: A, value: anytype) ![]u8 {
    const encoded = try std.json.Stringify.valueAlloc(a, value, .{});
    errdefer a.free(encoded);
    if (encoded.len > Copy.max_dag_page_bytes) return error.InvalidMergePage;
    return encoded;
}

fn parse(comptime T: type, scratch: A, raw: []const u8) !T {
    if (raw.len == 0 or raw.len > Copy.max_dag_page_bytes) return error.InvalidMergePage;
    return std.json.parseFromSliceLeaky(T, scratch, raw, .{ .duplicate_field_behavior = .@"error", .ignore_unknown_fields = false }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => error.InvalidMergePage,
    };
}

fn cutFor(txn: anytype, query: contract.TimelineMergeQuery, domain: inventory.BoundDagDomain) !handoff.Cut {
    const donor = bytes(query.scope.dagOwner(.donor));
    if (!std.meta.eql(domain.authority_namespace, donor)) return error.GraphConstraintOwnerChanged;
    const state = try dag.Storage.requireActive(txn, domain.id);
    return .{
        .domain = domain.id,
        .transition = query.scope.transition,
        .donor = donor,
        .receiver = bytes(query.scope.dagOwner(.receiver)),
        .catalog_incarnation = query.incarnation,
        .owner_epoch = state.owner_epoch,
        .revision = state.revision,
    };
}

/// Run inside the same immutable read as the enrollment check. The initial
/// digest commits one complete manifest per domain. Subsequent requests
/// scan only the requested page against the same sealed parent.
pub fn describeDonor(a: A, work: A, txn: anytype, query: contract.TimelineMergeQuery, cohort: *contract.TimelineCohort) !void {
    var arena = std.heap.ArenaAllocator.init(work);
    defer arena.deinit();
    const scratch = arena.allocator();
    const donor = bytes(query.scope.donor);
    const domains = try inventory.boundDagDomains(scratch, txn, donor);
    if (domains.len == 0 or domains.len > 64) return error.InvalidMergeCheckpoint;
    if (query.ledger == .export_page) {
        const pull = try parse(Pull, scratch, query.ledger.export_page);
        if (pull == .rows) {
            if (pull.rows.ordinal >= domains.len) return error.InvalidMergePage;
            const cut = try cutFor(txn, query, domains[pull.rows.ordinal]);
            const step = try handoff.Timeline.exportStep(scratch, txn, cut, pull.rows);
            cohort.ledger_page = try encode(a, Frame{ .rows = step });
            return;
        }
    }
    const catalog = try inventory.load(scratch, txn) orelse return error.GraphConstraintNotReady;
    defer catalog.deinit();
    const manifests = try scratch.alloc(handoff.Manifest, domains.len);
    for (manifests, domains) |*manifest, domain| {
        manifest.* = try handoff.Timeline.manifest(work, txn, try cutFor(txn, query, domain));
    }
    const publication = Publication{
        .catalog_semantics = catalog.value.command.binding.semantic_digest,
        .manifests = manifests,
    };
    cohort.ledger = (try publication.fence()).snapshot;
    if (query.ledger == .export_page) cohort.ledger_page = try encode(a, Frame{ .manifest = publication });
}

pub fn describeReceiver(a: A, txn: anytype, query: contract.TimelineMergeQuery, copy: Copy, cohort: *contract.TimelineCohort) !void {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const saved = try Pending.read(scratch, txn, query.scope) orelse {
        cohort.ledger_request = try encode(a, @as(Pull, .manifest));
        return;
    };
    try saved.require(copy);
    if (!std.meta.eql(saved.publication.manifests[0].cut.catalog_incarnation, query.incarnation))
        return error.InvalidMergeCheckpoint;
    if (try saved.remaining(scratch, txn)) |pull| {
        cohort.ledger_request = try encode(a, pull);
    } else {
        cohort.ledger = (try saved.publication.fence()).snapshot;
    }
}

/// The preflight and follower decoder both enter here, under the ordered
/// checkpoint transaction. No page has an independent publication path.
/// Preflight supplies the catalog incarnation and binds the first manifest
/// to the already copied rows. Replay verifies the same signed commitment
/// before accepting the complete copy, without consulting a live catalog.
pub fn stage(a: A, txn: anytype, copy: Copy, receiver: Namespace, raw: []const u8, incarnation: ?Digest) !?Digest {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const scope = copy.scope(receiver);
    const frame = try parse(Frame, scratch, raw);
    const prior = try Pending.read(scratch, txn, scope);
    const saved = switch (frame) {
        .manifest => |publication| blk: {
            if (prior != null) return error.MergeCopyFenced;
            break :blk Pending{ .pin = copy.donor_copy, .attempt = copy.state.copy_attempt, .publication = publication };
        },
        .rows => |step| blk: {
            if (step == .begin) return error.InvalidMergePage;
            const held = prior orelse return error.MergeCopyFenced;
            try held.require(copy);
            const next = try held.remaining(scratch, txn) orelse return error.MergeCopyFenced;
            const ordinal = switch (step) {
                .begin => unreachable,
                inline else => |page| page.domain_index,
            };
            if (ordinal != next.rows.ordinal) return error.MergeCopyFenced;
            break :blk held;
        },
    };
    const publication = saved.publication;
    const fence = try publication.fence();
    const cut = publication.manifests[0].cut;
    if (incarnation) |expected| if (!std.meta.eql(expected, cut.catalog_incarnation)) return error.InvalidMergeCheckpoint;
    if (cut.transition != scope.transition or !std.meta.eql(cut.donor, bytes(scope.dagOwner(.donor)))) return error.InvalidMergeCheckpoint;
    const import = handoff.Import{
        .publication = publication,
        .final_cut_digest = copy.donor_copy,
        .step = switch (frame) {
            .manifest => .begin,
            .rows => |step| step,
        },
    };
    try import.validate(bytes(scope.dagOwner(.receiver)), fence);
    const catalog = try inventory.load(scratch, txn) orelse return error.GraphConstraintNotReady;
    defer catalog.deinit();
    try inventory.requireDagHandoffCatalog(scratch, txn, catalog.value.command, bytes(receiver), publication, cut.donor);
    try inventory.stageDagLedger(scratch, txn, import, true);
    if (prior != null) return null;
    try saved.store(scratch, txn);
    return fence.snapshot;
}

/// Return the commitment only after all pages and any oversized rows have
/// been ordered. An old sender cannot substitute a different enrollment.
pub fn verified(scratch: A, txn: anytype, copy: Copy, receiver: Namespace) !Digest {
    const saved = try Pending.read(scratch, txn, copy.scope(receiver)) orelse return error.InvalidMergeCheckpoint;
    try saved.require(copy);
    if (try saved.remaining(scratch, txn) != null) return error.InvalidMergeCheckpoint;
    const catalog = try inventory.load(scratch, txn) orelse return error.GraphConstraintNotReady;
    defer catalog.deinit();
    try inventory.requireDagHandoffCatalog(scratch, txn, catalog.value.command, bytes(receiver), saved.publication, bytes(copy.scope(receiver).dagOwner(.donor)));
    return (try saved.publication.fence()).snapshot;
}

/// Return true only once every reserved domain has been removed. The caller
/// keeps the ordinary copy cursor until then, including across a restart.
pub fn rollback(a: A, txn: anytype, copy: Copy, receiver: Namespace) !bool {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var held = try Pending.read(scratch, txn, copy.scope(receiver)) orelse return true;
    try held.require(copy);
    const index = held.retiring orelse 0;
    if (index >= held.publication.manifests.len) return error.InvalidMergeCheckpoint;
    const done = try handoff.Receiver.discardTimelinePage(a, txn, held.publication.manifests[index]);
    held.retiring = index + @as(u8, @intFromBool(done));
    if (held.retiring.? == held.publication.manifests.len) {
        try txn.delete(pending_key);
        return true;
    }
    try held.store(scratch, txn);
    return false;
}

/// Apply the same producer switch at each surviving range as part of
/// installing the verified successor. No range accepts a new statement
/// between its old seal and this write.
pub fn install(a: A, txn: anytype, local: Namespace, scope: Scope, copy: ?Copy) !void {
    const donor = bytes(scope.dagOwner(.donor));
    const receiver = bytes(scope.dagOwner(.receiver));
    const here = bytes(local);
    try scope.validate();
    if (local.table_id != scope.donor.table_id) return error.InvalidTimelineOwner;
    if (copy) |held| {
        if (!std.meta.eql(held.scope(local), scope)) return error.InvalidTimelineOwner;
    }
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const bound = try inventory.dagMergeSourceForTransition(scratch, txn, here, scope.transition, donor, receiver, .ordered);
    if (bound) |source| {
        if (!source.enrollment.matchesMerge(scope.dagOwner(.donor), scope.dagOwner(.receiver))) return error.GraphConstraintOwnerChanged;
        if (std.meta.eql(source.key, donor) or (std.meta.eql(source.key, receiver) != (copy != null)))
            return error.InvalidTimelineOwner;
    }
    if (bound == null or !std.meta.eql(bound.?.enrollment.authority_namespace, donor)) {
        if (txn.get(pending_key)) |_| return error.MergeCopyFenced else |err| if (err != error.NotFound) return err;
        return;
    }
    const catalog = try inventory.load(scratch, txn) orelse return error.GraphConstraintNotReady;
    defer catalog.deinit();
    if (copy) |held| {
        _ = try verified(scratch, txn, held, local);
        const saved = (try Pending.read(scratch, txn, scope)) orelse return error.InvalidMergeCheckpoint;
        for (saved.publication.manifests) |manifest| try handoff.Receiver.activate(scratch, txn, manifest);
        try txn.delete(pending_key);
    }
    try inventory.rebindDagAuthority(scratch, txn, catalog.value.command, here, donor, receiver);
}
