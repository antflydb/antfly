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

//! Receiver-local producer completion summaries. Primary/dependency mutations
//! enroll exact document revisions atomically. Only current native witnesses
//! settle requirements; queue admission and replay EOF never grant completion.
//! Status uses point reads. Migration and verification use bounded fair pages.
const std = @import("std");
const publication = @import("artifact_publication.zig");
const completion = @import("artifact_completion_progress.zig");
const keys = @import("../internal_keys.zig");
const Manager = @import("catalog/index_manager.zig").IndexManager;
// v2 rebuilds summaries that older unfenced maintenance could undercount.
// These are derived caches; primary obligations and publication receipts stay authoritative.
const legacy_registry_key = "\x00\x00__artifact_publication__:producer-readiness:registry";
const legacy_pending_prefix = "\x00\x00__artifact_publication__:producer-readiness:pending:";
const legacy_count_prefix = "\x00\x00__artifact_publication__:producer-readiness:count:";
const registry_key = "\x00\x00__artifact_publication__:producer-readiness:v2:registry";
const enrollment_key = "\x00\x00__artifact_publication__:producer-readiness:v2:enrollment";
const revision_prefix = "\x00\x00__artifact_publication__:producer-readiness:v2:revision:";
const pending_prefix = "\x00\x00__artifact_publication__:producer-readiness:v2:pending:";
const count_prefix = "\x00\x00__artifact_publication__:producer-readiness:v2:count:";
const max_requirement_bytes = 1024 * 1024;
const max_cursor_bytes = publication.max_cursor_bytes;

const State = struct {
    raw: []u8,
    authority: publication.Authority,
    root: u128,
    // Enrollment high-water mark at the start of a verification sweep.
    // This is a scheduling hint only. Each witness still fences its own row.
    revision: u64,
    baseline: bool,
    requirements: []const u8,
    cursor: []const u8,
    work_cursor: []const u8,
    bound: []const u8,
    fn deinit(self: State, alloc: std.mem.Allocator) void {
        alloc.free(self.raw);
    }
};
fn load(alloc: std.mem.Allocator, txn: anytype) !?State {
    return loadAt(alloc, txn, registry_key);
}
fn loadAt(alloc: std.mem.Allocator, txn: anytype, key: []const u8) !?State {
    const borrowed = txn.get(key) catch |err| if (err == error.NotFound) return null else return err;
    const compact = std.mem.eql(u8, key, enrollment_key);
    const maximum = 144 + max_requirement_bytes + (if (compact) @as(usize, 0) else 3 * max_cursor_bytes);
    if (borrowed.len < 144 or borrowed.len > maximum or !std.mem.eql(u8, borrowed[0..4], "APR1") or borrowed[76] > 1) return error.ArtifactCatalogCorrupt;
    var checksum: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(borrowed[0 .. borrowed.len - 32], &checksum, .{});
    if (!std.mem.eql(u8, &checksum, borrowed[borrowed.len - 32 ..])) return error.ArtifactCatalogCorrupt;
    const n: usize = std.mem.readInt(u32, borrowed[80..84], .little);
    const c: usize = std.mem.readInt(u32, borrowed[84..88], .little);
    const w: usize = std.mem.readInt(u32, borrowed[88..92], .little);
    const b: usize = std.mem.readInt(u32, borrowed[92..96], .little);
    if (compact and (c != 0 or w != 0 or b != 0 or std.mem.readInt(u64, borrowed[68..76], .little) != 0)) return error.ArtifactCatalogCorrupt;
    if (n > max_requirement_bytes / 32 or c > max_cursor_bytes or w > max_cursor_bytes or b > max_cursor_bytes or borrowed.len != 144 + n * 32 + c + w + b) return error.ArtifactCatalogCorrupt;
    const raw = try alloc.dupe(u8, borrowed);
    const end = 112 + n * 32;
    return .{ .raw = raw, .authority = .{ .namespace = raw[4..28].*, .epoch = std.mem.readInt(u64, raw[28..36], .little), .catalog_digest = raw[36..68].* }, .revision = std.mem.readInt(u64, raw[68..76], .little), .baseline = raw[76] == 1, .root = std.mem.readInt(u128, raw[96..112], .little), .requirements = raw[112..end], .cursor = raw[end .. end + c], .work_cursor = raw[end + c .. end + c + w], .bound = raw[end + c + w .. end + c + w + b] };
}
fn store(alloc: std.mem.Allocator, txn: anytype, state: State) !void {
    return storeAt(alloc, txn, registry_key, state);
}
fn storeEnrollment(alloc: std.mem.Allocator, txn: anytype, state: State) !void {
    var compact = state;
    compact.revision = 0;
    compact.cursor = "";
    compact.work_cursor = "";
    compact.bound = "";
    return storeAt(alloc, txn, enrollment_key, compact);
}
fn storeAt(alloc: std.mem.Allocator, txn: anytype, key: []const u8, state: State) !void {
    if (state.requirements.len > max_requirement_bytes or state.cursor.len > max_cursor_bytes or state.work_cursor.len > max_cursor_bytes or state.bound.len > max_cursor_bytes) return error.InvalidBatchRequest;
    const raw = try alloc.alloc(u8, 144 + state.requirements.len + state.cursor.len + state.work_cursor.len + state.bound.len);
    defer alloc.free(raw);
    @memset(raw, 0);
    @memcpy(raw[0..4], "APR1");
    @memcpy(raw[4..28], &state.authority.namespace);
    std.mem.writeInt(u64, raw[28..36], state.authority.epoch, .little);
    @memcpy(raw[36..68], &state.authority.catalog_digest);
    std.mem.writeInt(u64, raw[68..76], state.revision, .little);
    raw[76] = @intFromBool(state.baseline);
    std.mem.writeInt(u32, raw[80..84], @intCast(state.requirements.len / 32), .little);
    std.mem.writeInt(u32, raw[84..88], @intCast(state.cursor.len), .little);
    std.mem.writeInt(u32, raw[88..92], @intCast(state.work_cursor.len), .little);
    std.mem.writeInt(u32, raw[92..96], @intCast(state.bound.len), .little);
    std.mem.writeInt(u128, raw[96..112], state.root, .little);
    var offset: usize = 112;
    for ([_][]const u8{ state.requirements, state.cursor, state.work_cursor, state.bound }) |part| {
        @memcpy(raw[offset..][0..part.len], part);
        offset += part.len;
    }
    std.crypto.hash.sha2.Sha256.hash(raw[0..offset], raw[offset..][0..32], .{});
    try txn.put(key, raw);
}
fn scopedPrefix(comptime prefix: []const u8, authority: publication.Authority, root: u128) [prefix.len + 48]u8 {
    var out: [prefix.len + 48]u8 = undefined;
    @memcpy(out[0..prefix.len], prefix);
    @memcpy(out[prefix.len..][0..24], &authority.namespace);
    std.mem.writeInt(u64, out[prefix.len + 24 ..][0..8], authority.epoch, .big);
    std.mem.writeInt(u128, out[prefix.len + 32 ..][0..16], root, .big);
    return out;
}
fn counterKey(authority: publication.Authority, root: u128, requirement: [32]u8) [count_prefix.len + 80]u8 {
    var out: [count_prefix.len + 80]u8 = undefined;
    @memcpy(out[0 .. count_prefix.len + 48], &scopedPrefix(count_prefix, authority, root));
    @memcpy(out[out.len - 32 ..], &requirement);
    return out;
}
fn count(txn: anytype, key: []const u8) !u64 {
    const raw = txn.get(key) catch |err| if (err == error.NotFound) return error.ArtifactCatalogCorrupt else return err;
    if (raw.len != 8) return error.ArtifactCatalogCorrupt;
    return std.mem.readInt(u64, raw[0..8], .little);
}
fn putNumber(txn: anytype, key: []const u8, value: u64) !void {
    var raw: [8]u8 = undefined;
    std.mem.writeInt(u64, &raw, value, .little);
    try txn.put(key, &raw);
}
fn optionalRevision(txn: anytype, key: []const u8) !?u64 {
    const raw = txn.get(key) catch |err| if (err == error.NotFound) return null else return err;
    if (raw.len != 8) return error.ArtifactCatalogCorrupt;
    return std.mem.readInt(u64, raw[0..8], .little);
}

/// Called from the same mutation transaction as the existing work registry.
pub fn mark(alloc: std.mem.Allocator, txn: anytype, authority: publication.Authority, document: []const u8) !void {
    const state = (try loadAt(alloc, txn, enrollment_key)) orelse return;
    defer state.deinit(alloc);
    if (!std.meta.eql(state.authority, authority)) return; // Next epoch needs its own baseline.
    if (try @import("merge_state.zig").retainedAfterRollback(alloc, txn, document)) return;
    // Enrollment never reads or rewrites potentially huge scan checkpoints.
    const revision_key = scopedPrefix(revision_prefix, authority, state.root);
    const revision = std.math.add(u64, try count(txn, &revision_key), 1) catch return error.ResourceLimitExceeded;
    try putNumber(txn, &revision_key, revision);
    const prefix = scopedPrefix(pending_prefix, authority, state.root);
    var i: usize = 0;
    while (i < state.requirements.len) : (i += 32) {
        const id = state.requirements[i..][0..32].*;
        const selected = try std.mem.concat(alloc, u8, &.{ &prefix, &id, document });
        defer alloc.free(selected);
        if (try optionalRevision(txn, selected) == null) {
            const counter = counterKey(authority, state.root, id);
            try putNumber(txn, &counter, std.math.add(u64, try count(txn, &counter), 1) catch return error.ResourceLimitExceeded);
        }
        try putNumber(txn, selected, revision);
    }
}

pub fn matchesDurableCatalog(txn: anytype, plan: *const Manager.WritePlanSnapshot, authority: publication.Authority) !bool {
    // The plan serializes empty catalogs, while a durable empty catalog may
    // have no record. Bind authority to the exact stored bytes and independently
    // prove that the pinned plan represents those definitions.
    const catalogs = try @import("artifact_inventory.zig").catalogs(txn);
    return plan.matchesArtifactInventory(catalogs) and std.mem.eql(u8, &catalogs.digest(), &authority.catalog_digest);
}

fn register(alloc: std.mem.Allocator, store_handle: anytype, root: u128, plan: *const Manager.WritePlanSnapshot) !void {
    const requirements = if (plan.completion_plan) |*value| value else return;
    // A steady-state witness page needs no writer to rediscover an immutable
    // enrollment. Recheck authority and the pinned catalog in the same cut,
    // and repeat the checks under the writer when enrollment is needed.
    {
        var read = try store_handle.beginReadTxnWithBlockCacheAdmission(.transient);
        defer read.abort();
        const authority = (try publication.authority(&read)) orelse return;
        if (try loadAt(alloc, &read, enrollment_key)) |current| {
            defer current.deinit(alloc);
            if (std.meta.eql(current.authority, authority) and current.root == root) {
                if (!try matchesDurableCatalog(&read, plan, authority)) return error.ArtifactCatalogDrift;
                return;
            }
        }
    }
    var txn = try store_handle.beginWriteTxn();
    errdefer txn.abort();
    const authority = (try publication.authority(&txn)) orelse {
        txn.abort();
        return;
    };
    if (!try matchesDurableCatalog(&txn, plan, authority)) return error.ArtifactCatalogDrift;
    if (try loadAt(alloc, &txn, enrollment_key)) |current| {
        defer current.deinit(alloc);
        if (std.meta.eql(current.authority, authority) and current.root == root) {
            txn.abort();
            return;
        }
    }
    var ids: std.ArrayList(u8) = .empty;
    defer ids.deinit(alloc);
    for (requirements.nodes) |node| if (node.kind == .generated or node.kind == .unit_children) {
        try ids.appendSlice(alloc, &node.id);
        try putNumber(&txn, &counterKey(authority, root, node.id), 0);
    };
    // Fixed upper bound makes migration finite under continued inserts. All
    // writes after registration enroll debt even behind the census cursor.
    const bound = blk: {
        var cursor = try txn.openPhysicalCursorAdapter();
        defer cursor.close();
        var last = try cursor.seekAtOrBefore(&.{keys.user_namespace + 1});
        if (last) |row| if (row.key.len != 0 and row.key[0] == keys.user_namespace + 1) {
            last = try cursor.prev();
        };
        const borrowed = if (last) |row| if (row.key.len != 0 and row.key[0] == keys.user_namespace) row.key else "" else "";
        // Own the boundary and close the transaction's cursor before mutation.
        break :blk try alloc.dupe(u8, borrowed);
    };
    defer alloc.free(bound);
    const initial: State = .{ .raw = &.{}, .authority = authority, .root = root, .revision = 0, .baseline = ids.items.len == 0 or bound.len == 0, .requirements = ids.items, .cursor = "", .work_cursor = "", .bound = bound };
    try store(alloc, &txn, initial);
    try storeEnrollment(alloc, &txn, initial);
    try putNumber(&txn, &scopedPrefix(revision_prefix, authority, root), 0);
    try txn.commit();
}

fn baselinePage(alloc: std.mem.Allocator, store_handle: anytype) !void {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var read = try store_handle.beginReadTxnWithBlockCacheAdmission(.transient);
    defer read.abort();
    const before = (try load(a, &read)) orelse return;
    if (before.baseline) return;
    var cursor = try read.openPhysicalCursorAdapter();
    defer cursor.close();
    var entry = try cursor.seekAtOrAfter(if (before.cursor.len == 0) &.{keys.user_namespace} else before.cursor);
    if (entry) |row| if (std.mem.eql(u8, row.key, before.cursor)) {
        entry = try cursor.next();
    };
    var docs: std.ArrayList([]const u8) = .empty;
    var next = before.cursor;
    var visited: usize = 0;
    var bytes: usize = 0;
    const deadline = @import("antfly_platform").time.monotonicNs() +| 2 * std.time.ns_per_ms;
    while (entry) |row| {
        if (std.mem.order(u8, row.key, before.bound) == .gt) {
            entry = null;
            break;
        }
        if (visited != 0 and (visited >= 64 or bytes >= 64 * 1024 or @import("antfly_platform").time.monotonicNs() >= deadline)) break;
        if (keys.isStoredSourceRowKey(row.key)) try docs.append(a, (try keys.decodeStoredSourceRowKeyAlloc(a, row.key)) orelse return error.ArtifactCatalogCorrupt);
        next = try a.dupe(u8, row.key);
        bytes +|= row.key.len;
        visited += 1;
        entry = try cursor.next();
    }
    var txn = try store_handle.beginWriteTxn();
    errdefer txn.abort();
    var current = (try load(a, &txn)) orelse return error.ArtifactCatalogDrift;
    if (!std.meta.eql((try publication.authority(&txn)), @as(?publication.Authority, current.authority)) or !std.meta.eql(current.authority, before.authority) or current.root != before.root or current.baseline or !std.mem.eql(u8, current.cursor, before.cursor)) {
        txn.abort();
        return;
    }
    for (docs.items) |doc| try mark(a, &txn, current.authority, doc);
    current = (try load(a, &txn)).?;
    current.cursor = if (entry == null) "" else next;
    current.baseline = entry == null;
    try store(a, &txn, current);
    if (current.baseline) try storeEnrollment(a, &txn, current);
    try txn.commit();
}

/// Retire obsolete derived summaries in bounded pages, including one oversized
/// identity. The caller supplies the same write admission as primary enrollment.
pub fn collectLegacyPage(alloc: std.mem.Allocator, store_handle: anytype) !void {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var retired: std.ArrayList([]const u8) = .empty;
    {
        var read = try store_handle.beginReadTxnWithBlockCacheAdmission(.transient);
        defer read.abort();
        const registry_exists = if (read.get(legacy_registry_key)) |_| true else |err| switch (err) {
            error.NotFound => false,
            else => return err,
        };
        if (registry_exists) try retired.append(a, legacy_registry_key);
        var bytes: usize = 0;
        var visited: usize = 0;
        const deadline = @import("antfly_platform").time.monotonicNs() +| 2 * std.time.ns_per_ms;
        for ([_][]const u8{ legacy_pending_prefix, legacy_count_prefix }) |prefix| {
            var cursor = try read.openPhysicalCursorAdapter();
            defer cursor.close();
            var entry = try cursor.seekAtOrAfter(prefix);
            while (entry) |row| {
                if (!std.mem.startsWith(u8, row.key, prefix)) break;
                if (visited != 0 and (visited >= 128 or bytes >= 64 * 1024 or row.key.len > 64 * 1024 - bytes or @import("antfly_platform").time.monotonicNs() >= deadline)) break;
                try retired.append(a, try a.dupe(u8, row.key));
                bytes +|= row.key.len;
                visited += 1;
                entry = try cursor.next();
            }
        }
    }
    if (retired.items.len == 0) return;
    var write = try store_handle.beginWriteTxn();
    errdefer write.abort();
    for (retired.items) |key| write.delete(key) catch |err| switch (err) {
        error.NotFound => {},
        else => return err,
    };
    try write.commit();
}

fn sweepRevision(txn: anytype, state: State) !u64 {
    if (state.work_cursor.len != 0) return state.revision;
    return count(txn, &scopedPrefix(revision_prefix, state.authority, state.root));
}

fn advanceSweep(txn: anytype, state: *State, start: u64, next: []const u8) !bool {
    state.work_cursor = next;
    state.revision = start;
    if (next.len != 0) return true;
    // mark() may have re-enrolled a row behind the cursor, including while
    // the final page was being verified. Give it another sweep without
    // waiting for the idle poll. A stable, unresolved sweep still backs off.
    return try sweepRevision(txn, state.*) != start;
}

pub fn advance(alloc: std.mem.Allocator, store_handle: anytype, root: u128, plan: *const Manager.WritePlanSnapshot) !bool {
    return advanceWithUnitTurn(alloc, store_handle, root, plan, null);
}

/// Verification already discovers which documents are waiting for another
/// unit control page. Hand at most one key to the full maintenance turn
/// without retaining a witness, transaction or catalog reference.
pub fn advanceWithUnitTurn(alloc: std.mem.Allocator, store_handle: anytype, root: u128, plan: *const Manager.WritePlanSnapshot, unit_turn: ?*@import("artifact_producer_scheduler.zig").Scheduler.UnitTurn) !bool {
    {
        var read = try store_handle.beginReadTxn();
        defer read.abort();
        if (try publication.authority(&read) == null) return false;
    }
    try collectLegacyPage(alloc, store_handle);
    var identity: [16]u8 = undefined;
    std.mem.writeInt(u128, &identity, root, .big);
    _ = try @import("artifact_producer_obligations.zig").collectObsoleteEpochPageForIdentity(alloc, store_handle, pending_prefix, 48, max_cursor_bytes + 48, &identity);
    _ = try @import("artifact_producer_obligations.zig").collectObsoleteEpochPageForIdentity(alloc, store_handle, count_prefix, 48, 48, &identity);
    _ = try @import("artifact_producer_obligations.zig").collectObsoleteEpochPageForIdentity(alloc, store_handle, revision_prefix, 16, 16, &identity);
    try register(alloc, store_handle, root, plan);
    try baselinePage(alloc, store_handle);
    const requirements = if (plan.completion_plan) |*value| value else return false;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const Item = struct { key: []const u8, revision: u64, witness: ?completion.StreamVerifier.Witness };
    var items: std.ArrayList(Item) = .empty;
    defer for (items.items) |*item| if (item.witness) |*witness| witness.deinit();
    var before: State = undefined;
    var start_revision: u64 = undefined;
    var next: []const u8 = "";
    var blocked: [32][]const u8 = undefined;
    var blocked_count: usize = 0;
    {
        var read = try store_handle.beginReadTxnWithBlockCacheAdmission(.transient);
        defer read.abort();
        before = (try load(a, &read)) orelse return false;
        if (before.root != root or !std.meta.eql(try publication.authority(&read), @as(?publication.Authority, before.authority))) return error.ArtifactCatalogDrift;
        start_revision = try sweepRevision(&read, before);
        const prefix = scopedPrefix(pending_prefix, before.authority, before.root);
        var cursor = try read.openPhysicalCursorAdapter();
        defer cursor.close();
        var entry = try cursor.seekAtOrAfter(if (before.work_cursor.len == 0) &prefix else before.work_cursor);
        if (entry) |row| if (std.mem.eql(u8, row.key, before.work_cursor)) {
            entry = try cursor.next();
        };
        var verifier: completion.StreamVerifier = .{ .plan = plan };
        const deadline = @import("antfly_platform").time.monotonicNs() +| 2 * std.time.ns_per_ms;
        var bytes: usize = 0;
        while (entry) |row| {
            if (!std.mem.startsWith(u8, row.key, &prefix)) {
                entry = null;
                break;
            }
            if (items.items.len != 0 and (items.items.len >= blocked.len or bytes >= 64 * 1024 or @import("antfly_platform").time.monotonicNs() >= deadline)) break;
            if (row.key.len < prefix.len + 32) return error.ArtifactCatalogCorrupt;
            const id = row.key[prefix.len..][0..32];
            const node = for (requirements.nodes) |*node| {
                if (std.mem.eql(u8, &node.id, id)) break node;
            } else return error.ArtifactCatalogDrift;
            const selected = try a.dupe(u8, row.key);
            const revision = (try optionalRevision(&read, selected)).?;
            const witness = verifier.verify(a, &read, root, selected[prefix.len + 32 ..], node) catch |err| switch (err) {
                // A missing coverage-validation baseline (no protocol-16
                // authority activation has run `artifact_producer_validation.begin`
                // yet, e.g. a lower-protocol row with no witness to
                // discover) is the same "not yet ready" shape as a pending
                // publication, not a corruption: every other witness-style
                // catch in this subsystem already tolerates it alongside
                // these two (artifact_completion_progress.zig's `verify`/
                // `discover` callers, artifact_chunk_publication.zig's
                // fence binds, enrichment_runtime.zig's readiness checks).
                // This was the one witness-pending catch site missing it,
                // which turned an ordinary pending census into a hard
                // failure instead of backing off.
                error.ArtifactPublicationPending, error.ArtifactCoverageBaselinePending, error.EnrichmentSourceChanged => null,
                else => return err,
            };
            try items.append(a, .{ .key = selected, .revision = revision, .witness = witness });
            if (unit_turn != null and verifier.blocked_unit != null) {
                blocked[blocked_count] = selected[prefix.len + 32 ..];
                blocked_count += 1;
            }
            next = selected;
            bytes +|= row.key.len;
            entry = try cursor.next();
        }
        if (entry == null) next = "";
    }
    if (items.items.len == 0 and before.work_cursor.len == 0) return !before.baseline;
    var txn = try store_handle.beginWriteTxn();
    errdefer txn.abort();
    var current = (try load(a, &txn)) orelse return error.ArtifactCatalogDrift;
    if (current.root != root or !std.meta.eql(current.authority, before.authority) or !std.meta.eql((try publication.authority(&txn)), @as(?publication.Authority, current.authority))) return error.ArtifactCatalogDrift;
    var settled = false;
    for (items.items) |item| if (item.witness) |witness| {
        if (try optionalRevision(&txn, item.key) != item.revision) continue;
        witness.requireCurrent(&txn, root) catch |err| switch (err) {
            error.ArtifactPublicationPending, error.EnrichmentSourceChanged, error.ArtifactCatalogDrift => {
                std.log.debug("producer source readiness witness changed before commit: {s}", .{@errorName(err)});
                continue;
            },
            else => return err,
        };
        settled = (try settle(&txn, current.authority, current.root, item.key, item.revision)) or settled;
    };
    const more = try advanceSweep(&txn, &current, start_revision, next);
    try store(a, &txn, current);
    try txn.commit();
    // The keys live in this page's arena. Copy a hint only after the
    // mandatory bookkeeping has committed and released the writer.
    if (unit_turn) |turn| turn.capture(alloc, before.authority, blocked[0..blocked_count]);
    return settled or more or !current.baseline;
}

pub fn pending(alloc: std.mem.Allocator, store_handle: anytype, root: u128) !bool {
    var txn = try store_handle.beginReadTxn();
    defer txn.abort();
    const authority = (try publication.authority(&txn)) orelse return false;
    const state = (try loadAt(alloc, &txn, enrollment_key)) orelse return true;
    defer state.deinit(alloc);
    if (!std.meta.eql(state.authority, authority) or state.root != root or !state.baseline) return true;
    var i: usize = 0;
    while (i < state.requirements.len) : (i += 32) {
        if (try count(&txn, &counterKey(authority, root, state.requirements[i..][0..32].*)) != 0) return true;
    }
    return false;
}

/// A receiver can observe a pending row in the same snapshot as a stream
/// witness. Its key and revision stay local to the prepared page. Neither the
/// proposer nor a previous receiver can supply evidence for this root.
pub const PendingRow = struct {
    key: []const u8,
    revision: u64,

    pub fn capture(arena: std.mem.Allocator, txn: anytype, authority: publication.Authority, root: u128, requirement: [32]u8, document: []const u8) !?PendingRow {
        const prefix = scopedPrefix(pending_prefix, authority, root);
        const key = try std.mem.concat(arena, u8, &.{ &prefix, &requirement, document });
        const revision = (try optionalRevision(txn, key)) orelse return null;
        return .{ .key = key, .revision = revision };
    }

    /// The caller has checked every witness against this writer. A concurrent
    /// enrollment leaves its new debt for the next local verification page.
    pub fn settleVerified(self: PendingRow, txn: anytype, authority: publication.Authority, root: u128) !bool {
        return settle(txn, authority, root, self.key, self.revision);
    }
};

// Call only after revalidating a native completion witness.
fn settle(txn: anytype, authority: publication.Authority, root: u128, selected: []const u8, revision: u64) !bool {
    return removePending(txn, authority, root, selected, revision);
}

/// The matching rollback is the authority to drop enrollment, independently
/// of whether this source had already reached a terminal outcome.
pub fn withdrawRetained(alloc: std.mem.Allocator, txn: anytype, authority: publication.Authority, document: []const u8) !void {
    if (!try @import("merge_state.zig").retainedAfterRollback(alloc, txn, document)) return error.MergeRangeStateMismatch;
    const state = (try loadAt(alloc, txn, enrollment_key)) orelse return;
    defer state.deinit(alloc);
    if (!std.meta.eql(state.authority, authority)) return;
    const prefix = scopedPrefix(pending_prefix, authority, state.root);
    var i: usize = 0;
    while (i < state.requirements.len) : (i += 32) {
        const selected = try std.mem.concat(alloc, u8, &.{ &prefix, state.requirements[i..][0..32], document });
        defer alloc.free(selected);
        if (try optionalRevision(txn, selected)) |revision| {
            if (!try removePending(txn, authority, state.root, selected, revision)) return error.ArtifactCatalogDrift;
        }
    }
}

fn removePending(txn: anytype, authority: publication.Authority, root: u128, selected: []const u8, revision: u64) !bool {
    if (try optionalRevision(txn, selected) != revision) return false;
    const prefix = scopedPrefix(pending_prefix, authority, root);
    if (!std.mem.startsWith(u8, selected, &prefix) or selected.len < prefix.len + 32) return error.ArtifactCatalogCorrupt;
    const counter = counterKey(authority, root, selected[prefix.len..][0..32].*);
    try putNumber(txn, &counter, std.math.sub(u64, try count(txn, &counter), 1) catch return error.ArtifactCatalogCorrupt);
    try txn.delete(selected);
    return true;
}

/// Dependency closure comes from the pinned completion plan. A graph failure
/// cannot block text whose producer requirements have already settled.
pub fn sourceComplete(alloc: std.mem.Allocator, txn: anytype, plan: *const Manager.WritePlanSnapshot, root: u128, artifact: []const u8, inputs_empty: bool) !bool {
    return sourcesComplete(alloc, txn, plan, root, &.{artifact}, inputs_empty, null);
}

/// Conjunction of sourceComplete for every generated requirement. Global
/// serving/inspection needs every producer, so no per-source dependency
/// closure is necessary: validate the shared authority once and each counter
/// once. Keep sourceComplete for consumers needing only one producer closure.
pub fn allSourcesComplete(alloc: std.mem.Allocator, txn: anytype, plan: *const Manager.WritePlanSnapshot, root: u128, inputs_empty: bool, budget: ?*@import("artifact_scan_budget.zig").Budget) !bool {
    const requirements = if (plan.completion_plan) |*value| value else return false;
    if (budget) |b| {
        try b.check();
        if (requirements.nodes.len > b.max_visits -| b.visits) return error.ResourceBudgetExceeded;
    }
    const state = try loadAt(alloc, txn, enrollment_key);
    defer if (state) |value| value.deinit(alloc);
    if (state == null and inputs_empty) return true;
    var authority_checked = false;
    for (requirements.nodes) |node| {
        if (budget) |b| try b.consume(node.artifact.len +| node.embedding.len +| node.upstream.len +| @sizeOf(@TypeOf(node)));
        if (node.kind != .generated and node.kind != .unit_children) continue;
        if (node.artifact.len == 0 and node.embedding.len == 0) continue;
        const current = state orelse return false;
        if (!authority_checked) {
            if (!current.baseline or current.root != root) return false;
            if (!try matchesDurableCatalog(txn, plan, current.authority)) return false;
            if (!std.meta.eql((try publication.authority(txn)), @as(?publication.Authority, current.authority))) return false;
            authority_checked = true;
        }
        if (try count(txn, &counterKey(current.authority, current.root, node.id)) != 0) return false;
    }
    if (budget) |b| try b.check();
    return true;
}

/// Build the union of requested producer dependencies in O(nodes + edges + roots).
/// Borrowed names and map storage belong to the caller's scratch allocator.
fn sourceClosure(scratch: std.mem.Allocator, requirements: *const @import("artifact_completion_plan.zig").Plan, artifacts: []const []const u8, budget: ?*@import("artifact_scan_budget.zig").Budget) !std.StringHashMapUnmanaged(bool) {
    const Link = struct { upstream: []const u8, next: ?usize };
    var heads: std.StringHashMapUnmanaged(usize) = .empty;
    var links: std.ArrayList(Link) = .empty;
    for (requirements.nodes) |node| {
        if (budget) |b| try b.consume(@sizeOf(@TypeOf(node)) +| node.artifact.len +| node.embedding.len +| node.upstream.len);
        if (node.upstream.len == 0) continue;
        for ([_][]const u8{ node.artifact, node.embedding }, 0..) |name, position| {
            if (position == 1 and std.mem.eql(u8, name, node.artifact)) continue;
            const head = try heads.getOrPut(scratch, name);
            const previous: ?usize = if (head.found_existing) head.value_ptr.* else null;
            try links.append(scratch, .{ .upstream = node.upstream, .next = previous });
            head.value_ptr.* = links.items.len - 1;
        }
    }
    var relevant: std.StringHashMapUnmanaged(bool) = .empty;
    var work: std.ArrayList([]const u8) = .empty;
    for (artifacts) |artifact| {
        if (budget) |b| try b.consume(artifact.len);
        const found = try relevant.getOrPut(scratch, artifact);
        if (!found.found_existing) {
            found.value_ptr.* = false;
            try work.append(scratch, artifact);
        }
    }
    while (work.pop()) |name| {
        var next = heads.get(name);
        while (next) |position| {
            const link = links.items[position];
            if (budget) |b| try b.consume(link.upstream.len);
            const found = try relevant.getOrPut(scratch, link.upstream);
            if (!found.found_existing) {
                found.value_ptr.* = false;
                try work.append(scratch, link.upstream);
            }
            next = link.next;
        }
    }
    return relevant;
}

/// Check only the producer closure consumed by this read. Catalog, authority,
/// baseline and root fences remain shared; sibling producer debt is irrelevant.
pub fn sourcesComplete(alloc: std.mem.Allocator, txn: anytype, plan: *const Manager.WritePlanSnapshot, root: u128, artifacts: []const []const u8, inputs_empty: bool, budget: ?*@import("artifact_scan_budget.zig").Budget) !bool {
    return checkSources(alloc, txn, plan, root, artifacts, inputs_empty, budget, false);
}

/// Replica repair needs affirmative publication evidence for each declared
/// source. Ordinary reads also support authored inputs without a producer.
pub fn replicaSourcesComplete(alloc: std.mem.Allocator, txn: anytype, plan: *const Manager.WritePlanSnapshot, root: u128, artifacts: []const []const u8) !bool {
    if (artifacts.len == 0) return false;
    for (artifacts) |name| if (name.len == 0) return false;
    return checkSources(alloc, txn, plan, root, artifacts, false, null, true);
}

fn checkSources(alloc: std.mem.Allocator, txn: anytype, plan: *const Manager.WritePlanSnapshot, root: u128, artifacts: []const []const u8, inputs_empty: bool, budget: ?*@import("artifact_scan_budget.zig").Budget, comptime require_producer: bool) !bool {
    const requirements = if (plan.completion_plan) |*value| value else return false;
    if (budget) |b| try b.check();
    var arena = std.heap.ArenaAllocator.init(@import("antfly_platform").allocator.reclaimingScratch(alloc));
    defer arena.deinit();
    const relevant = try sourceClosure(arena.allocator(), requirements, artifacts, budget);
    const state = try loadAt(alloc, txn, enrollment_key);
    defer if (state) |value| value.deinit(alloc);
    if (state == null and inputs_empty) return true;
    var authority_checked = false;
    for (requirements.nodes) |node| {
        if (budget) |b| try b.consume(node.id.len +| node.artifact.len +| node.embedding.len);
        if (node.kind != .generated and node.kind != .unit_children) continue;
        if (!relevant.contains(node.artifact) and !relevant.contains(node.embedding)) continue;
        const current = state orelse return false;
        if (!authority_checked) {
            if (!current.baseline or current.root != root) return false;
            if (!try matchesDurableCatalog(txn, plan, current.authority)) return false;
            if (!std.meta.eql((try publication.authority(txn)), @as(?publication.Authority, current.authority))) return false;
            authority_checked = true;
        }
        if (try count(txn, &counterKey(current.authority, current.root, node.id)) != 0) return false;
        if (require_producer) {
            if (relevant.getPtr(node.artifact)) |matched| matched.* = true;
            if (relevant.getPtr(node.embedding)) |matched| matched.* = true;
        }
    }
    if (require_producer) {
        for (artifacts) |name| if (!(relevant.get(name) orelse false)) return false;
    }
    if (budget) |b| try b.check();
    return true;
}

/// Direct consumers and inline chunkers inherit the private unit namespace
/// of their producer. Ordinary source receipts count primary documents.
pub fn localGroupConfiguration(plan: *const Manager.WritePlanSnapshot, source: []const u8) ?@import("group_sources.zig").Digest {
    if (plan.local_coverage.grouped_outputs.count() == 0) return null;
    const requirements = if (plan.completion_plan) |*value| value else return null;
    return plan.local_coverage.grouped_outputs.get(localSourceOwner(requirements, source));
}

// Local producers use the existing generation-fenced outcome writer, but
// each direct source needs its own tuple: an upstream or sibling outcome
// cannot discharge the final consumer's work.
pub fn localScopeAlloc(alloc: std.mem.Allocator, index: []const u8, artifact: []const u8, plan: *const Manager.WritePlanSnapshot) ![]u8 {
    return localScopeAllocWithBudget(alloc, index, artifact, plan, null);
}

/// Live consumers already have the exact writer's scope. Status-only and
/// standalone plans derive it from the same definitions in plan order.
pub fn localScopeAllocWithBudget(alloc: std.mem.Allocator, index: []const u8, artifact: []const u8, plan: *const Manager.WritePlanSnapshot, budget: ?*@import("artifact_scan_budget.zig").Budget) ![]u8 {
    const requirements = if (plan.completion_plan) |*value| value else return error.ArtifactCatalogDrift;
    if (budget) |b| try b.check();
    if (try plan.local_coverage.scopeFor(requirements, index, artifact, budget)) |scope| {
        if (budget) |b| try b.consume(scope.len);
        return alloc.dupe(u8, scope);
    }
    return localScopeForRequirements(alloc, index, artifact, requirements, &plan.local_coverage, budget);
}

fn localScopeForRequirements(alloc: std.mem.Allocator, index: []const u8, artifact: []const u8, requirements: *const @import("artifact_completion_plan.zig").Plan, coverage: *const LocalCoverage, budget: ?*@import("artifact_scan_budget.zig").Budget) ![]u8 {
    if (budget) |b| try b.consume(index.len +| artifact.len);
    if (budget) |b| if (requirements.nodes.len > b.max_visits -| b.visits) return error.ResourceBudgetExceeded;
    var arena = std.heap.ArenaAllocator.init(@import("antfly_platform").allocator.reclaimingScratch(alloc));
    defer arena.deinit();
    const scratch = arena.allocator();
    const relevant = try sourceClosure(scratch, requirements, &.{artifact}, budget);
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly:local-source-completion:v2:");
    for (requirements.nodes) |node| {
        if (budget) |b| try b.consume(node.id.len +| node.artifact.len +| node.embedding.len);
        if (node.kind != .generated and node.kind != .unit_children) continue;
        if (!relevant.contains(node.artifact) and !relevant.contains(node.embedding)) continue;
        hash.update(&node.id);
        // Label inputs may be stored vectors without an executable embedding
        // template. Even a live embedding identifies only the field on each
        // chunk, not the document input that produced those chunks.
        if (node.generated_kind == .asset and node.upstream.len != 0) {
            if (coverage.label_inputs.getPtr(node.upstream)) |recipe| hash.update(recipe);
        }
    }
    if (budget) |b| try b.check();
    var digest: [32]u8 = undefined;
    hash.final(&digest);
    return std.mem.concat(alloc, u8, &.{ index, "\x00producer-source:", artifact, "\x00", &digest });
}
pub fn localScopeIndex(scope: []const u8) []const u8 {
    return scope[0 .. std.mem.indexOf(u8, scope, "\x00producer-source:") orelse scope.len];
}
/// Primary replay revision for local producers. Identity creation generations
/// fence delete/recreate, but deliberately do not advance on an overwrite.
const primary_revision_prefix = "\x00\x00__source_primary_revision__:";

pub fn localPrimaryRevisionKeyAlloc(alloc: std.mem.Allocator, document: []const u8) ![]u8 {
    return std.mem.concat(alloc, u8, &.{ primary_revision_prefix, document });
}
pub fn localPrimaryRevision(alloc: std.mem.Allocator, txn: anytype, document: []const u8) !?u64 {
    var small: [256]u8 = undefined;
    if (document.len > small.len - primary_revision_prefix.len) {
        const key = try localPrimaryRevisionKeyAlloc(alloc, document);
        defer alloc.free(key);
        return optionalRevision(txn, key);
    }
    const key = small[0 .. primary_revision_prefix.len + document.len];
    @memcpy(key[0..primary_revision_prefix.len], primary_revision_prefix);
    @memcpy(key[primary_revision_prefix.len..], document);
    return optionalRevision(txn, key);
}

pub const local_receipt_revision_prefix = "\x00\x00__source_completion_revision__:";

pub fn localReceiptRevisionKeyAlloc(alloc: std.mem.Allocator, marker: []const u8) ![]u8 {
    return std.mem.concat(alloc, u8, &.{ local_receipt_revision_prefix, marker });
}

/// One outcome tuple per scope. All normal writers take three point
/// reads. A partial source tuple is never interpreted as zero. Recovery
/// scans a bounded page, and a writer touching that scope also advances
/// a small page. Changes below the next key adjust the counted prefix in
/// the same transaction. Later keys will be read on a subsequent page.
/// No unrelated journal traffic can restart a count.
pub const OutcomeCounts = struct {
    const Outcome = @import("execution_resources.zig").DerivedCoverageOutcome;
    const outcomes = std.meta.tags(Outcome);
    const Totals = [outcomes.len]u64;
    const CounterKeys = [outcomes.len][]const u8;
    const Budget = @import("artifact_scan_budget.zig").Budget;
    const header = 32 + @sizeOf(Totals);

    counters: CounterKeys,
    before: [outcomes.len]?u64,
    totals: Totals = @splat(0),
    progress: []const u8 = "",
    prior: ?[]const u8 = null,
    next: ?[]u8 = null,

    pub fn keysAlloc(a: std.mem.Allocator, scope: []const u8, generation: u64) !CounterKeys {
        var result: CounterKeys = undefined;
        var n: usize = 0;
        errdefer for (result[0..n]) |key| a.free(key);
        for (outcomes, &result) |outcome, *key| {
            key.* = try keys.derivedCoverageOutcomeCountKeyAlloc(a, scope, generation, @tagName(outcome));
            n += 1;
        }
        return result;
    }

    pub fn readCounters(txn: anytype, counters: CounterKeys) !@This() {
        var result = @This(){ .counters = counters, .before = undefined };
        for (counters, &result.before, &result.totals) |key, *previous, *total| {
            const raw = txn.get(key) catch |err| if (err == error.NotFound) null else return err;
            previous.* = if (raw) |value| try keys.decodeDerivedCoverageOutcomeCount(value) else null;
            total.* = previous.* orelse 0;
        }
        return result;
    }

    pub fn complete(self: *const @This()) bool {
        return std.mem.indexOfScalar(?u64, &self.before, null) == null;
    }

    fn checksum(self: *const @This(), payload: []const u8) [32]u8 {
        var hash = std.crypto.hash.Blake3.init(.{});
        var bytes: [8]u8 = undefined;
        for (self.before) |item| {
            if (item) |n| {
                hash.update(&.{1});
                hash.update(keys.encodeDerivedCoverageOutcomeCount(&bytes, n));
            } else hash.update(&.{0});
        }
        // The raw next marker includes the entire scope and generation.
        hash.update(payload);
        var digest: [32]u8 = undefined;
        hash.final(&digest);
        return digest;
    }

    fn resumeKey(self: *@This(), prefix: []const u8) []const u8 {
        const raw = self.prior orelse return prefix;
        if (raw.len <= header or !std.mem.startsWith(u8, raw[header..], prefix) or
            !std.mem.eql(u8, raw[0..32], &self.checksum(raw[32..]))) return prefix;
        for (&self.totals, 0..) |*total, i| total.* = std.mem.readInt(u64, raw[32 + i * 8 ..][0..8], .little);
        return raw[header..];
    }

    pub fn scan(a: std.mem.Allocator, txn: anytype, scope: []const u8, generation: u64, deadline: ?u64) !?@This() {
        var result = try readCounters(txn, try keysAlloc(a, scope, generation));
        if (result.complete()) return null;
        if (!try result.advanceCount(a, txn, .{ .deadline_ns = deadline })) return null;
        return result;
    }

    /// Caller owns the local coverage guard and scratch storage. The
    /// existing aggregate migration has no paged owner, so fill any legacy
    /// gaps there in a single pass, preserving all maintained values.
    pub fn fillMissing(self: *@This(), a: std.mem.Allocator, txn: anytype, source_specific: bool) !void {
        _ = try self.advanceCount(a, txn, if (source_specific) .{ .max_visits = 8, .max_bytes = 8192 } else null);
    }

    fn advanceCount(self: *@This(), a: std.mem.Allocator, txn: anytype, limits: ?Budget) !bool {
        const siblings = try keys.derivedCoverageRecountKeys(a, self.counters[@backingInt(Outcome.produced)]);
        const prefix = siblings.prefix;
        var budget = limits orelse Budget{};
        if (limits != null) {
            self.progress = siblings.progress;
            const raw = txn.get(self.progress) catch |err| if (err == error.NotFound) null else return err;
            if (raw) |value| self.prior = try a.dupe(u8, value);
            self.totals = @splat(0);
        }
        var cursor = if (@hasDecl(@TypeOf(txn.*), "openPhysicalCursorAdapter"))
            try txn.openPhysicalCursorAdapter()
        else
            try txn.openCursor();
        defer cursor.close();
        var row = try cursor.seekAtOrAfter(self.resumeKey(prefix));
        while (row) |item| : (row = try cursor.next()) {
            if (!std.mem.startsWith(u8, item.key, prefix)) break;
            if (limits != null and budget.exhausted()) {
                const raw = try a.alloc(u8, header + item.key.len);
                @memcpy(raw[header..], item.key);
                self.next = raw;
                break;
            }
            const outcome = std.meta.stringToEnum(Outcome, item.value) orelse return error.InvalidDerivedCoverageOutcome;
            const i = @backingInt(outcome);
            if (limits != null or self.before[i] == null) self.totals[i] += 1;
            budget.visit(item.key.len +| item.value.len);
        }
        // A brand new source has no markers and needs no setup write.
        return budget.visits != 0 or self.prior != null;
    }

    pub fn apply(self: *@This(), marker: []const u8, previous: ?Outcome, target: ?Outcome) !void {
        if (self.next) |raw| if (!std.mem.lessThan(u8, marker, raw[header..])) return;
        if (previous) |old| {
            const total = &self.totals[@backingInt(old)];
            if (total.* == 0) return error.InvalidDerivedCoverageCounter;
            total.* -= 1;
        }
        if (target) |new| self.totals[@backingInt(new)] +|= 1;
    }

    pub fn write(self: *const @This(), txn: anytype) !void {
        if (self.next) |raw| {
            for (self.totals, 0..) |total, i| std.mem.writeInt(u64, raw[32 + i * 8 ..][0..8], total, .little);
            raw[0..32].* = self.checksum(raw[32..]);
            try txn.put(self.progress, raw);
        } else {
            var bytes: [8]u8 = undefined;
            for (self.counters, self.totals, self.before) |key, total, old| {
                if (old != total) try txn.put(key, keys.encodeDerivedCoverageOutcomeCount(&bytes, total));
            }
            if (self.prior != null) try txn.delete(self.progress);
        }
    }

    /// A concurrent scope mutation always advances its cursor or publishes
    /// a complete tuple. Check both in the writer before installing a page
    /// scanned outside the guard. No retained transaction is needed.
    pub fn stage(self: *const @This(), txn: anytype) !bool {
        const current = try readCounters(txn, self.counters);
        if (!std.meta.eql(self.before, current.before)) return false;
        const raw = txn.get(self.progress) catch |err| if (err == error.NotFound) null else return err;
        if (self.prior) |prior| {
            if (!std.mem.eql(u8, prior, raw orelse return false)) return false;
        } else if (raw != null) return false;
        try self.write(txn);
        return true;
    }
};

/// Source paths for the same document share one live primary revision
/// at this read cut. Look it up lazily so missing markers cost one probe.
pub const LocalReceiptCheck = struct {
    document: []const u8,
    primary: ?u64 = null,

    pub fn current(self: *@This(), alloc: std.mem.Allocator, txn: anytype, revision_key: []const u8) !bool {
        const revision = txn.get(revision_key) catch |err| if (err == error.NotFound) return false else return err;
        if (revision.len != 8) return error.InvalidDerivedCoverageOutcome;
        const sequence = std.mem.readInt(u64, revision[0..8], .little);
        if (sequence == 0) return false;
        if (self.primary == null) {
            const identity = @import("doc_identity.zig");
            const ordinal = try identity.lookupOrdinalTxn(alloc, txn, self.document) orelse return false;
            const state = try identity.lookupStateTxn(txn, ordinal) orelse return false;
            if (!state.isLive()) return false;
            // Untouched older documents have no primary stamp.
            self.primary = try localPrimaryRevision(alloc, txn, self.document) orelse state.created_generation;
        }
        return sequence >= self.primary.?;
    }
};

/// Direct consumers of each published output, compiled with the provider
/// definitions. A parent publishes its inline chunkers, but a downstream
/// generator or embedding must settle its own output. All retained bytes
/// belong to the immutable completion plan's arena.
pub const LocalCoverage = struct {
    const Plan = @import("artifact_completion_plan.zig").Plan;
    pub const Target = struct {
        index: []const u8,
        generation: u64,
        source: []const u8,
        scope: ?[]const u8,
        multiple_sources: bool,
    };
    const BindingPlan = @import("enrichment/context_sources.zig").BindingPlan;
    pub const Projection = struct {
        context_plan: ?*const BindingPlan = null,
        targets: []const Target = &.{},
        text_indexes: [][]u8 = &.{},
        feeds_graph: bool = false,
        needs_inventory: bool = false,
    };
    const Route = struct {
        context_plan: ?*const BindingPlan = null,
        ordinal: ?u32 = null,
        vector_indexes: std.ArrayList([]const u8) = .empty,
        feeds_graph: bool = false,
        needs_inventory: bool = false,
        targets: std.ArrayList(Target) = .empty,
    };
    by_producer: std.StringHashMapUnmanaged(Route) = .empty,
    label_inputs: std.StringHashMapUnmanaged([32]u8) = .empty,
    // Only grouped catalogs allocate this map. Keys borrow the pinned templates.
    grouped_outputs: std.StringHashMapUnmanaged(@import("group_sources.zig").Digest) = .empty,

    has_inventory: bool = false,

    pub fn needsInventory(self: *const @This(), name: []const u8) bool {
        if (!self.has_inventory) return false;
        const route = self.by_producer.getPtr(name) orelse return false;
        return route.needs_inventory;
    }

    fn scopeFor(self: *const @This(), plan: *const Plan, index: []const u8, source: []const u8, budget: ?*@import("artifact_scan_budget.zig").Budget) !?[]const u8 {
        const route = self.by_producer.getPtr(localSourceOwner(plan, source)) orelse return null;
        for (route.targets.items) |target| {
            if (budget) |b| try b.consume(target.index.len +| target.source.len);
            if (std.mem.eql(u8, source, target.source) and std.mem.eql(u8, index, target.index)) return target.scope;
        }
        return null;
    }

    pub fn targetsFor(self: *const @This(), plan: *const Manager.WritePlanSnapshot, request: @import("enrichment/enrichment_types.zig").GeneratedEnrichmentRequest) ![]const Target {
        return (try self.projectionFor(plan, request)).targets;
    }

    pub fn projectionFor(self: *const @This(), plan: *const Manager.WritePlanSnapshot, request: @import("enrichment/enrichment_types.zig").GeneratedEnrichmentRequest) !Projection {
        const name = @import("enrichment/enrichment_types.zig").requestArtifactName(request);
        const route = self.by_producer.getPtr(name) orelse {
            // A standalone asset can run without any projection. Its local
            // writer checks the producer recipe in the storage transaction.
            // Chunks require a live plan entry even for vector-only cleanup.
            if (request.kind == .asset and request.context_sources_json.len == 0) return .{};
            return error.EnrichmentSourceChanged;
        };
        // Check the actual recipe on every publication. Usually there is
        // one candidate. If several definitions share an output, fall back
        // to the plan's canonical lookup.
        const ordinal = resolved: {
            if (route.ordinal) |candidate| {
                if (@import("artifact_producer_input.zig").sameDefinition(request, plan.generated_templates[candidate])) break :resolved candidate;
            }
            const requirements = if (plan.completion_plan) |*value| value else return error.ArtifactCatalogDrift;
            const node = requirements.providerFor(request) catch return error.EnrichmentSourceChanged;
            break :resolved node.template orelse return error.ArtifactCatalogDrift;
        };
        return .{
            .targets = route.targets.items,
            .text_indexes = plan.generated_templates[ordinal].consumer_indexes,
            .feeds_graph = route.feeds_graph,
            .needs_inventory = route.needs_inventory,
            .context_plan = if (route.ordinal == ordinal) route.context_plan else null,
        };
    }

    pub fn init(manager: *const Manager, plan: *Plan, templates: []const @import("enrichment/enrichment_types.zig").GeneratedEnrichmentRequest) !@This() {
        var result: @This() = .{};
        if (plan.providers.len == 0) return result;
        // Bind only the selected embedding and its named chunker. A sibling
        // embedding over the same chunks cannot invalidate these labels.
        for (templates) |template| {
            if (template.group_artifact_name.len != 0) {
                const output = @import("enrichment/enrichment_types.zig").generatedOutputName(template);
                const entry = try result.grouped_outputs.getOrPut(plan.arena.allocator(), output);
                if (entry.found_existing and !std.mem.eql(u8, entry.value_ptr, &template.group_configuration)) return error.ArtifactCatalogDrift;
                entry.value_ptr.* = template.group_configuration;
            }
            const name = template.upstream_artifact_name;
            if (template.kind != .asset or name.len == 0 or plan.enrichment_kinds.get(name) != .embedding or result.label_inputs.contains(name)) continue;
            var embedding = (manager.getEnrichment(.embedding, name) orelse continue).*;
            var chunk = (manager.getEnrichment(.chunk, embedding.source_artifact_name) orelse continue).*;
            // Operational policy is independent of producer identity.
            embedding.execution_json = "";
            chunk.execution_json = "";
            const encoded = try std.json.Stringify.valueAlloc(manager.alloc, .{ embedding, chunk }, .{});
            defer manager.alloc.free(encoded);
            var recipe: [32]u8 = undefined;
            std.crypto.hash.Blake3.hash(encoded, &recipe, .{});
            try result.label_inputs.putNoClobber(plan.arena.allocator(), name, recipe);
        }
        for (manager.text_indexes.items) |entry| {
            if (entry.source_artifact_names.len != 0) {
                for (entry.source_artifact_names) |source|
                    try result.add(plan, entry.config, source, entry.source_artifact_names.len);
            } else if (entry.chunk_name) |source| {
                try result.add(plan, entry.config, source, 1);
            } else {
                // Legacy default full-text indexes have only an aggregate.
                for (manager.enrichments.items) |*producer| if (try producer.declaresDefaultText(manager.alloc))
                    try result.add(plan, entry.config, producer.name, 0);
            }
        }
        for (manager.graph_indexes.items) |entry| {
            for (entry.artifact_sources) |source|
                try result.add(plan, entry.config, source.artifact_name, entry.artifact_sources.len);
        }
        for (plan.nodes) |node| {
            if (node.kind != .generated or (node.generated_kind != .asset and node.generated_kind != .chunk_text)) continue;
            const ordinal = node.template orelse return error.ArtifactCatalogDrift;
            // A vector-only chunker can still withdraw stored rows. Keep a
            // definition even when there is no text or graph receipt.
            const name = @import("enrichment/enrichment_types.zig").requestArtifactName(templates[ordinal]);
            const declaration = templates[ordinal].context_sources_json;
            // An unindexed contextual asset still publishes dependency
            // state and must match its full pinned declaration.
            const route = result.by_producer.getPtr(name) orelse blk: {
                if (node.generated_kind != .chunk_text and templates[ordinal].consumer_indexes.len == 0 and declaration.len == 0) continue;
                const added = try result.by_producer.getOrPut(plan.arena.allocator(), name);
                added.value_ptr.* = .{};
                break :blk added.value_ptr;
            };
            route.ordinal = ordinal;
            route.context_plan = if (declaration.len == 0) null else BindingPlan.compile(&plan.arena, manager.alloc, declaration) catch |err| switch (err) {
                error.OutOfMemory => return err,
                // Malformed legacy declarations must fail only their own requests.
                else => null,
            };
        }
        // A transcript reads the chunk inventory directly. Vector labels
        // reach the same inventory through their selected embedding.
        for (templates) |template| {
            const name = template.upstream_artifact_name;
            if (template.kind != .asset or name.len == 0) continue;
            const chunks = switch (plan.enrichment_kinds.get(name) orelse continue) {
                .chunk => name,
                .embedding => (manager.getEnrichment(.embedding, name) orelse continue).source_artifact_name,
                .asset => continue,
            };
            if (result.by_producer.getPtr(chunks)) |route| {
                route.needs_inventory = true;
                result.has_inventory = true;
            }
        }
        try result.bindVectorActivity(manager, plan.arena.allocator());
        return result;
    }

    // Walk each consumer back to its sources once per catalog generation.
    // The temporary links borrow the locked catalog. Only names escape.
    fn bindVectorActivity(self: *@This(), manager: *const Manager, a: std.mem.Allocator) !void {
        if (manager.dense_indexes.items.len == 0 and manager.sparse_indexes.items.len == 0) return;
        var parents = std.StringHashMapUnmanaged([]const u8).empty;
        defer parents.deinit(manager.alloc);
        for (manager.enrichments.items) |entry| {
            if (entry.source_artifact_name.len != 0) try parents.put(manager.alloc, entry.name, entry.source_artifact_name);
        }
        inline for (.{ manager.dense_indexes.items, manager.sparse_indexes.items }) |indexes| {
            for (indexes) |entry| {
                if (entry.chunk_name) |name| try self.addVectorActivity(a, &parents, name, entry.config.name);
                if (entry.embedding_name) |name| try self.addVectorActivity(a, &parents, name, entry.config.name);
                for (entry.embedding_names) |name| try self.addVectorActivity(a, &parents, name, entry.config.name);
            }
        }
    }

    fn addVectorActivity(self: *@This(), a: std.mem.Allocator, parents: *const std.StringHashMapUnmanaged([]const u8), start: []const u8, index: []const u8) !void {
        var source = start;
        for (0..parents.count() + 1) |_| {
            if (self.by_producer.getPtr(source)) |route| {
                // An index can refer to the same chunker through multiple
                // embeddings. Its references are visited consecutively.
                const names = &route.vector_indexes;
                if (names.items.len == 0 or !std.mem.eql(u8, names.items[names.items.len - 1], index))
                    try names.append(a, try a.dupe(u8, index));
            }
            source = parents.get(source) orelse break;
        }
    }

    fn add(self: *@This(), plan: *Plan, config: @import("types.zig").IndexConfig, name: []const u8, count_sources: usize) !void {
        const a = plan.arena.allocator();
        const source = try a.dupe(u8, name);
        const entry = try self.by_producer.getOrPut(a, localSourceOwner(plan, source));
        if (!entry.found_existing) entry.value_ptr.* = .{};
        if (config.kind == .graph and std.mem.eql(u8, entry.key_ptr.*, source)) entry.value_ptr.feeds_graph = true;
        const scope = if (count_sources != 0) try localScopeForRequirements(a, config.name, source, plan, self, null) else null;
        try entry.value_ptr.targets.append(a, .{
            .index = if (scope) |value| value[0..config.name.len] else try a.dupe(u8, config.name),
            .generation = keys.derivedCoverageGenerationForConfig(config.coverage_generation, config.config_json),
            .source = source,
            .scope = scope,
            .multiple_sources = count_sources > 1,
        });
    }
};

fn localSourceOwner(plan: *const @import("artifact_completion_plan.zig").Plan, source: []const u8) []const u8 {
    const index = plan.unit_children.get(source) orelse return source;
    const child = plan.nodes[index];
    return if (child.parent_template != null) child.upstream else source;
}

test "ordered artifact inventory pending units rotate without moving the dispatch or retry cursors" {
    const a = std.testing.allocator;
    const obligations = @import("artifact_producer_obligations.zig");
    const Scheduler = @import("artifact_producer_scheduler.zig").Scheduler;
    var scheduler: Scheduler = .{};
    defer scheduler.deinit(a);
    var records: TestStore = .{};
    defer records.deinit();
    const authority: publication.Authority = .{ .namespace = @splat(1), .epoch = 2, .catalog_digest = @splat(3) };
    try publication.stageAuthority(&records, .{ .mode = .activate, .namespace = authority.namespace, .authority_epoch = authority.epoch, .catalog_digest = authority.catalog_digest, .producer_name = "", .producer_generation = 0, .sources = &.{}, .mutations = &.{}, .publication_digest = @splat(0) });
    try obligations.begin(a, &records, authority);
    const waiting_docs = [_][]const u8{ "row9", "row96" };
    for (waiting_docs) |doc| {
        try std.testing.expect(try obligations.mark(a, &records, authority, doc, null));
        const item = (try obligations.lookupWork(a, &records, authority, doc)).?;
        try std.testing.expect(try obligations.stageDispatch(a, &records, authority, item, 1, .{ .next_template = 1, .complete = true }));
    }
    // A normal sweep has a long suffix. Both units need another control
    // page even though every data record has already been replayed.
    try std.testing.expect(scheduler.beginUnitTurn() == null);
    scheduler.commitCursor(a, authority, try a.dupe(u8, "row100"));
    scheduler.startRound(authority, 7);
    for (waiting_docs, 0..) |expected, index| {
        // A hint that fits the remaining budget must not need a second
        // key allocation to validate dispatch in the new transaction.
        var one_key = std.testing.FailingAllocator.init(a, .{ .fail_index = 1 });
        const scratch = one_key.allocator();
        var turn = scheduler.beginUnitTurn().?;
        defer turn.deinit(scratch);
        turn.capture(scratch, authority, &waiting_docs);
        const snapshot = (try obligations.loadMetadata(&records)).?;
        const before = records.reads;
        try std.testing.expectEqualStrings(expected, (try scheduler.selectUnit(&records, authority, snapshot, turn)).?);
        try std.testing.expectEqual(before + 1, records.reads);
        try std.testing.expect(!one_key.has_induced_failure);
        // Simulate an admission refusal. The next page still visits normal
        // work and a single hot document cannot hide the other candidate.
        scheduler.completePage(a, false, false, 42);
        try std.testing.expect(scheduler.active(42));
        try std.testing.expectEqualStrings(if (index == 0) "row100" else "row101", scheduler.cursor.?.document);
        try std.testing.expect(scheduler.beginUnitTurn() == null);
        // A writer can interrupt readiness before the normal page gets
        // to scan. Retrying that page must not hand it back to a hot unit.
        scheduler.interruptedReadiness(.full);
        try std.testing.expect(scheduler.beginUnitTurn() == null);
        try std.testing.expectEqual(@as(u64, 7), scheduler.retry_round.?.number);
        scheduler.commitCursor(a, authority, try a.dupe(u8, if (index == 0) "row101" else "row102"));
    }
    try std.testing.expectEqual(@as(u64, 2), (try obligations.loadMetadata(&records)).?.pending_documents);
    var oversized = scheduler.beginUnitTurn().?;
    defer oversized.deinit(a);
    const large_key: [64 * 1024 + 1]u8 = @splat(0);
    oversized.capture(a, authority, &.{&large_key});
    try std.testing.expect(oversized.candidate == null);
    oversized.capture(std.testing.failing_allocator, authority, &waiting_docs);
    try std.testing.expect(oversized.candidate == null);
    oversized.rotation = 1;
    oversized.capture(a, authority, &.{ "row9", &large_key });
    try std.testing.expectEqualStrings("row9", oversized.candidate.?.document());

    // The readiness snapshot can predate a write or catalog transition.
    var stale = scheduler.beginUnitTurn().?;
    defer stale.deinit(a);
    stale.capture(a, authority, &.{"row9"});
    try std.testing.expect(try obligations.mark(a, &records, authority, "row9", null));
    const snapshot = (try obligations.loadMetadata(&records)).?;
    try std.testing.expect(try scheduler.selectUnit(&records, authority, snapshot, stale) == null);
    var changed = authority;
    changed.catalog_digest[0] ^= 1;
    const before = records.reads;
    try std.testing.expect(try scheduler.selectUnit(&records, changed, snapshot, stale) == null);
    var sealed = snapshot;
    sealed.sealed_attempt = @as([32]u8, @splat(1));
    try std.testing.expectError(error.ArtifactCatalogDrift, scheduler.selectUnit(&records, authority, sealed, stale));
    try std.testing.expectEqual(before, records.reads);
    var behind = snapshot;
    behind.work_revision = 0;
    try std.testing.expectError(error.ArtifactCatalogCorrupt, scheduler.selectUnit(&records, authority, behind, stale));
    try std.testing.expect(!scheduler.resume_sweep);
}

const TestStore = struct {
    entries: std.StringHashMapUnmanaged([]u8) = .empty,
    reads: usize = 0,
    pub fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
        self.reads += 1;
        return self.entries.get(key) orelse error.NotFound;
    }
    pub fn put(self: *@This(), key: []const u8, value: []const u8) !void {
        const a = std.testing.allocator;
        const owned = try a.dupe(u8, value);
        errdefer a.free(owned);
        const entry = try self.entries.getOrPut(a, key);
        if (entry.found_existing) a.free(entry.value_ptr.*) else {
            const owned_key = a.dupe(u8, key) catch |err| {
                _ = self.entries.remove(key);
                return err;
            };
            entry.key_ptr.* = owned_key;
        }
        entry.value_ptr.* = owned;
    }
    pub fn delete(self: *@This(), key: []const u8) !void {
        if (self.entries.fetchRemove(key)) |entry| {
            std.testing.allocator.free(entry.key);
            std.testing.allocator.free(entry.value);
        }
    }
    fn deinit(self: *@This()) void {
        var iterator = self.entries.iterator();
        while (iterator.next()) |entry| {
            std.testing.allocator.free(entry.key_ptr.*);
            std.testing.allocator.free(entry.value_ptr.*);
        }
        self.entries.deinit(std.testing.allocator);
    }
};

test "privacy ordered artifact inventory producer readiness revisits enrollment behind a persisted cursor exactly once" {
    const a = std.testing.allocator;
    const authority: publication.Authority = .{ .namespace = @splat(1), .epoch = 1, .catalog_digest = @splat(2) };
    const id: [32]u8 = @splat(3);
    var memory: TestStore = .{};
    defer memory.deinit();
    var state: State = .{ .raw = &.{}, .authority = authority, .root = 1, .revision = 0, .baseline = true, .requirements = &id, .cursor = "", .work_cursor = "", .bound = "" };
    try storeEnrollment(a, &memory, state);
    try putNumber(&memory, &scopedPrefix(revision_prefix, authority, 1), 0);
    try putNumber(&memory, &counterKey(authority, 1, id), 0);
    try mark(a, &memory, authority, "z");
    const start = try sweepRevision(&memory, state);
    try std.testing.expect(try advanceSweep(&memory, &state, start, "z"));
    try store(a, &memory, state);
    try mark(a, &memory, authority, "a");
    var resumed = (try load(a, &memory)).?;
    defer resumed.deinit(a);
    try std.testing.expect(try advanceSweep(&memory, &resumed, try sweepRevision(&memory, resumed), ""));
    try std.testing.expect(!try advanceSweep(&memory, &resumed, try sweepRevision(&memory, resumed), ""));
    // A single-page sweep can also race with a fresh publication.
    const last = try sweepRevision(&memory, resumed);
    try mark(a, &memory, authority, "a");
    try std.testing.expect(try advanceSweep(&memory, &resumed, last, ""));
    try std.testing.expectEqual(@as(u64, 2), try count(&memory, &counterKey(authority, 1, id)));
}

test "ordered artifact inventory rollback withdraws only retained producer readiness" {
    const a = std.testing.allocator;
    const authority: publication.Authority = .{ .namespace = @splat(1), .epoch = 1, .catalog_digest = (@import("artifact_inventory.zig").Catalogs{}).digest() };
    const ids = [_][32]u8{ @splat(3), @splat(4) };
    var memory: TestStore = .{};
    defer memory.deinit();
    try storeEnrollment(a, &memory, .{ .raw = &.{}, .authority = authority, .root = 1, .revision = 0, .baseline = true, .requirements = std.mem.asBytes(&ids), .cursor = "", .work_cursor = "", .bound = "" });
    try putNumber(&memory, &scopedPrefix(revision_prefix, authority, 1), 0);
    for (ids) |id| try putNumber(&memory, &counterKey(authority, 1, id), 0);
    try mark(a, &memory, authority, "a");
    try mark(a, &memory, authority, "n");
    const merge = @import("merge_state.zig");
    const ranges = @import("range_state.zig");
    const state: merge.State = .{ .phase = .rolled_back, .transition_id = 1, .donor_group_id = 2, .receiver_group_id = 3, .receiver_base_range = .{ .start = "a", .end = "m" }, .merged_range = .{ .start = "a", .end = "" } };
    var encoded: std.ArrayListUnmanaged(u8) = .empty;
    defer encoded.deinit(a);
    try merge.encode(&encoded, a, state);
    try memory.put(merge.key, encoded.items);
    const range = try ranges.encodeRangeAlloc(a, state.receiver_base_range);
    defer a.free(range);
    try memory.put(ranges.range_key, range);
    try std.testing.expectError(error.MergeRangeStateMismatch, withdrawRetained(a, &memory, authority, "a"));
    for (0..2) |_| try withdrawRetained(a, &memory, authority, "n");
    try mark(a, &memory, authority, "n");
    for (ids) |id| try std.testing.expectEqual(@as(u64, 1), try count(&memory, &counterKey(authority, 1, id)));
}

test "privacy ordered artifact inventory producer readiness isolates streams and fences duplicate stale completion" {
    const a = std.testing.allocator;
    const authority: publication.Authority = .{ .namespace = @splat(1), .epoch = 1, .catalog_digest = (@import("artifact_inventory.zig").Catalogs{}).digest() };
    const ids = [_][32]u8{ @splat(3), @splat(4) };
    var memory: TestStore = .{};
    defer memory.deinit();
    try publication.stageAuthority(&memory, .{ .mode = .activate, .namespace = authority.namespace, .authority_epoch = authority.epoch, .catalog_digest = authority.catalog_digest, .producer_name = "", .producer_generation = 0, .sources = &.{}, .mutations = &.{}, .publication_digest = @splat(0) });
    try store(a, &memory, .{ .raw = &.{}, .authority = authority, .root = 1, .revision = 0, .baseline = true, .requirements = std.mem.asBytes(&ids), .cursor = "", .work_cursor = "", .bound = "" });
    try storeEnrollment(a, &memory, .{ .raw = &.{}, .authority = authority, .root = 1, .revision = 0, .baseline = true, .requirements = std.mem.asBytes(&ids), .cursor = "", .work_cursor = "", .bound = "" });
    try putNumber(&memory, &scopedPrefix(revision_prefix, authority, 1), 0);
    for (ids) |id| try putNumber(&memory, &counterKey(authority, 1, id), 0);
    const prefix = scopedPrefix(pending_prefix, authority, 1);
    const text = try std.mem.concat(a, u8, &.{ &prefix, &ids[0], "" });
    defer a.free(text);
    const graph = try std.mem.concat(a, u8, &.{ &prefix, &ids[1], "" });
    defer a.free(graph);
    try mark(a, &memory, authority, "");
    const first = (try optionalRevision(&memory, text)).?;
    try mark(a, &memory, authority, "");
    try std.testing.expectEqual(@as(u64, 1), try count(&memory, &counterKey(authority, 1, ids[0])));
    try std.testing.expect(!try settle(&memory, authority, 1, text, first));
    const current = (try optionalRevision(&memory, text)).?;
    try std.testing.expect(try settle(&memory, authority, 1, text, current));
    try std.testing.expect(!try settle(&memory, authority, 1, text, current));
    try std.testing.expectEqual(@as(u64, 0), try count(&memory, &counterKey(authority, 1, ids[0])));
    try std.testing.expectEqual(@as(u64, 1), try count(&memory, &counterKey(authority, 1, ids[1])));

    const Node = @import("artifact_completion_plan.zig").Node;
    const nodes = [_]Node{
        .{ .id = ids[0], .kind = .generated, .scope = .document, .name = "text", .artifact = "text" },
        .{ .id = ids[1], .kind = .generated, .scope = .document, .name = "graph", .artifact = "relations", .embedding = "dense", .upstream = "text" },
    };
    var plan: Manager.WritePlanSnapshot = .{ .alloc = a, .generation = 1, .dense_fields = &.{}, .sparse_fields = &.{}, .graph_fields = &.{}, .generated_templates = &.{}, .chunk_dependents = &.{}, .artifact_catalogs = .{}, .catalog_empty = @splat(true), .completion_plan = .{ .arena = std.heap.ArenaAllocator.init(a), .catalog = authority.catalog_digest, .digest = authority.catalog_digest, .nodes = &nodes, .providers = &.{}, .definitions = .empty } };
    defer plan.completion_plan.?.deinit();
    try std.testing.expect(try sourceComplete(a, &memory, &plan, 1, "text", false));
    try std.testing.expect(try replicaSourcesComplete(a, &memory, &plan, 1, &.{"text"}));
    try std.testing.expect(!try replicaSourcesComplete(a, &memory, &plan, 1, &.{}));
    try std.testing.expect(!try replicaSourcesComplete(a, &memory, &plan, 1, &.{""}));
    try std.testing.expect(!try replicaSourcesComplete(a, &memory, &plan, 1, &.{"authored"}));
    try std.testing.expect(!try replicaSourcesComplete(a, &memory, &plan, 1, &.{ "text", "authored" }));
    try std.testing.expect(!try replicaSourcesComplete(a, &memory, &plan, 1, &.{"relations"}));
    try std.testing.expect(!try replicaSourcesComplete(a, &memory, &plan, 2, &.{"text"}));
    try std.testing.expect(try sourcesComplete(a, &memory, &plan, 1, &.{"text"}, false, null));
    try std.testing.expect(!try sourcesComplete(a, &memory, &plan, 1, &.{ "text", "relations" }, false, null));
    try std.testing.expect(!try sourcesComplete(a, &memory, &plan, 2, &.{"text"}, false, null));
    var closure_limited: @import("artifact_scan_budget.zig").Budget = .{ .max_visits = 2, .max_bytes = 4096 };
    try std.testing.expectError(error.ResourceBudgetExceeded, sourcesComplete(a, &memory, &plan, 1, &.{"text"}, false, &closure_limited));
    try std.testing.expect(!try allSourcesComplete(a, &memory, &plan, 1, false, null));
    try std.testing.expect(try settle(&memory, authority, 1, graph, current));
    try std.testing.expect(try replicaSourcesComplete(a, &memory, &plan, 1, &.{ "dense", "text" }));
    // A settled embedding cannot discharge the upstream producer.
    try putNumber(&memory, &counterKey(authority, 1, ids[0]), 1);
    try std.testing.expect(!try replicaSourcesComplete(a, &memory, &plan, 1, &.{"dense"}));
    try putNumber(&memory, &counterKey(authority, 1, ids[0]), 0);
    try std.testing.expect(try allSourcesComplete(a, &memory, &plan, 1, false, null));
    try std.testing.expect(!try allSourcesComplete(a, &memory, &plan, 2, false, null));
    try publication.stageAuthority(&memory, .{ .mode = .activate, .namespace = authority.namespace, .authority_epoch = authority.epoch + 1, .catalog_digest = authority.catalog_digest, .producer_name = "", .producer_generation = 0, .sources = &.{}, .mutations = &.{}, .publication_digest = @splat(0) });
    try std.testing.expect(!try replicaSourcesComplete(a, &memory, &plan, 1, &.{"dense"}));
    try std.testing.expect(!try allSourcesComplete(a, &memory, &plan, 1, false, null));
    try publication.stageAuthority(&memory, .{ .mode = .activate, .namespace = authority.namespace, .authority_epoch = authority.epoch, .catalog_digest = authority.catalog_digest, .producer_name = "", .producer_generation = 0, .sources = &.{}, .mutations = &.{}, .publication_digest = @splat(0) });
    var expired: @import("artifact_scan_budget.zig").Budget = .{ .deadline_ns = 0 };
    try std.testing.expectError(error.DeadlineExceeded, allSourcesComplete(a, &memory, &plan, 1, false, &expired));
    var limited: @import("artifact_scan_budget.zig").Budget = .{ .max_visits = 1, .max_bytes = 4096 };
    try std.testing.expectError(error.ResourceBudgetExceeded, allSourcesComplete(a, &memory, &plan, 1, false, &limited));
    // Restore sibling debt for the original source-isolation assertions.
    try putNumber(&memory, &counterKey(authority, 1, ids[1]), 1);
    try putNumber(&memory, graph, current);
    try std.testing.expect(!try sourceComplete(a, &memory, &plan, 1, "relations", false));
    try std.testing.expect(!try sourceComplete(a, &memory, &plan, 2, "text", false));
    try std.testing.expect(try sourceComplete(a, &memory, &plan, 1, "authored", false));
    try mark(a, &memory, authority, "");
    try std.testing.expect(!try sourceComplete(a, &memory, &plan, 1, "text", false));
    try std.testing.expectEqual(@as(u64, 1), try count(&memory, &counterKey(authority, 1, ids[0])));
    try std.testing.expectEqual(@as(u64, 1), try count(&memory, &counterKey(authority, 1, ids[1])));
    try std.testing.expect(!try settle(&memory, authority, 1, graph, current));
    // Reloaded durable state is the same evidence after an owner restart.
    const reloaded = (try load(a, &memory)).?;
    defer reloaded.deinit(a);
    try std.testing.expect(reloaded.baseline);
    try std.testing.expectEqual(@as(u64, 0), reloaded.revision);
    try std.testing.expectEqual(@as(u64, 3), try count(&memory, &scopedPrefix(revision_prefix, authority, 1)));
    try std.testing.expect(!try sourceComplete(a, &memory, &plan, 1, "text", true));
    try memory.delete(registry_key);
    try memory.delete(enrollment_key);
    try std.testing.expect(!try sourceComplete(a, &memory, &plan, 1, "text", false));
    try std.testing.expect(try sourceComplete(a, &memory, &plan, 1, "text", true));
    try std.testing.expect(!try allSourcesComplete(a, &memory, &plan, 1, false, null));
    try std.testing.expect(try allSourcesComplete(a, &memory, &plan, 1, true, null));
}

test "privacy producer readiness local source receipts exclude upstream and sibling graph outputs" {
    const alloc = std.testing.allocator;
    var templates = [_]@import("enrichment/enrichment_types.zig").GeneratedEnrichmentRequest{
        .{ .kind = .asset, .index_name = "", .artifact_name = "units", .doc_key = "", .source_field = "url" },
        .{ .kind = .asset, .index_name = "", .artifact_name = "relations", .doc_key = "", .source_field = "text", .upstream_artifact_name = "chunks" },
    };
    var plan: Manager.WritePlanSnapshot = .{ .alloc = alloc, .generation = 1, .dense_fields = &.{}, .sparse_fields = &.{}, .graph_fields = &.{}, .generated_templates = &templates, .chunk_dependents = &.{} };
    var nodes = [_]@import("artifact_completion_plan.zig").Node{
        .{ .id = @splat(1), .kind = .unit_children, .scope = .upstream_units, .name = "chunks", .artifact = "chunks", .upstream = "units", .parent_template = 0 },
    };
    var completion_plan: @import("artifact_completion_plan.zig").Plan = .{ .arena = std.heap.ArenaAllocator.init(alloc), .catalog = @splat(2), .digest = @splat(3), .nodes = &nodes, .providers = &.{}, .definitions = .empty };
    defer completion_plan.arena.deinit();
    try completion_plan.unit_children.put(completion_plan.arena.allocator(), "chunks", 0);
    plan.completion_plan = completion_plan;
    try std.testing.expectEqualStrings("units", localSourceOwner(&completion_plan, "chunks"));
    try std.testing.expectEqualStrings("relations", localSourceOwner(&completion_plan, "relations"));
    const text = try localScopeAlloc(alloc, "search", "chunks", &plan);
    defer alloc.free(text);
    const graph = try localScopeAlloc(alloc, "search", "relations", &plan);
    defer alloc.free(graph);
    try std.testing.expect(!std.mem.eql(u8, text, graph));
    try std.testing.expectEqualStrings("search", localScopeIndex(graph));
    var legacy_hash = std.crypto.hash.sha2.Sha256.init(.{});
    legacy_hash.update("antfly:local-source-completion:v1:");
    var legacy_digest: [32]u8 = undefined;
    legacy_hash.final(&legacy_digest);
    const legacy_graph = try std.mem.concat(alloc, u8, &.{ "search", "\x00producer-source:", "relations", "\x00", &legacy_digest });
    defer alloc.free(legacy_graph);
    try std.testing.expect(!std.mem.eql(u8, graph, legacy_graph));
    nodes[0].id = @splat(9);
    const changed_text = try localScopeAlloc(alloc, "search", "chunks", &plan);
    defer alloc.free(changed_text);
    const unchanged_graph = try localScopeAlloc(alloc, "search", "relations", &plan);
    defer alloc.free(unchanged_graph);
    try std.testing.expect(!std.mem.eql(u8, text, changed_text));
    try std.testing.expectEqualSlices(u8, graph, unchanged_graph);
}

test "privacy producer readiness round trips large persisted cursors in APR1" {
    const a = std.testing.allocator;
    const cursor = try a.alloc(u8, 1_100_000);
    defer a.free(cursor);
    @memset(cursor, 'x');
    var memory: TestStore = .{};
    defer memory.deinit();
    const requirements: [32]u8 = @splat(9);
    try store(a, &memory, .{ .raw = &.{}, .authority = .{ .namespace = @splat(1), .epoch = 1, .catalog_digest = @splat(2) }, .root = 1, .revision = 3, .baseline = false, .requirements = &requirements, .cursor = cursor, .work_cursor = cursor, .bound = cursor });
    const restored = (try load(a, &memory)).?;
    defer restored.deinit(a);
    try std.testing.expectEqualSlices(u8, "APR1", restored.raw[0..4]);
    try std.testing.expectEqualSlices(u8, cursor, restored.cursor);
    try std.testing.expectEqualSlices(u8, cursor, restored.work_cursor);
    try std.testing.expectEqualSlices(u8, cursor, restored.bound);
    try std.testing.expectEqualSlices(u8, &requirements, restored.requirements);
    try std.testing.expectEqual(@as(u64, 3), restored.revision);
}

test "privacy readiness enrollment leaves large checkpoints unchanged and status descriptors small" {
    const a = std.testing.allocator;
    var memory: TestStore = .{};
    defer memory.deinit();
    const authority: publication.Authority = .{ .namespace = @splat(1), .epoch = 1, .catalog_digest = @splat(2) };
    const ids = [_][32]u8{@splat(3)};
    const cursor = try a.alloc(u8, 1_100_000);
    defer a.free(cursor);
    @memset(cursor, 'x');
    const initial: State = .{ .raw = &.{}, .authority = authority, .root = 1, .revision = 0, .baseline = true, .requirements = std.mem.asBytes(&ids), .cursor = cursor, .work_cursor = cursor, .bound = cursor };
    try store(a, &memory, initial);
    try storeEnrollment(a, &memory, initial);
    try putNumber(&memory, &scopedPrefix(revision_prefix, authority, 1), 0);
    try putNumber(&memory, &counterKey(authority, 1, ids[0]), 0);
    const before = try a.dupe(u8, try memory.get(registry_key));
    defer a.free(before);
    for (0..100) |_| try mark(a, &memory, authority, "doc");
    try std.testing.expectEqualSlices(u8, before, try memory.get(registry_key));
    try std.testing.expect((try memory.get(enrollment_key)).len < 1024);
    try std.testing.expectEqual(@as(u64, 100), try count(&memory, &scopedPrefix(revision_prefix, authority, 1)));
    try std.testing.expectEqual(@as(u64, 1), try count(&memory, &counterKey(authority, 1, ids[0])));
    try memory.put(enrollment_key, before);
    try std.testing.expectError(error.ArtifactCatalogCorrupt, mark(a, &memory, authority, "doc"));
    try std.testing.expectEqual(@as(u64, 100), try count(&memory, &scopedPrefix(revision_prefix, authority, 1)));
}

test "privacy producer readiness budgeted scope is linear and preserves long chain receipt identity" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const length = 256;
    const Node = @import("artifact_completion_plan.zig").Node;
    const nodes = try scratch.alloc(Node, length);
    const names = try scratch.alloc([]const u8, length);
    for (names, 0..) |*name, i| name.* = try std.fmt.allocPrint(scratch, "source-{d}", .{i});
    for (nodes, 0..) |*node, i| {
        var id: [32]u8 = @splat(0);
        std.mem.writeInt(u64, id[0..8], i + 1, .little);
        node.* = .{ .id = id, .kind = .generated, .scope = .document, .name = names[i], .artifact = names[i], .upstream = if (i == 0) "" else names[i - 1] };
    }
    // Starting at the final node takes one whole-plan pass per ancestor in
    // the legacy fixed-point walk. The bounded path must finish in O(nodes).
    var plan: Manager.WritePlanSnapshot = .{ .alloc = a, .generation = 1, .dense_fields = &.{}, .sparse_fields = &.{}, .graph_fields = &.{}, .generated_templates = &.{}, .chunk_dependents = &.{}, .completion_plan = .{ .arena = std.heap.ArenaAllocator.init(a), .catalog = @splat(2), .digest = @splat(3), .nodes = nodes, .providers = &.{}, .definitions = .empty } };
    defer plan.completion_plan.?.deinit();
    var budget: @import("artifact_scan_budget.zig").Budget = .{ .max_visits = 4 * length, .max_bytes = 1024 * 1024 };
    const observed = try localScopeAllocWithBudget(a, "search", names[length - 1], &plan, &budget);
    defer a.free(observed);
    // Independently reconstruct the v2 key. Both public entry points
    // now use the same implementation.
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly:local-source-completion:v2:");
    for (nodes) |node| hash.update(&node.id);
    var digest: [32]u8 = undefined;
    hash.final(&digest);
    const prefix = "search\x00producer-source:source-255\x00";
    try std.testing.expectEqualStrings(prefix, observed[0..prefix.len]);
    try std.testing.expectEqualSlices(u8, &digest, observed[prefix.len..]);
    try std.testing.expect(budget.visits <= 3 * length + 1);
    var limited: @import("artifact_scan_budget.zig").Budget = .{ .max_visits = length + 2, .max_bytes = 1024 * 1024 };
    try std.testing.expectError(error.ResourceBudgetExceeded, localScopeAllocWithBudget(a, "search", names[length - 1], &plan, &limited));
    var expired: @import("artifact_scan_budget.zig").Budget = .{ .deadline_ns = 0 };
    try std.testing.expectError(error.DeadlineExceeded, localScopeAllocWithBudget(a, "search", names[length - 1], &plan, &expired));
}

test "privacy producer readiness budgeted scope preserves shared producer and embedding aliases" {
    const a = std.testing.allocator;
    const Node = @import("artifact_completion_plan.zig").Node;
    const nodes = [_]Node{
        .{ .id = @splat(1), .kind = .generated, .scope = .document, .name = "left", .artifact = "leaf", .upstream = "shared" },
        .{ .id = @splat(2), .kind = .generated, .scope = .document, .name = "right", .artifact = "leaf", .embedding = "alias", .upstream = "other" },
        .{ .id = @splat(3), .kind = .unit_children, .scope = .upstream_units, .name = "shared", .artifact = "shared", .upstream = "base" },
        .{ .id = @splat(4), .kind = .generated, .scope = .document, .name = "other", .artifact = "other", .upstream = "base" },
    };
    var plan: Manager.WritePlanSnapshot = .{ .alloc = a, .generation = 1, .dense_fields = &.{}, .sparse_fields = &.{}, .graph_fields = &.{}, .generated_templates = &.{}, .chunk_dependents = &.{}, .completion_plan = .{ .arena = std.heap.ArenaAllocator.init(a), .catalog = @splat(2), .digest = @splat(3), .nodes = &nodes, .providers = &.{}, .definitions = .empty } };
    defer plan.completion_plan.?.deinit();
    const selections = [_][]const u8{ &.{ 0, 1, 2, 3 }, &.{ 1, 3 }, &.{2}, &.{} };
    for ([_][]const u8{ "leaf", "alias", "shared", "absent" }, selections) |source, selected| {
        var budget: @import("artifact_scan_budget.zig").Budget = .{ .max_visits = 32, .max_bytes = 16384 };
        const observed = try localScopeAllocWithBudget(a, "search", source, &plan, &budget);
        defer a.free(observed);
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly:local-source-completion:v2:");
        for (selected) |index| hash.update(&nodes[index].id);
        var digest: [32]u8 = undefined;
        hash.final(&digest);
        try std.testing.expectEqualSlices(u8, &digest, observed[observed.len - digest.len ..]);
    }
}
