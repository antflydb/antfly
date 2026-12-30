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

//! Promoter stage (see zig/RESOLUTION.md).
//!
//! The promoter turns resolution decisions into durable entity state: for each
//! resolution artifact the resolution stage writes, it upserts the canonical
//! entity document into the entity table. Entities are sharded by entity key and
//! generally live on a *different* shard than the source document, so the actual
//! write goes through an injected `EntitySink` (the write-side analog of the
//! resolver's `CandidateSource`) which the api/serving layer implements over the
//! routing-aware table write path. In raft deployments promotion is additionally
//! guarded by an injected `PromotionOwner` so only the source shard's current
//! leader turns replay into public entity writes. With no sink the stage waits by
//! default; callers can explicitly disable promotion when that is intended.
//!
//! Replay stability: a durable companion row records each promoted decision.
//! Replaying an unchanged decision skips the sink, which merges canonical
//! fields and unions aliases. The stage advances `applied_sequence` only after
//! the upserts return.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const platform_sync = @import("antfly_platform").sync;
const AtomicU64 = @import("antfly_platform").atomic.Value(u64);
const resolver_lib = @import("antfly_resolver");
const internal_keys = @import("../internal_keys.zig");
const change_journal_mod = @import("derived/change_journal.zig");
const replay_source_mod = @import("derived/replay_source.zig");
const enrichment_state = @import("enrichment/enrichment_state.zig");
const backend_erased = @import("../backend_erased.zig");
const background_runtime_mod = @import("../background_runtime.zig");
const resolution_runtime = @import("resolution_runtime.zig");
const types = @import("types.zig");
const runtime_callbacks = @import("runtime_callbacks.zig");
const IndexManager = @import("catalog/index_manager.zig").IndexManager;
const ResolverConfig = @import("catalog/index_manager.zig").ResolverConfig;
const alias_curation = @import("entity_alias_curation.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;

/// applied-sequence checkpoint scope; also used by the replay prune watermark so
/// resolution-artifact records survive until the promoter consumes them.
pub const scope_name = "promotion";

/// Sink that upserts a canonical entity document. Abstracted over locality: a
/// local sink writes the worker's own store (co-located entity table); the api
/// layer implements a cross-shard sink over the table write path, applying an
/// idempotent merge transform (set canonical fields, union aliases). The
/// promoter calls this once per resolved mention.
/// One canonical entity upsert: the document `doc_json` at `key` in `table`.
pub const EntityUpsert = runtime_callbacks.EntityUpsert;

pub const MissingSinkPolicy = runtime_callbacks.MissingSinkPolicy;

pub const EntitySink = runtime_callbacks.EntitySink;

/// Dynamic ownership predicate for promotion work belonging to this DB's source
/// shard. Standalone/local DBs leave this unset and are always owners; raft
/// apply-side DBs inject a leadership-backed owner so followers keep the
/// promotion checkpoint unapplied until they become leader.
pub const PromotionOwner = runtime_callbacks.PromotionOwner;

/// The canonical entity document shape (RESOLUTION.md). `aliases` seeds the
/// union the sink's merge transform grows as more mentions resolve to the same
/// entity; provenance ("which documents mention this") lives as graph edges, not
/// here.
const EntityDoc = struct {
    entity_type: []const u8,
    canonical_name: []const u8,
    aliases: []const []const u8,
};

fn buildEntityDocAlloc(alloc: std.mem.Allocator, e: resolver_lib.ResolvedEntity) ![]u8 {
    const alias = if (e.surface_form.len > 0) e.surface_form else e.canonical_name;
    const aliases = [_][]const u8{alias};
    const doc = EntityDoc{
        .entity_type = e.label,
        .canonical_name = e.canonical_name,
        .aliases = aliases[0..],
    };
    return try std.json.Stringify.valueAlloc(alloc, doc, .{});
}

/// Companion state row: the entity keys and canonical fields this
/// resolution artifact's canonical mentions last promoted, keyed by mention
/// local id. Compositional event identity makes re-keying a designed
/// convergence path (a participant merge re-keys the events it touches).
/// Without this diff every re-key would strand the previously promoted
/// document as a dead node. The diff writes a merged_into tombstone for a
/// logical re-key and deletes the old copy for a pinned physical move. The
/// recorded fields also make a replay of the same decision a no-op instead
/// of a repeat live promotion.
fn promotedKeysStateKeyAlloc(alloc: Allocator, resolution_key: []const u8) ![]u8 {
    var key = std.ArrayListUnmanaged(u8).empty;
    defer key.deinit(alloc);
    try key.appendSlice(alloc, &internal_keys.promoted_keys_state_prefix);
    try internal_keys.appendEncodedComponent(&key, alloc, resolution_key);
    return try key.toOwnedSlice(alloc);
}

/// Each durable state value is
/// [table, key, storage_table, label, canonical_name, alias].
/// Keep this order in sync with stringifyPromotedKeysState.
const PromotedRef = struct {
    table: []const u8,
    key: []const u8,
    storage_table: ?[]const u8,
    label: []const u8,
    canonical_name: []const u8,
    alias: []const u8,
    rendered_key: []const u8 = "",
    suppressed: bool = false,
    generation: u64 = 0,
    scope: []const u8 = "",
};

/// An admitted promotion retains its exact immutable batch until the remote
/// outcome and local receipt are both known. Keeping it in the same row as
/// the receipt makes admission/completion single local atomic writes, and
/// bounds recovery state to one batch per resolution artifact.
const PromotionIntent = struct {
    version: u32 = 1,
    external_principal: []const u8 = "",
    pending: struct {
        config_generation: u64,
        entries: []const EntityUpsert,
        receipt: []const u8,
    },
};

fn promotedAlias(e: resolver_lib.ResolvedEntity) []const u8 {
    return if (e.surface_form.len > 0) e.surface_form else e.canonical_name;
}

fn promotedRefMatches(previous: PromotedRef, e: resolver_lib.ResolvedEntity) bool {
    return !previous.suppressed and std.mem.eql(u8, previous.table, e.doc_ref.table) and
        std.mem.eql(u8, previous.key, e.doc_ref.key) and
        (if (previous.storage_table) |physical|
            if (e.doc_ref.storage_table) |current| std.mem.eql(u8, physical, current) else false
        else
            e.doc_ref.storage_table == null) and
        std.mem.eql(u8, previous.label, e.label) and
        std.mem.eql(u8, previous.canonical_name, e.canonical_name) and
        std.mem.eql(u8, previous.alias, promotedAlias(e)) and
        std.mem.eql(u8, previous.rendered_key, e.rendered_key);
}

fn parsePromotedKeysState(a: Allocator, raw: []const u8) !std.StringArrayHashMapUnmanaged(PromotedRef) {
    var map = std.StringArrayHashMapUnmanaged(PromotedRef).empty;
    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{});
    if (parsed != .object) return error.InvalidPromotionReceipt;
    var it = parsed.object.iterator();
    while (it.next()) |entry| {
        if (entry.value_ptr.* != .array) return error.InvalidPromotionReceipt;
        const fields = entry.value_ptr.array.items;
        if (fields.len != 6 and fields.len != 7 and fields.len != 9 and fields.len != 10) return error.InvalidPromotionReceipt;
        var all_strings = true;
        for (fields[0..2]) |field| {
            if (field != .string) all_strings = false;
        }
        for (fields[3..@min(fields.len, 7)]) |field| {
            if (field != .string) all_strings = false;
        }
        if (!all_strings or (fields[2] != .string and fields[2] != .null)) return error.InvalidPromotionReceipt;
        try map.put(a, entry.key_ptr.*, .{
            .table = fields[0].string,
            .key = fields[1].string,
            .storage_table = if (fields[2] == .string) fields[2].string else null,
            .label = fields[3].string,
            .canonical_name = fields[4].string,
            .alias = fields[5].string,
            .rendered_key = if (fields.len >= 7) fields[6].string else "",
            .suppressed = if (fields.len >= 9) if (fields[7] == .bool) fields[7].bool else return error.InvalidPromotionReceipt else false,
            .generation = if (fields.len >= 9) if (fields[8] == .integer and fields[8].integer >= 0) @intCast(fields[8].integer) else return error.InvalidPromotionReceipt else 0,
            .scope = if (fields.len == 10) if (fields[9] == .string) fields[9].string else return error.InvalidPromotionReceipt else "",
        });
    }
    return map;
}

fn stringifyPromotedKeysState(a: Allocator, entities: []const resolver_lib.ResolvedEntity, prior: *const std.StringArrayHashMapUnmanaged(PromotedRef), generation: u64, scope: ?[]const u8) ![]u8 {
    var state: std.json.ObjectMap = .empty;
    for (entities) |e| {
        // Review is a temporary decision, not proof that an earlier remote
        // promotion vanished. Retain that receipt while this local mention
        // exists, so a later accepted re-key still retires its old document.
        // Truly removed mentions drop out, keeping state bounded by the
        // current artifact rather than an ever-growing identity history.
        var ref: PromotedRef = if (isPromotableDecision(e.decision) and e.canonical_name.len > 0) .{
            .table = e.doc_ref.table,
            .key = e.doc_ref.key,
            .storage_table = e.doc_ref.storage_table,
            .label = e.label,
            .canonical_name = e.canonical_name,
            .alias = promotedAlias(e),
            .rendered_key = e.rendered_key,
        } else prior.get(e.local_id) orelse continue;
        if (e.decision == .suppressed or isPromotableDecision(e.decision)) {
            ref.suppressed = e.decision == .suppressed;
            if (scope != null or e.rendered_key.len > 0 or ref.rendered_key.len > 0) ref.generation = generation;
            if (scope) |value| ref.scope = value;
        }
        var fields = std.json.Array.init(a);
        try fields.append(.{ .string = ref.table });
        try fields.append(.{ .string = ref.key });
        try fields.append(if (ref.storage_table) |physical| .{ .string = physical } else .null);
        try fields.append(.{ .string = ref.label });
        try fields.append(.{ .string = ref.canonical_name });
        try fields.append(.{ .string = ref.alias });
        if (ref.rendered_key.len > 0 or ref.suppressed or ref.scope.len > 0) {
            try fields.append(.{ .string = ref.rendered_key });
            try fields.append(.{ .bool = ref.suppressed });
            try fields.append(.{ .integer = @intCast(ref.generation) });
            if (ref.scope.len > 0) try fields.append(.{ .string = ref.scope });
        }
        try state.put(a, e.local_id, .{ .array = fields });
    }
    return std.json.Stringify.valueAlloc(a, std.json.Value{ .object = state }, .{});
}

fn buildMergedTombstoneDocAlloc(alloc: Allocator, previous_table: []const u8, e: resolver_lib.ResolvedEntity) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, .{
        .entity_type = e.label,
        .canonical_name = e.canonical_name,
        .merged_into = e.doc_ref.key,
        .merged_into_table = if (std.mem.eql(u8, previous_table, e.doc_ref.table)) @as(?[]const u8, null) else e.doc_ref.table,
    }, .{});
}

pub const source_identity_key = "\x00\x00__metadata__:resolver_source_identity_v1";

fn curationScope(a: Allocator, store: resolver_lib.ArtifactStore, name: []const u8) ![]const u8 {
    const namespace = try store.get(a, &internal_keys.identity_namespace_key);
    const source = if (namespace != null and namespace.?.len >= 8 and std.mem.readInt(u64, namespace.?[0..8], .big) != 0)
        namespace.?[0..8]
    else
        (try store.get(a, source_identity_key)) orelse identity: {
            var random: [16]u8 = undefined;
            try std.Options.debug_io.randomSecure(&random);
            try store.put(source_identity_key, &random);
            break :identity try a.dupe(u8, &random);
        };
    return hexFingerprint(a, .{ source, name });
}

fn hexFingerprint(a: Allocator, value: anytype) ![]const u8 {
    const digest = try resolver_lib.fingerprint(a, value);
    return a.dupe(u8, &std.fmt.bytesToHex(digest, .lower));
}

fn controlled(a: Allocator, raw: []const u8, scope: []const u8, origin: []const u8, alias: []const u8, generation: u64, curation_revision: u64, action: @FieldType(alias_curation.Control, "action"), restore: bool, suppressed: ?bool) ![]const u8 {
    var value = try std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{});
    const instruction: alias_curation.Control = .{
        .scope = scope,
        .owner = try hexFingerprint(a, .{ scope, origin, alias }),
        .alias = alias,
        .revision = generation,
        .curation_revision = curation_revision,
        .action = action,
        .restore = restore,
        .suppressed = suppressed,
    };
    try value.object.put(a, alias_curation.control_field, try std.json.parseFromSliceLeaky(std.json.Value, a, try std.json.Stringify.valueAlloc(a, instruction, .{}), .{}));
    return std.json.Stringify.valueAlloc(a, value, .{});
}

fn isPromotableDecision(decision: resolver_lib.Decision) bool {
    return switch (decision) {
        .new, .match => true,
        .review, .suppressed => false,
    };
}

const PromotionSink = struct {
    sink: EntitySink,
    work: ?EntitySink.WorkToken = null,

    fn publish(self: PromotionSink, gpa: Allocator, scratch: Allocator, resolution_key: []const u8, entries: []const EntityUpsert) !void {
        const work = self.work orelse return self.sink.upsertBatch(gpa, entries);
        // The artifact key binds the source document. Its group and physical
        // table are supplied by the storage-owner bridge.
        const source = (try internal_keys.parseResolutionArtifactKeyAlloc(scratch, resolution_key)) orelse
            return error.InvalidEntityPromotionDocument;
        try self.sink.upsertOwnedBatch(gpa, entries, .{ .key = source.doc_key, .work = work });
    }
};

/// Read the resolution artifact at `resolution_key` and upsert a canonical
/// entity document for each canonical decision through `sink`. Review-band
/// decisions stay durable in the resolution artifact/review queue but are not
/// promoted until a curator override re-resolves them to a canonical decision.
/// Returns the number of entities promoted. Pure of threading/state so it is
/// unit-testable with a fake store and sink.
pub fn processResolutionArtifact(
    gpa: std.mem.Allocator,
    store: resolver_lib.ArtifactStore,
    resolution_key: []const u8,
    sink: EntitySink,
) !usize {
    return processResolutionArtifactWithCatalog(gpa, store, resolution_key, .{ .sink = sink }, null, null);
}

// Validate the durable intent even on recovery, when the catalog or
// resolution being replayed may already have been retired.
fn checkEntries(a: Allocator, key: []const u8, entries: []const EntityUpsert) !void {
    const domains = @import("resolver_domain.zig");
    const parsed = try internal_keys.parseResolutionArtifactKeyAlloc(a, key);
    const record = if (parsed) |k| try domains.owner(k.doc_key) else null;
    for (entries) |entry| {
        if (record) |r| {
            try domains.requireOwner(r, entry.key);
        } else if (domains.isShared(entry.key)) return error.InvalidResolverConfig;
    }
}

// The owning DB keeps these credentials and the store alive until the
// promotion runtime stops. Check each distinct logical destination, including
// any prior namespace being retired by this atomic batch.
pub const DestinationAccess = struct {
    store: *@import("../../common/secrets.zig").FileStore,
    issuer: []const u8,
    secret: []const u8,

    fn check(access: ?DestinationAccess, a: Allocator, principal: []const u8, entries: []const EntityUpsert) !void {
        if (principal.len == 0) return;
        if (comptime @import("builtin").os.tag == .freestanding) return error.StoredDestinationAuthorizationRevoked;
        const live = access orelse return error.StoredDestinationAuthorizationRevoked;
        var names: std.StringArrayHashMapUnmanaged(void) = .empty;
        for (entries) |entry| try names.put(a, entry.table, {});
        if (!try live.store.destinationAllowed(live.secret, live.issuer, principal, names.keys()))
            return error.StoredDestinationAuthorizationRevoked;
    }
};

fn processResolutionArtifactWithCatalog(
    gpa: Allocator,
    store: resolver_lib.ArtifactStore,
    resolution_key: []const u8,
    sink: PromotionSink,
    resolver_configs: ?[]const ResolverConfig,
    access: ?DestinationAccess,
) !usize {
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const state_key = try promotedKeysStateKeyAlloc(a, resolution_key);
    // Recover an already admitted operation before reading the mutable
    // resolution artifact. A lost reply must retry the same batch even when
    // the resolver has since moved to a different canonical key or the
    // artifact has been deleted. Catalog fencing below still governs every
    // newly admitted decision; recovery finishes an earlier admitted one.
    var prior_raw = try store.get(a, state_key);
    if (prior_raw) |state_raw| {
        const value = try std.json.parseFromSliceLeaky(std.json.Value, a, state_raw, .{});
        if (value == .object and value.object.get("pending") != null and value.object.get("pending").? == .object) {
            const intent = try record_reader.parseFromSliceLeaky(PromotionIntent, a, state_raw, .{});
            if (intent.version == 2) {
                if (intent.external_principal.len == 0) return error.UnsupportedPromotionIntent;
                // Reauthorization may replace the key for the same resolver.
                // Otherwise keep the original authority even after retirement.
                var principal = intent.external_principal;
                if (resolver_configs) |configs| {
                    const key = (try internal_keys.parseResolutionArtifactKeyAlloc(a, resolution_key)) orelse return error.InvalidResolverConfig;
                    for (configs) |cfg| {
                        if (cfg.external_principal.len != 0 and cfg.effectiveGeneration() == intent.pending.config_generation and
                            std.mem.eql(u8, cfg.resolution_artifact, key.artifact_name))
                        {
                            principal = cfg.external_principal;
                            break;
                        }
                    }
                }
                try DestinationAccess.check(access, a, principal, intent.pending.entries);
            } else if (intent.version != 1 or intent.external_principal.len != 0) return error.UnsupportedPromotionIntent;
            var receipt = try parsePromotedKeysState(a, intent.pending.receipt);
            defer receipt.deinit(a);
            try checkEntries(a, resolution_key, intent.pending.entries);
            try sink.publish(gpa, a, resolution_key, intent.pending.entries);
            try store.put(state_key, intent.pending.receipt);
            prior_raw = try a.dupe(u8, intent.pending.receipt);
        }
    }
    const raw = (try store.get(gpa, resolution_key)) orelse return 0;
    defer gpa.free(raw);

    var parsed = try resolver_lib.parseResolution(gpa, raw);
    defer parsed.deinit();

    var external_principal: []const u8 = "";
    var curation_config: ?ResolverConfig = null;
    if (resolver_configs) |resolvers| {
        // DB catalog mutation holds this runtime's catch-up fence. Keep the
        // generation check and the sink call in that same critical section so
        // queued decisions from an old configuration cannot publish later.
        const key = (try internal_keys.parseResolutionArtifactKeyAlloc(gpa, resolution_key)) orelse return 0;
        defer gpa.free(key.doc_key);
        defer gpa.free(key.artifact_name);
        var current = false;
        for (resolvers) |cfg| {
            if (std.mem.eql(u8, cfg.resolution_artifact, key.artifact_name) and
                cfg.effectiveGeneration() == parsed.config_generation)
            {
                // Resolve-only catalogs retain graph identities without creating
                // entity documents. Previously admitted sink work is recovered above.
                // Shadow decisions are private until the graph swap commits.
                // Activation advances the revision and durably backfills them,
                // so consuming their journal records here cannot lose work.
                if (!cfg.promote or cfg.replacement_index.len > 0) return 0;
                external_principal = cfg.external_principal;
                const domains = @import("resolver_domain.zig");
                const binding = try domains.bind(a, cfg.candidate_key_prefix, cfg.key_template, key.doc_key);
                for (parsed.entities) |entity| try domains.validateEntity(binding.prefix, cfg.table, entity);
                if (cfg.suppress_json.len > 0 or cfg.curation_json.len > 0) {
                    curation_config = cfg;
                    curation_config.?.key_template = binding.template;
                }
                current = true;
                break;
            }
        }
        if (!current) return 0;
    }

    // Collect every resolvable entity, then commit them in one batch so a
    // document's entities promote atomically (the sink uses a multi-participant
    // transaction when it supports one).
    var prior = if (prior_raw) |state_raw| try parsePromotedKeysState(a, state_raw) else std.StringArrayHashMapUnmanaged(PromotedRef).empty;
    defer prior.deinit(a);
    // Old receipts predate rendered-key provenance. Recover it from the
    // recorded spelling where possible, so text suppression can retire a
    // formerly minted document without marking a shared alias survivor.
    if (curation_config) |cfg| {
        var renderer = try resolver_lib.Resolver.initFromParts(a, cfg.table, cfg.key_template, .{}, cfg.type_must_match, "");
        defer renderer.deinit();
        for (prior.values()) |*ref| if (ref.rendered_key.len == 0) {
            ref.rendered_key = renderer.renderKeyAlloc(a, .{ .text = ref.alias, .label = ref.label, .local_id = "" }) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => "",
            };
        };
    }
    const scope: ?[]const u8 = if (curation_config) |cfg| enabled: {
        if (!try sink.sink.supportsCuration()) return error.EntityCurationUnavailable;
        break :enabled try curationScope(a, store, cfg.name);
    } else null;

    var entries = std.ArrayListUnmanaged(EntityUpsert).empty;
    var promotable_count: usize = 0;
    for (parsed.entities) |e| {
        // A rejected mention removes its source graph contribution, not the
        // canonical entity/alias shared by other mentions. Global key/text
        // suppression below owns destination cleanup and scoped retirement.
        if (e.decision == .suppressed and e.suppression_reason == .curator) continue;
        if (scope) |owner_scope| if (e.decision == .suppressed) {
            const previous = prior.get(e.local_id);
            if (previous) |ref| {
                if (ref.suppressed and ref.generation == parsed.config_generation and std.mem.eql(u8, ref.scope, owner_scope)) continue;
                try entries.append(a, .{
                    .table = ref.table,
                    .storage_table = ref.storage_table,
                    .key = ref.key,
                    .doc_json = try controlled(a, "{}", if (ref.scope.len > 0) ref.scope else owner_scope, ref.rendered_key, ref.alias, parsed.config_generation, curation_config.?.curation_revision, .remove, false, if (ref.scope.len > 0 and !std.mem.eql(u8, ref.scope, owner_scope)) false else if (std.mem.eql(u8, ref.key, ref.rendered_key)) true else null),
                    .skip_if_missing = true,
                });
            }
            const origin = if (e.rendered_key.len > 0) e.rendered_key else if (previous) |ref| ref.rendered_key else "";
            if (origin.len > 0 and (previous == null or !std.mem.eql(u8, previous.?.key, origin) or !std.mem.eql(u8, previous.?.scope, owner_scope))) try entries.append(a, .{
                .table = e.doc_ref.table,
                .storage_table = e.doc_ref.storage_table,
                .key = origin,
                .doc_json = try controlled(a, "{}", owner_scope, origin, e.surface_form, parsed.config_generation, curation_config.?.curation_revision, .remove, false, true),
                .skip_if_missing = true,
            });
            continue;
        };
        if (!isPromotableDecision(e.decision)) continue;
        // Need at least a canonical name to mint/merge a meaningful entity.
        if (e.canonical_name.len == 0) continue;
        promotable_count += 1;
        if (prior.get(e.local_id)) |previous| {
            const same_logical_key = std.mem.eql(u8, previous.table, e.doc_ref.table) and std.mem.eql(u8, previous.key, e.doc_ref.key);
            const same_storage_table = if (previous.storage_table) |old|
                if (e.doc_ref.storage_table) |current| std.mem.eql(u8, old, current) else false
            else
                e.doc_ref.storage_table == null;
            if (same_logical_key and same_storage_table) {
                if (scope) |owner_scope| if (previous.scope.len > 0 and !std.mem.eql(u8, previous.scope, owner_scope)) {
                    try entries.append(a, .{ .table = previous.table, .storage_table = previous.storage_table, .key = previous.key, .doc_json = try controlled(a, "{}", previous.scope, previous.rendered_key, previous.alias, parsed.config_generation, curation_config.?.curation_revision, .remove, false, false), .skip_if_missing = true });
                };
                // The same key with the same canonical document is a
                // byte-stable replay (a retried resolution window
                // re-emits its artifact when the handoff marker did not
                // land). The state row proves the earlier batch
                // committed, so re-upserting adds nothing. Avoid a remote
                // write even though the sink's live transform is safe to
                // replay across a curator redirect.
                if (promotedRefMatches(previous, e) and (scope == null or previous.generation == parsed.config_generation and std.mem.eql(u8, previous.scope, scope.?))) continue;
            } else if (same_logical_key and previous.storage_table != null and e.doc_ref.storage_table != null) {
                // A physical table move with the same logical key cannot use
                // a redirect: that would point back to the old document.
                // Delete the old pinned copy in the same commit as the new one.
                try entries.append(a, .{
                    .table = previous.table,
                    .storage_table = previous.storage_table,
                    .key = previous.key,
                    .delete = true,
                });
            } else if (!same_logical_key) {
                const already_redirected = if (previous.rendered_key.len > 0)
                    !std.mem.eql(u8, previous.key, previous.rendered_key)
                else if (e.rendered_key.len > 0)
                    !std.mem.eql(u8, previous.key, e.rendered_key)
                else
                    false;
                if (scope != null and (already_redirected or e.identity_restored)) {
                    try entries.append(a, .{
                        .table = previous.table,
                        .storage_table = previous.storage_table,
                        .key = previous.key,
                        .doc_json = try controlled(a, "{}", if (previous.scope.len > 0) previous.scope else scope.?, previous.rendered_key, previous.alias, parsed.config_generation, curation_config.?.curation_revision, .remove, false, null),
                        .skip_if_missing = true,
                    });
                } else {
                    // A mention that previously promoted a DIFFERENT key in
                    // the same table has re-keyed (compositional identity
                    // following a merge): tombstone the old document with a
                    // merged_into redirect so it never lingers as a dead
                    // node, in the same atomic batch as the survivor's
                    // upsert.
                    try entries.append(a, .{
                        .table = previous.table,
                        .storage_table = previous.storage_table,
                        .key = previous.key,
                        .doc_json = if (scope) |owner_scope| try controlled(a, try buildMergedTombstoneDocAlloc(a, previous.table, e), owner_scope, previous.rendered_key, previous.alias, parsed.config_generation, curation_config.?.curation_revision, .redirect, false, false) else try buildMergedTombstoneDocAlloc(a, previous.table, e),
                    });
                }
            }
        }
        if (scope) |owner_scope| if (e.rendered_key.len > 0 and !std.mem.eql(u8, e.rendered_key, e.doc_ref.key)) {
            const patch = if (e.redirected_from != null) try buildMergedTombstoneDocAlloc(a, e.doc_ref.table, e) else "{}";
            try entries.append(a, .{ .table = e.doc_ref.table, .storage_table = e.doc_ref.storage_table, .key = e.rendered_key, .doc_json = try controlled(a, patch, owner_scope, e.rendered_key, e.surface_form, parsed.config_generation, curation_config.?.curation_revision, .redirect, false, false), .skip_if_missing = true });
        };
        try entries.append(a, .{
            .table = e.doc_ref.table,
            .storage_table = e.doc_ref.storage_table,
            .key = e.doc_ref.key,
            .doc_json = if (scope) |owner_scope| try controlled(a, try buildEntityDocAlloc(a, e), owner_scope, e.rendered_key, promotedAlias(e), parsed.config_generation, curation_config.?.curation_revision, .add, e.identity_restored, false) else try buildEntityDocAlloc(a, e),
        });
    }
    if (entries.items.len == 0 and promotable_count == prior.count()) return 0;
    const state_value = try stringifyPromotedKeysState(a, parsed.entities, &prior, parsed.config_generation, scope);
    if (entries.items.len == 0) {
        // Every remaining mention was a byte-stable replay, but the artifact
        // itself may have shrunk. Remove vanished mentions while retaining
        // the last accepted receipt for mentions temporarily under review.
        const unchanged = if (prior_raw) |prior_state| std.mem.eql(u8, prior_state, state_value) else promotable_count == 0;
        if (!unchanged) try store.put(state_key, state_value);
        return 0;
    }
    try checkEntries(a, resolution_key, entries.items);
    try DestinationAccess.check(access, a, external_principal, entries.items);
    const pending: @FieldType(PromotionIntent, "pending") = .{
        .config_generation = parsed.config_generation,
        .entries = entries.items,
        .receipt = state_value,
    };
    const intent = if (external_principal.len == 0)
        try std.json.Stringify.valueAlloc(a, .{ .version = @as(u32, 1), .pending = pending }, .{})
    else
        try std.json.Stringify.valueAlloc(a, PromotionIntent{ .version = 2, .external_principal = external_principal, .pending = pending }, .{});
    try store.put(state_key, intent);
    try sink.publish(gpa, a, resolution_key, entries.items);
    // Replace the admitted intent only after the batch commits. A crash or
    // lost reply now re-emits its exact bytes before diffing a newer artifact.
    try store.put(state_key, state_value);
    return entries.items.len;
}

/// Promote every changed resolution-artifact key in a replay record.
pub fn processRecordKeys(
    gpa: std.mem.Allocator,
    store: resolver_lib.ArtifactStore,
    changed_artifact_keys: []const []const u8,
    sink: EntitySink,
) !void {
    return try processRecordKeysMaybeSink(gpa, store, changed_artifact_keys, .{ .sink = sink }, null, null);
}

fn processRecordKeysMaybeSink(
    gpa: std.mem.Allocator,
    store: resolver_lib.ArtifactStore,
    changed_artifact_keys: []const []const u8,
    sink: ?PromotionSink,
    resolver_configs: ?[]const ResolverConfig,
    access: ?DestinationAccess,
) !void {
    for (changed_artifact_keys) |key| {
        if (!internal_keys.isResolutionArtifactKey(key)) continue;
        const concrete_sink = sink orelse return error.PromotionSinkUnavailable;
        _ = try processResolutionArtifactWithCatalog(gpa, store, key, concrete_sink, resolver_configs, access);
    }
}

pub const default_max_records_per_window: usize = 1024;
/// Leadership is exposed as a live predicate, not an event source. Keep a
/// bounded retry while promotion is pending so a follower that becomes leader
/// cannot strand an already-observed target behind a missed condition wake.
const blocked_retry_min_interval_ms: i64 = 50;
const blocked_retry_max_interval_ms: i64 = 1000;

fn nextBlockedRetryIntervalMs(current_ms: i64) i64 {
    return @min(current_ms *| 2, blocked_retry_max_interval_ms);
}

const CatchUpWindowResult = struct {
    max_seen: u64,
    blocked_missing_sink: bool = false,
};

/// Iterate replay records matching the promotion hint from `from_sequence`,
/// promoting each record's changed resolution artifacts. Returns the highest
/// sequence processed (or `from_sequence` if none, since `from_sequence` is
/// exclusive). Pure of the runtime's threading/state so it is unit-testable.
pub fn catchUpWindow(
    gpa: Allocator,
    replay_source: replay_source_mod.Source,
    store: resolver_lib.ArtifactStore,
    sink: EntitySink,
    from_sequence: u64,
    max_records: usize,
) !u64 {
    const result = try catchUpWindowMaybeSink(gpa, replay_source, store, .{ .sink = sink }, from_sequence, max_records, null, null);
    return result.max_seen;
}

fn catchUpWindowMaybeSink(
    gpa: Allocator,
    replay_source: replay_source_mod.Source,
    store: resolver_lib.ArtifactStore,
    sink: ?PromotionSink,
    from_sequence: u64,
    max_records: usize,
    catalog: ?*IndexManager,
    access: ?DestinationAccess,
) !CatchUpWindowResult {
    const Ctx = struct {
        gpa: Allocator,
        store: resolver_lib.ArtifactStore,
        sink: ?PromotionSink,
        catalog: ?*IndexManager,
        access: ?DestinationAccess,
        resolver_configs: ?[]ResolverConfig = null,
        max_seen: u64,

        fn consume(ptr: *anyopaque, sequence: u64, payload: []const u8) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var decoded = try change_journal_mod.decodeRecord(self.gpa, payload);
            defer decoded.deinit();
            // The catalog is needed only if this record can reach the sink.
            // Keep one snapshot for all matching artifacts in this window.
            if (self.sink != null and self.resolver_configs == null) {
                if (self.catalog) |manager| {
                    for (decoded.record.changed_artifact_keys) |key| {
                        if (!internal_keys.isResolutionArtifactKey(key)) continue;
                        self.resolver_configs = try manager.listResolvers(self.gpa);
                        break;
                    }
                }
            }
            try processRecordKeysMaybeSink(self.gpa, self.store, decoded.record.changed_artifact_keys, self.sink, self.resolver_configs, self.access);
            if (sequence > self.max_seen) self.max_seen = sequence;
        }
    };

    var ctx = Ctx{
        .gpa = gpa,
        .store = store,
        .sink = sink,
        .catalog = catalog,
        .access = access,
        .max_seen = from_sequence,
    };
    defer if (ctx.resolver_configs) |configs| {
        for (configs) |*cfg| cfg.deinit(gpa);
        gpa.free(configs);
    };
    const stats = replay_source.forEachMatchingRecord(gpa, from_sequence, .promotion, max_records, &ctx, Ctx.consume) catch |err| switch (err) {
        error.PromotionSinkUnavailable => return .{
            .max_seen = ctx.max_seen,
            .blocked_missing_sink = true,
        },
        else => return err,
    };
    // A batch bounded by scanned work can end on records without this hint;
    // they need nothing, so progress covers them too.
    return .{ .max_seen = @max(ctx.max_seen, stats.last_sequence) };
}

/// Managed worker that catches the promoter up on changed resolution artifacts.
/// Mirrors `ResolutionRuntime`: it wraps the shard store and replay source,
/// drains `applied_sequence` toward `target_sequence`, and persists the applied
/// sequence only after the entity upserts are durable, or when promotion is
/// explicitly disabled by policy.
pub const PromotionRuntime = struct {
    catalog: ?*IndexManager = null,
    destination_access: ?DestinationAccess = null,
    alloc: Allocator,
    store_handle: resolution_runtime.RuntimeStoreHandle,
    replay_source: replay_source_mod.Source,
    owner: ?PromotionOwner,
    /// Cross-shard entity write sink injected by the api/serving layer; null
    /// means promotion waits or is explicitly disabled, depending on
    /// `missing_sink_policy`. Must outlive the runtime.
    sink: ?EntitySink,
    sink_available: std.atomic.Value(bool),
    missing_sink_blocked: std.atomic.Value(bool),
    missing_sink_policy: MissingSinkPolicy,
    applied_sequence: @import("antfly_platform").atomic.Value(u64),
    target_sequence: @import("antfly_platform").atomic.Value(u64),
    error_count: @import("antfly_platform").atomic.Value(u64),
    shutdown_flag: std.atomic.Value(bool),
    catch_up_mutex: std.atomic.Mutex = .unlocked,
    worker_started: std.atomic.Value(bool) = .init(false),
    // A 32-bit generation doubles as the std.Io futex word. Advancing it before
    // every wake makes the predicate check + wait sequence race-free: a wake
    // that lands just before the wait changes the expected value, so the wait
    // returns immediately instead of sleeping on a missed notification.
    worker_wake_generation: std.atomic.Value(u32) = .init(0),
    worker_mutex: Io.Mutex = .init,
    io: ?Io,
    future: ?background_runtime_mod.MaintenanceScheduler.Handle,
    backend_runtime: ?*background_runtime_mod.BackendRuntime = null,
    scheduled_retry_generation: u64 = 0,
    scheduled_retry_delay_ms: i64 = blocked_retry_min_interval_ms,

    pub fn init(
        alloc: Allocator,
        store: anytype,
        replay_source: replay_source_mod.Source,
        backend_runtime: *background_runtime_mod.BackendRuntime,
        owner: ?PromotionOwner,
        sink: ?EntitySink,
        missing_sink_policy: MissingSinkPolicy,
    ) !PromotionRuntime {
        var store_handle = try resolution_runtime.initRuntimeStore(alloc, store);
        errdefer store_handle.deinit();
        const applied = try enrichment_state.loadAppliedSequence(alloc, store_handle.store, scope_name);
        // A resolution can be durable while its cross-table upsert is still
        // pending. Restore that target independently of graph replay/startup.
        const target = @max(applied, try replay_source.latestMatchingSequence(alloc, applied, .promotion));
        return .{
            .alloc = alloc,
            .store_handle = store_handle,
            .replay_source = replay_source,
            .owner = owner,
            .sink = sink,
            .sink_available = .init(sink != null),
            .missing_sink_blocked = .init(false),
            .missing_sink_policy = missing_sink_policy,
            .applied_sequence = .init(applied),
            .target_sequence = .init(target),
            .error_count = .init(0),
            .shutdown_flag = .init(false),
            .worker_started = .init(false),
            .worker_wake_generation = .init(0),
            .io = backend_runtime.io(),
            .backend_runtime = backend_runtime,
            .future = null,
        };
    }

    pub fn deinit(self: *PromotionRuntime) void {
        if (comptime @import("../engine_selection.zig").enabled) return @import("antfly_source_root").antfly_sources.storage_engine.call("promotionDeinit", .{self}) catch @panic("incompatible storage owner");
        self.stop();
        self.store_handle.deinit();
        self.* = undefined;
    }

    /// Raise the catch-up target; the worker loop drains toward it.
    pub fn notifySequence(self: *PromotionRuntime, sequence: u64) void {
        var advanced = false;
        var cur = self.target_sequence.load(.monotonic);
        while (sequence > cur) {
            cur = self.target_sequence.cmpxchgWeak(cur, sequence, .monotonic, .monotonic) orelse {
                advanced = true;
                break;
            };
        }
        if (advanced) self.wakeWorker();
    }

    pub const RetirementReadiness = enum { ready, pending, publication_not_owned };

    /// Caller holds catch_up_mutex, fencing the publisher and owner changes.
    /// Diagnostic strings are deliberately not part of the catalog contract.
    pub fn retirementReadinessLocked(self: *PromotionRuntime) RetirementReadiness {
        if (self.applied_sequence.load(.acquire) >= self.target_sequence.load(.acquire)) return .ready;
        if (self.owner) |owner| if (!owner.isLocalOwner()) return .publication_not_owned;
        return .pending;
    }

    pub fn stats(self: *PromotionRuntime) types.ReplayStageStats {
        const target = self.target_sequence.load(.acquire);
        const applied = self.applied_sequence.load(.acquire);
        const owner_blocked = applied < target and if (self.owner) |owner| !owner.isLocalOwner() else false;
        const sink_blocked = applied < target and
            !owner_blocked and
            !self.sink_available.load(.acquire) and
            self.missing_sink_policy == .wait and
            self.missing_sink_blocked.load(.acquire);
        const blocked = owner_blocked or sink_blocked;
        return .{
            .enabled = target > 0 or applied < target,
            .target_sequence = target,
            .applied_sequence = applied,
            .catch_up_required = applied < target,
            .blocked = blocked,
            .blocked_reason = if (owner_blocked) "not_source_group_leader" else if (sink_blocked) "missing_entity_sink" else "",
            .error_count = self.error_count.load(.monotonic),
        };
    }

    /// Inject (or clear) the source-shard promotion owner. Serialized with
    /// catch-up so ownership cannot change midway through a promotion window.
    pub fn setOwner(self: *PromotionRuntime, owner: ?PromotionOwner) void {
        lockMutex(&self.catch_up_mutex);
        defer self.catch_up_mutex.unlock();
        self.owner = owner;
        self.wakeWorker();
    }

    /// Inject (or clear) the entity sink after construction, taken under
    /// `catch_up_mutex` so it cannot tear against an in-flight catch-up.
    pub fn setSink(self: *PromotionRuntime, sink: ?EntitySink) void {
        lockMutex(&self.catch_up_mutex);
        defer self.catch_up_mutex.unlock();
        self.sink = sink;
        self.sink_available.store(sink != null, .release);
        if (sink != null) self.missing_sink_blocked.store(false, .release);
        self.wakeWorker();
    }

    pub fn start(self: *PromotionRuntime) !void {
        if (comptime @import("../engine_selection.zig").enabled) return @import("antfly_source_root").antfly_sources.storage_engine.call("promotionStart", .{self});
        const io = self.io orelse return;
        self.worker_mutex.lockUncancelable(io);
        defer self.worker_mutex.unlock(io);
        if (self.worker_started.load(.acquire)) return;
        self.shutdown_flag.store(false, .release);
        self.future = try (try self.backend_runtime.?.maintenanceScheduler()).registerClass(.propagation, self, workerStep);
        self.worker_started.store(true, .release);
        self.signalWorker(io);
    }

    pub fn stop(self: *PromotionRuntime) void {
        if (comptime @import("../engine_selection.zig").enabled) return @import("antfly_source_root").antfly_sources.storage_engine.call("promotionStop", .{self}) catch @panic("incompatible storage owner");
        self.shutdown_flag.store(true, .release);
        if (self.io) |io| {
            self.signalWorker(io);
        }
        if (self.future) |*future| {
            if (self.io) |io| {
                _ = future.await(io);
            }
            self.future = null;
        }
        self.worker_started.store(false, .release);
    }

    fn wakeWorker(self: *PromotionRuntime) void {
        if (self.backend_runtime) |backend| backend.wakeMaintenance(self);
        if (!self.worker_started.load(.acquire)) return;
        const io = self.io orelse return;
        self.signalWorker(io);
    }

    fn recordWorkerWake(self: *PromotionRuntime) void {
        _ = self.worker_wake_generation.fetchAdd(1, .release);
    }

    fn signalWorker(self: *PromotionRuntime, io: Io) void {
        self.recordWorkerWake();
        io.futexWake(u32, &self.worker_wake_generation.raw, std.math.maxInt(u32));
    }

    fn waitForWorkerSignal(self: *PromotionRuntime, io: Io, observed_wake_generation: u32, timeout_ms: ?i64) bool {
        if (self.worker_wake_generation.load(.acquire) != observed_wake_generation) return true;
        if (timeout_ms) |milliseconds| {
            io.futexWaitTimeout(
                u32,
                &self.worker_wake_generation.raw,
                observed_wake_generation,
                .{ .duration = .{
                    .raw = Io.Duration.fromMilliseconds(milliseconds),
                    .clock = .awake,
                } },
            ) catch return self.worker_wake_generation.load(.acquire) != observed_wake_generation;
        } else {
            io.futexWaitUncancelable(u32, &self.worker_wake_generation.raw, observed_wake_generation);
        }
        return self.worker_wake_generation.load(.acquire) != observed_wake_generation;
    }

    fn shouldDelayBlockedRetry(self: *PromotionRuntime, observed_wake_generation: u32) bool {
        return !self.shutdown_flag.load(.acquire) and
            self.applied_sequence.load(.acquire) < self.target_sequence.load(.acquire) and
            self.worker_wake_generation.load(.acquire) == observed_wake_generation;
    }

    /// Drain applied -> target. Serialized so the background worker and a
    /// synchronous driver (runUntilIdle) cannot process the same records at once;
    /// idempotent and safe to retry. `applied_sequence` is persisted only after
    /// durable upserts.
    pub fn catchUp(self: *PromotionRuntime) !void {
        if (comptime @import("../engine_selection.zig").enabled) return @import("antfly_source_root").antfly_sources.storage_engine.call("promotionCatchUp", .{self});
        lockMutex(&self.catch_up_mutex);
        defer self.catch_up_mutex.unlock();
        return self.catchUpLocked(false);
    }

    fn catchUpLocked(self: *PromotionRuntime, single_window: bool) !void {
        errdefer _ = self.error_count.fetchAdd(1, .monotonic);

        while (true) {
            const target = self.target_sequence.load(.acquire);
            const applied = self.applied_sequence.load(.acquire);
            if (applied >= target) {
                self.missing_sink_blocked.store(false, .release);
                return;
            }

            if (self.owner) |owner| {
                if (!owner.isLocalOwner()) return;
            }

            var das = resolution_runtime.DbArtifactStore(backend_erased.Store){ .store = &self.store_handle.store };
            const result = if (self.sink) |sink| result: {
                self.missing_sink_blocked.store(false, .release);
                break :result try catchUpWindowMaybeSink(
                    self.alloc,
                    self.replay_source,
                    das.artifactStore(),
                    .{ .sink = sink, .work = sink.acquirePromotionWork() catch |err| switch (err) {
                        error.NotLeader, error.ShardWorkChanged => return,
                        else => return err,
                    } },
                    // from_sequence is exclusive (records with seq > from), matching
                    // the derived workers, which pass their applied_sequence.
                    applied,
                    default_max_records_per_window,
                    self.catalog,
                    self.destination_access,
                );
            } else result: {
                if (self.missing_sink_policy == .disabled) {
                    self.missing_sink_blocked.store(false, .release);
                    try enrichment_state.saveAppliedSequence(self.store_handle.store, scope_name, target);
                    self.applied_sequence.store(target, .release);
                    return;
                }
                break :result try catchUpWindowMaybeSink(
                    self.alloc,
                    self.replay_source,
                    das.artifactStore(),
                    null,
                    applied,
                    default_max_records_per_window,
                    self.catalog,
                    self.destination_access,
                );
            };

            if (result.blocked_missing_sink) {
                if (result.max_seen > applied) {
                    try enrichment_state.saveAppliedSequence(self.store_handle.store, scope_name, result.max_seen);
                    self.applied_sequence.store(result.max_seen, .release);
                }
                self.missing_sink_blocked.store(true, .release);
                return;
            }

            const max_seen = result.max_seen;
            if (max_seen <= applied) {
                self.missing_sink_blocked.store(false, .release);
                try enrichment_state.saveAppliedSequence(self.store_handle.store, scope_name, target);
                self.applied_sequence.store(target, .release);
                return;
            }
            try enrichment_state.saveAppliedSequence(self.store_handle.store, scope_name, max_seen);
            self.applied_sequence.store(max_seen, .release);
            if (single_window) return;
        }
    }

    fn workerStep(self: *PromotionRuntime) ?u64 {
        if (self.shutdown_flag.load(.acquire)) return null;
        if (self.applied_sequence.load(.acquire) >= self.target_sequence.load(.acquire)) return null;
        if (!self.catch_up_mutex.tryLock()) return 25;
        defer self.catch_up_mutex.unlock();
        const generation = self.worker_wake_generation.load(.acquire);
        if (generation != self.scheduled_retry_generation) {
            self.scheduled_retry_generation = generation;
            self.scheduled_retry_delay_ms = blocked_retry_min_interval_ms;
        }
        self.catchUpLocked(true) catch |err| {
            std.log.warn("promotion catch-up failed: {s}", .{@errorName(err)});
            const delay = self.scheduled_retry_delay_ms;
            self.scheduled_retry_delay_ms = nextBlockedRetryIntervalMs(delay);
            return @intCast(delay);
        };
        if (self.applied_sequence.load(.acquire) < self.target_sequence.load(.acquire) and self.shouldDelayBlockedRetry(generation)) {
            const delay = self.scheduled_retry_delay_ms;
            self.scheduled_retry_delay_ms = nextBlockedRetryIntervalMs(delay);
            return @intCast(delay);
        }
        self.scheduled_retry_delay_ms = blocked_retry_min_interval_ms;
        return 0;
    }
};

fn lockMutex(mutex: *std.atomic.Mutex) void {
    platform_sync.lockYielding(mutex);
}

const testing = std.testing;

// Share the production replay path and test transports with the DB VOPR
// campaign. Only the artifact store and remote sink are simulated.
pub const DomainReplayFixture = if (@import("builtin").is_test) struct {
    data: MapStore,
    capture: CaptureSink,
    const runtime = @import("resolution_runtime.zig");
    const prefix = "knowledge/v1/facts/{domain}/";
    const cfg = ResolverConfig{ .name = "facts", .table = "entities", .source_artifact = "facts", .resolution_artifact = "resolved", .key_template = prefix ++ "{{ slug _entity.text }}", .candidate_key_prefix = prefix, .config_generation = 1, .promote = true };

    pub fn init(a: Allocator) @This() {
        return .{ .data = .{ .alloc = a }, .capture = .{ .alloc = a } };
    }
    pub fn deinit(self: *@This()) void {
        self.data.deinit();
        self.capture.deinit();
    }
    pub fn calls(self: *@This()) usize {
        return self.capture.batch_calls;
    }
    pub fn lastKey(self: *@This()) []const u8 {
        return self.capture.keys.items[self.capture.keys.items.len - 1];
    }
    pub fn step(self: *@This(), document: []const u8, lose_reply: bool, substitute: ?[]const u8) !void {
        var arena = std.heap.ArenaAllocator.init(self.data.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        try cfg.validate();
        const key = try internal_keys.artifactNamedPrefixAlloc(a, document, "asset", "facts");
        try self.data.put(key,
            \\{"entities":[{"id":"one","label":"person","text":"Alice"}]}
        );
        const outcome = (try runtime.processChangedExtraction(a, &.{cfg}, self.data.store(), null, key, null, null)).?;
        if (substitute) |other| {
            const foreign = try internal_keys.resolutionArtifactKeyAlloc(a, other, "resolved");
            const bytes = (try self.data.store().get(a, foreign)) orelse return error.MissingTestArtifact;
            try self.data.put(outcome.resolution_key, bytes);
        }
        self.capture.lost_replies = @intFromBool(lose_reply);
        _ = try processResolutionArtifactWithCatalog(a, self.data.store(), outcome.resolution_key, .{ .sink = self.capture.sink() }, &.{cfg}, null);
    }
} else void;

/// In-memory ArtifactStore for tests (holds resolution artifacts).
const MapStore = struct {
    alloc: std.mem.Allocator,
    map: std.StringHashMapUnmanaged([]u8) = .empty,
    put_count: usize = 0,

    pub fn deinit(self: *MapStore) void {
        var it = self.map.iterator();
        while (it.next()) |e| {
            self.alloc.free(e.key_ptr.*);
            self.alloc.free(e.value_ptr.*);
        }
        self.map.deinit(self.alloc);
    }

    fn put(self: *MapStore, key: []const u8, value: []const u8) !void {
        const owned_value = try self.alloc.dupe(u8, value);
        errdefer self.alloc.free(owned_value);
        const gop = try self.map.getOrPut(self.alloc, key);
        if (gop.found_existing) self.alloc.free(gop.value_ptr.*) else gop.key_ptr.* = try self.alloc.dupe(u8, key);
        gop.value_ptr.* = owned_value;
        self.put_count += 1;
    }

    pub fn backendStore(self: *MapStore) BackendStore {
        return .{ .store_ptr = self };
    }

    fn store(self: *MapStore) resolver_lib.ArtifactStore {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = resolver_lib.ArtifactStore.VTable{ .get = get, .put = putFn, .delete = deleteFn };

    fn get(ptr: *anyopaque, allocator: std.mem.Allocator, key: []const u8) anyerror!?[]u8 {
        const self: *MapStore = @ptrCast(@alignCast(ptr));
        const v = self.map.get(key) orelse return null;
        return try allocator.dupe(u8, v);
    }
    fn putFn(ptr: *anyopaque, key: []const u8, value: []const u8) anyerror!void {
        const self: *MapStore = @ptrCast(@alignCast(ptr));
        try self.put(key, value);
    }
    fn deleteFn(ptr: *anyopaque, key: []const u8) anyerror!void {
        const self: *MapStore = @ptrCast(@alignCast(ptr));
        if (self.map.fetchRemove(key)) |kv| {
            self.alloc.free(kv.key);
            self.alloc.free(kv.value);
        }
    }

    const BackendStore = struct {
        store_ptr: *MapStore,

        pub fn capabilities(_: BackendStore) backend_erased.types.Capabilities {
            return .{ .cursors = false };
        }

        pub fn beginRead(self: BackendStore) !ReadTxn {
            return .{ .store_ptr = self.store_ptr };
        }

        pub fn beginWrite(self: BackendStore) !WriteTxn {
            return .{ .store_ptr = self.store_ptr };
        }

        pub fn beginBatch(self: BackendStore) !WriteTxn {
            return self.beginWrite();
        }
    };

    const ReadTxn = struct {
        store_ptr: *MapStore,

        pub fn abort(_: *ReadTxn) void {}

        pub fn get(self: *ReadTxn, key: []const u8) ![]const u8 {
            return self.store_ptr.map.get(key) orelse error.NotFound;
        }

        pub fn openCursor(_: *ReadTxn) !EmptyCursor {
            return error.Unsupported;
        }
    };

    const WriteTxn = struct {
        store_ptr: *MapStore,

        pub fn abort(_: *WriteTxn) void {}

        pub fn commit(_: *WriteTxn) !void {}

        pub fn get(self: *WriteTxn, key: []const u8) ![]const u8 {
            return self.store_ptr.map.get(key) orelse error.NotFound;
        }

        pub fn put(self: *WriteTxn, key: []const u8, value: []const u8) !void {
            try self.store_ptr.put(key, value);
        }

        pub fn delete(self: *WriteTxn, key: []const u8) !void {
            if (self.store_ptr.map.fetchRemove(key)) |kv| {
                self.store_ptr.alloc.free(kv.key);
                self.store_ptr.alloc.free(kv.value);
            } else return error.NotFound;
        }

        pub fn openCursor(_: *WriteTxn) !EmptyCursor {
            return error.Unsupported;
        }
    };

    const EmptyCursor = struct {
        pub fn close(_: *EmptyCursor) void {}
        pub fn first(_: *EmptyCursor) !backend_erased.Entry {
            return error.NotFound;
        }
        pub fn last(_: *EmptyCursor) !backend_erased.Entry {
            return error.NotFound;
        }
        pub fn next(_: *EmptyCursor) !backend_erased.Entry {
            return error.NotFound;
        }
        pub fn prev(_: *EmptyCursor) !backend_erased.Entry {
            return error.NotFound;
        }
        pub fn seekAtOrAfter(_: *EmptyCursor, _: []const u8) !backend_erased.Entry {
            return error.NotFound;
        }
        pub fn seekAtOrBefore(_: *EmptyCursor, _: []const u8) !backend_erased.Entry {
            return error.NotFound;
        }
    };
};

/// Capturing entity sink for tests.
const CaptureSink = struct {
    alloc: std.mem.Allocator,
    keys: std.ArrayListUnmanaged([]u8) = .empty,
    tables: std.ArrayListUnmanaged([]u8) = .empty,
    storage_tables: std.ArrayListUnmanaged(?[]u8) = .empty,
    docs: std.ArrayListUnmanaged([]u8) = .empty,
    deletes: std.ArrayListUnmanaged(bool) = .empty,
    batch_calls: usize = 0,
    lost_replies: usize = 0,

    pub fn deinit(self: *CaptureSink) void {
        for (self.keys.items) |k| self.alloc.free(k);
        for (self.tables.items) |t| self.alloc.free(t);
        for (self.storage_tables.items) |maybe_table| if (maybe_table) |table| self.alloc.free(table);
        for (self.docs.items) |d| self.alloc.free(d);
        self.keys.deinit(self.alloc);
        self.tables.deinit(self.alloc);
        self.storage_tables.deinit(self.alloc);
        self.docs.deinit(self.alloc);
        self.deletes.deinit(self.alloc);
    }

    fn sink(self: *CaptureSink) EntitySink {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = EntitySink.VTable{ .upsert = upsert, .upsert_batch = upsertBatch };

    fn record(self: *CaptureSink, table: []const u8, storage_table: ?[]const u8, key: []const u8, doc_json: []const u8, delete: bool) anyerror!void {
        try self.tables.append(self.alloc, try self.alloc.dupe(u8, table));
        try self.storage_tables.append(self.alloc, if (storage_table) |physical| try self.alloc.dupe(u8, physical) else null);
        try self.keys.append(self.alloc, try self.alloc.dupe(u8, key));
        try self.docs.append(self.alloc, try self.alloc.dupe(u8, doc_json));
        try self.deletes.append(self.alloc, delete);
    }

    fn upsert(ptr: *anyopaque, allocator: std.mem.Allocator, table: []const u8, key: []const u8, doc_json: []const u8) anyerror!void {
        _ = allocator;
        const self: *CaptureSink = @ptrCast(@alignCast(ptr));
        try self.record(table, null, key, doc_json, false);
    }

    fn upsertBatch(ptr: *anyopaque, allocator: std.mem.Allocator, entries: []const EntityUpsert) anyerror!void {
        _ = allocator;
        const self: *CaptureSink = @ptrCast(@alignCast(ptr));
        self.batch_calls += 1;
        for (entries) |e| try self.record(e.table, e.storage_table, e.key, e.doc_json, e.delete);
        if (self.lost_replies > 0) {
            self.lost_replies -= 1;
            return error.HttpConnectionClosing;
        }
    }
};

const ToggleOwner = struct {
    local_owner: bool,

    fn owner(self: *ToggleOwner) PromotionOwner {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = PromotionOwner.VTable{ .is_local_owner = isLocalOwner };

    fn isLocalOwner(ptr: *anyopaque) bool {
        const self: *ToggleOwner = @ptrCast(@alignCast(ptr));
        return self.local_owner;
    }
};

const AtomicToggleOwner = struct {
    local_owner: std.atomic.Value(bool) = .init(false),

    fn owner(self: *AtomicToggleOwner) PromotionOwner {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = PromotionOwner.VTable{ .is_local_owner = isLocalOwner };

    fn isLocalOwner(ptr: *anyopaque) bool {
        const self: *AtomicToggleOwner = @ptrCast(@alignCast(ptr));
        return self.local_owner.load(.acquire);
    }
};

const sample_resolution =
    \\{"config_generation":3,"entities":[
    \\  {"local_id":"e0","doc_ref":{"table":"entities","key":"person/ada_lovelace"},"confidence":0.98,"decision":"new","label":"person","canonical_name":"Ada Lovelace","surface_form":"Ada Lovelace"},
    \\  {"local_id":"e1","doc_ref":{"table":"entities","key":"org/antfly"},"confidence":1.0,"decision":"match","label":"org","canonical_name":"Antfly","surface_form":"Antfly DB"}
    \\]}
;

test "processResolutionArtifact upserts a canonical entity per resolved mention" {
    const alloc = testing.allocator;
    var map = MapStore{ .alloc = alloc };
    defer map.deinit();

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);
    try map.put(resolution_key, sample_resolution);

    var capture = CaptureSink{ .alloc = alloc };
    defer capture.deinit();

    const promoted = try processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink());
    try testing.expectEqual(@as(usize, 2), promoted);

    // Both entities promoted in a single atomic batch (one transaction).
    try testing.expectEqual(@as(usize, 1), capture.batch_calls);
    try testing.expectEqual(@as(usize, 2), capture.keys.items.len);
    try testing.expectEqualStrings("entities", capture.tables.items[0]);
    try testing.expectEqualStrings("person/ada_lovelace", capture.keys.items[0]);
    try testing.expect(std.mem.indexOf(u8, capture.docs.items[0], "\"canonical_name\":\"Ada Lovelace\"") != null);
    try testing.expect(std.mem.indexOf(u8, capture.docs.items[0], "\"aliases\":[\"Ada Lovelace\"]") != null);
    try testing.expect(std.mem.indexOf(u8, capture.docs.items[0], "\"entity_type\":\"person\"") != null);
    try testing.expectEqualStrings("org/antfly", capture.keys.items[1]);
    try testing.expect(std.mem.indexOf(u8, capture.docs.items[1], "\"canonical_name\":\"Antfly\"") != null);
    try testing.expect(std.mem.indexOf(u8, capture.docs.items[1], "\"aliases\":[\"Antfly DB\"]") != null);

    // A missing artifact promotes nothing.
    try testing.expectEqual(@as(usize, 0), try processResolutionArtifact(alloc, map.store(), "no-such-key", capture.sink()));
}

test "processResolutionArtifact atomically moves a pinned physical destination" {
    const alloc = testing.allocator;
    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);
    var capture = CaptureSink{ .alloc = alloc };
    defer capture.deinit();
    try map.put(resolution_key,
        \\{"config_generation":1,"entities":[{"local_id":"e0","doc_ref":{"table":"entities","storage_table":"table:old","key":"person/ada"},"confidence":1,"decision":"new","label":"person","canonical_name":"Ada","surface_form":"Ada"}]}
    );
    try testing.expectEqual(@as(usize, 1), try processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));
    try testing.expectEqualStrings("table:old", capture.storage_tables.items[0].?);

    try map.put(resolution_key,
        \\{"config_generation":1,"entities":[{"local_id":"e0","doc_ref":{"table":"entities","storage_table":"table:new","key":"person/ada"},"confidence":1,"decision":"new","label":"person","canonical_name":"Ada","surface_form":"Ada"}]}
    );
    try testing.expectEqual(@as(usize, 2), try processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));
    try testing.expectEqualStrings("table:old", capture.storage_tables.items[1].?);
    try testing.expect(capture.deletes.items[1]);
    try testing.expectEqualStrings("person/ada", capture.keys.items[1]);
    try testing.expectEqualStrings("table:new", capture.storage_tables.items[2].?);
    try testing.expect(!capture.deletes.items[2]);
    try testing.expectEqual(@as(usize, 0), try processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));
    try testing.expectEqual(@as(usize, 3), capture.keys.items.len);

    // Without a pinned new physical table, the old destination may still be
    // the live one. Re-upsert the logical key without issuing a blind delete.
    try map.put(resolution_key,
        \\{"config_generation":1,"entities":[{"local_id":"e0","doc_ref":{"table":"entities","key":"person/ada"},"confidence":1,"decision":"new","label":"person","canonical_name":"Ada","surface_form":"Ada"}]}
    );
    try testing.expectEqual(@as(usize, 1), try processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));
    try testing.expect(!capture.deletes.items[3]);
}

test "processResolutionArtifact recovers a lost reply before diffing a newer canonical key" {
    const alloc = testing.allocator;
    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "events_resolution_v1");
    defer alloc.free(resolution_key);
    const state_key = try promotedKeysStateKeyAlloc(alloc, resolution_key);
    defer alloc.free(state_key);
    var capture = CaptureSink{ .alloc = alloc, .lost_replies = 2 };
    defer capture.deinit();
    try map.put(resolution_key,
        \\{"config_generation":1,"entities":[{"local_id":"v0","doc_ref":{"table":"events","key":"event/provisional"},"confidence":1,"decision":"new","label":"event","canonical_name":"Ada spoke."}]}
    );
    try testing.expectError(error.HttpConnectionClosing, processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));
    const intent = try alloc.dupe(u8, map.map.get(state_key).?);
    defer alloc.free(intent);
    try map.put(resolution_key,
        \\{"config_generation":1,"entities":[{"local_id":"v0","doc_ref":{"table":"events","key":"event/canonical"},"confidence":1,"decision":"new","label":"event","canonical_name":"Ada spoke."}]}
    );
    // A second uncertain outcome cannot replace the admitted batch with a
    // newer one or accumulate an unbounded history of provisional keys.
    try testing.expectError(error.HttpConnectionClosing, processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));
    try testing.expectEqualStrings(intent, map.map.get(state_key).?);
    try testing.expectEqual(@as(usize, 2), try processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));
    try testing.expectEqualStrings("event/provisional", capture.keys.items[0]);
    try testing.expectEqualStrings("event/provisional", capture.keys.items[1]);
    try testing.expectEqualStrings("event/provisional", capture.keys.items[2]);
    try testing.expectEqualStrings("event/provisional", capture.keys.items[3]);
    try testing.expect(std.mem.indexOf(u8, capture.docs.items[3], "\"merged_into\":\"event/canonical\"") != null);
    try testing.expectEqualStrings("event/canonical", capture.keys.items[4]);
    try testing.expectEqual(@as(usize, 0), try processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));
}

test "processResolutionArtifact tombstones the prior key when a mention re-keys" {
    const alloc = testing.allocator;
    var map = MapStore{ .alloc = alloc };
    defer map.deinit();

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "events_resolution_v1");
    defer alloc.free(resolution_key);
    try map.put(resolution_key,
        \\{"config_generation":1,"entities":[
        \\  {"local_id":"v0","doc_ref":{"table":"events","key":"event/provisional"},"confidence":1.0,"decision":"new","label":"event","canonical_name":"Ada spoke.","surface_form":"Ada spoke."}
        \\]}
    );
    var capture = CaptureSink{ .alloc = alloc };
    defer capture.deinit();
    try testing.expectEqual(@as(usize, 1), try processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));

    try map.put(resolution_key,
        \\{"config_generation":1,"entities":[{"local_id":"v0","doc_ref":{"table":"events","key":"event/canonical"},"confidence":0.7,"decision":"review","label":"event","canonical_name":"Ada spoke."}]}
    );
    try testing.expectEqual(@as(usize, 0), try processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));
    try testing.expectEqual(@as(usize, 1), capture.keys.items.len);

    // The sibling re-drive re-keys the mention onto its canonical
    // compositional identity. Promotion is upsert-only, so without the
    // promoted-keys diff the provisional document would linger as a dead
    // node; instead it becomes a merged_into redirect in the same batch as
    // the survivor's upsert.
    try map.put(resolution_key,
        \\{"config_generation":1,"entities":[
        \\  {"local_id":"v0","doc_ref":{"table":"events","key":"event/canonical"},"confidence":1.0,"decision":"new","label":"event","canonical_name":"Ada spoke.","surface_form":"Ada spoke."}
        \\]}
    );
    try testing.expectEqual(@as(usize, 2), try processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));
    try testing.expectEqual(@as(usize, 3), capture.keys.items.len);
    try testing.expectEqualStrings("event/provisional", capture.keys.items[1]);
    try testing.expect(std.mem.indexOf(u8, capture.docs.items[1], "\"merged_into\":\"event/canonical\"") != null);
    try testing.expectEqualStrings("event/canonical", capture.keys.items[2]);

    // A byte-stable replay re-emits neither the tombstone nor the survivor:
    // the state row proves both already committed.
    try testing.expectEqual(@as(usize, 0), try processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));
    try testing.expectEqual(@as(usize, 3), capture.keys.items.len);
}

test "processResolutionArtifact tombstones the prior physical destination after re-key" {
    const alloc = testing.allocator;
    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "events_resolution_v1");
    defer alloc.free(resolution_key);
    var capture = CaptureSink{ .alloc = alloc };
    defer capture.deinit();

    try map.put(resolution_key,
        \\{"config_generation":1,"entities":[{"local_id":"v0","doc_ref":{"table":"events","storage_table":"table:old","key":"event/provisional"},"confidence":1,"decision":"new","label":"event","canonical_name":"Ada spoke.","surface_form":"Ada spoke."}]}
    );
    try testing.expectEqual(@as(usize, 1), try processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));

    try map.put(resolution_key,
        \\{"config_generation":1,"entities":[{"local_id":"v0","doc_ref":{"table":"events","storage_table":"table:new","key":"event/canonical"},"confidence":1,"decision":"new","label":"event","canonical_name":"Ada spoke.","surface_form":"Ada spoke."}]}
    );
    try testing.expectEqual(@as(usize, 2), try processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));
    try testing.expectEqual(@as(usize, 2), capture.batch_calls);
    try testing.expectEqualStrings("event/provisional", capture.keys.items[1]);
    try testing.expectEqualStrings("table:old", capture.storage_tables.items[1].?);
    try @import("antfly-json").testing.expectSubsetJsonText(
        alloc,
        "{\"merged_into\":\"event/canonical\"}",
        capture.docs.items[1],
    );
    try testing.expectEqualStrings("event/canonical", capture.keys.items[2]);
    try testing.expectEqualStrings("table:new", capture.storage_tables.items[2].?);
    try @import("antfly-json").testing.expectSubsetJsonText(
        alloc,
        "{\"canonical_name\":\"Ada spoke.\"}",
        capture.docs.items[2],
    );
}

test "processResolutionArtifact redirects a curated move to another logical table" {
    const alloc = testing.allocator;
    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);
    var capture = CaptureSink{ .alloc = alloc };
    defer capture.deinit();

    try map.put(resolution_key,
        \\{"config_generation":1,"entities":[{"local_id":"e0","doc_ref":{"table":"people","storage_table":"table:people","key":"person/ada"},"confidence":1,"decision":"new","label":"person","canonical_name":"Ada"}]}
    );
    try testing.expectEqual(@as(usize, 1), try processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));
    try map.put(resolution_key,
        \\{"config_generation":1,"entities":[{"local_id":"e0","doc_ref":{"table":"curated","storage_table":"table:curated","key":"person/ada"},"confidence":1,"decision":"match","label":"person","canonical_name":"Ada"}]}
    );
    try testing.expectEqual(@as(usize, 2), try processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));
    try testing.expectEqualStrings("people", capture.tables.items[1]);
    try testing.expectEqualStrings("table:people", capture.storage_tables.items[1].?);
    try @import("antfly-json").testing.expectSubsetJsonText(alloc, "{\"merged_into\":\"person/ada\",\"merged_into_table\":\"curated\"}", capture.docs.items[1]);
    try testing.expectEqualStrings("curated", capture.tables.items[2]);
    try testing.expectEqualStrings("table:curated", capture.storage_tables.items[2].?);
}

test "processResolutionArtifact skips a byte-stable replay of an already-promoted decision" {
    const alloc = testing.allocator;
    var map = MapStore{ .alloc = alloc };
    defer map.deinit();

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);
    try map.put(resolution_key, sample_resolution);

    var capture = CaptureSink{ .alloc = alloc };
    defer capture.deinit();

    try testing.expectEqual(@as(usize, 2), try processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));
    try testing.expectEqual(@as(usize, 1), capture.batch_calls);
    try testing.expectEqual(@as(usize, 2), capture.keys.items.len);

    // A retried resolution window re-emits the identical artifact (its
    // handoff marker did not land). The entities are already durable, so the
    // promoter must not issue redundant remote writes. Destination transforms
    // remain replay-safe even when this source-side state has not landed.
    const puts_before_replay = map.put_count;
    try testing.expectEqual(@as(usize, 0), try processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));
    try testing.expectEqual(puts_before_replay, map.put_count);
    try testing.expectEqual(@as(usize, 1), capture.batch_calls);
    try testing.expectEqual(@as(usize, 2), capture.keys.items.len);

    // A changed canonical document for the same key (a new surface form
    // joins the alias union) still promotes, and only that mention.
    try map.put(resolution_key,
        \\{"config_generation":3,"entities":[
        \\  {"local_id":"e0","doc_ref":{"table":"entities","key":"person/ada_lovelace"},"confidence":0.98,"decision":"new","label":"person","canonical_name":"Ada Lovelace","surface_form":"Countess of Lovelace"},
        \\  {"local_id":"e1","doc_ref":{"table":"entities","key":"org/antfly"},"confidence":1.0,"decision":"match","label":"org","canonical_name":"Antfly","surface_form":"Antfly DB"}
        \\]}
    );
    try testing.expectEqual(@as(usize, 1), try processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));
    try testing.expectEqual(@as(usize, 2), capture.batch_calls);
    try testing.expectEqual(@as(usize, 3), capture.keys.items.len);
    try testing.expectEqualStrings("person/ada_lovelace", capture.keys.items[2]);
    try testing.expect(std.mem.indexOf(u8, capture.docs.items[2], "\"aliases\":[\"Countess of Lovelace\"]") != null);

    // The durable state holds fields directly, without an escaped copy of
    // the sink document. A replay of this new state skips the sink.
    const state_key = try promotedKeysStateKeyAlloc(alloc, resolution_key);
    defer alloc.free(state_key);
    const state = map.map.get(state_key).?;
    try testing.expect(std.mem.indexOf(u8, state, "\"e0\":[\"entities\",\"person/ada_lovelace\",null,\"person\",\"Ada Lovelace\",\"Countess of Lovelace\"]") != null);
    try testing.expect(std.mem.indexOf(u8, state, "\"doc\"") == null);
    try testing.expectEqual(@as(usize, 0), try processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));
    try testing.expectEqual(@as(usize, 3), capture.keys.items.len);

    // Dropping a mention changes the companion row without another sink call.
    try map.put(resolution_key,
        \\{"config_generation":3,"entities":[
        \\  {"local_id":"e0","doc_ref":{"table":"entities","key":"person/ada_lovelace"},"confidence":0.98,"decision":"new","label":"person","canonical_name":"Ada Lovelace","surface_form":"Countess of Lovelace"}
        \\]}
    );
    try testing.expectEqual(@as(usize, 0), try processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));
    try testing.expectEqual(@as(usize, 3), capture.keys.items.len);
    try testing.expect(std.mem.indexOf(u8, map.map.get(state_key).?, "\"e1\"") == null);
}

test "processResolutionArtifact leaves review-band mentions unpromoted" {
    const alloc = testing.allocator;
    var map = MapStore{ .alloc = alloc };
    defer map.deinit();

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:review", "resolution_v1");
    defer alloc.free(resolution_key);
    try map.put(resolution_key,
        \\{"config_generation":3,"entities":[
        \\  {"local_id":"e0","doc_ref":{"table":"entities","key":"person/ada_review"},"confidence":0.72,"decision":"review","label":"person","canonical_name":"Ada Lovelace","surface_form":"Ada Lovelace"},
        \\  {"local_id":"e1","doc_ref":{"table":"entities","key":"org/antfly"},"confidence":1.0,"decision":"match","label":"org","canonical_name":"Antfly","surface_form":"Antfly DB"}
        \\]}
    );

    var capture = CaptureSink{ .alloc = alloc };
    defer capture.deinit();

    const promoted = try processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink());
    try testing.expectEqual(@as(usize, 1), promoted);
    try testing.expectEqual(@as(usize, 1), capture.batch_calls);
    try testing.expectEqual(@as(usize, 1), capture.keys.items.len);
    try testing.expectEqualStrings("org/antfly", capture.keys.items[0]);
}

test "processResolutionArtifact fails closed on malformed resolution artifacts" {
    const alloc = testing.allocator;
    var map = MapStore{ .alloc = alloc };
    defer map.deinit();

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:bad", "resolution_v1");
    defer alloc.free(resolution_key);
    try map.put(resolution_key, "{}");

    var capture = CaptureSink{ .alloc = alloc };
    defer capture.deinit();

    try testing.expectError(error.InvalidResolution, processResolutionArtifact(alloc, map.store(), resolution_key, capture.sink()));
    try testing.expectEqual(@as(usize, 0), capture.keys.items.len);
}

/// Minimal replay Source for tests: replays a fixed list of encoded records.
const FakeSource = struct {
    const Rec = struct { sequence: u64, payload: []const u8 };
    records: []const Rec,

    fn source(self: *FakeSource) replay_source_mod.Source {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = replay_source_mod.Source.VTable{
        .open_matching_cursor = openCursor,
        .for_each_matching_record = forEach,
        .latest_matching_sequence = latest,
        .collect_enrichment_document_groups = collectGroups,
        .is_sequence_visible = isVisible,
    };

    fn forEach(
        ptr: *anyopaque,
        alloc: Allocator,
        from_sequence: u64,
        hint: replay_source_mod.TargetHint,
        max_matched_entries: usize,
        ctx: *anyopaque,
        consume: *const fn (ctx: *anyopaque, sequence: u64, payload: []const u8) anyerror!void,
    ) anyerror!replay_source_mod.MatchingRecordStats {
        _ = alloc;
        _ = hint;
        const self: *FakeSource = @ptrCast(@alignCast(ptr));
        var matched: usize = 0;
        var last: u64 = 0;
        for (self.records) |rec| {
            if (rec.sequence <= from_sequence) continue; // exclusive, matching the real source
            if (max_matched_entries != 0 and matched >= max_matched_entries) break;
            try consume(ctx, rec.sequence, rec.payload);
            matched += 1;
            last = rec.sequence;
        }
        return .{ .matched_entries = matched, .last_sequence = last };
    }

    pub fn openCursor(_: *anyopaque, _: Allocator, _: u64, _: replay_source_mod.TargetHint) anyerror!replay_source_mod.MatchingCursor {
        return error.Unsupported;
    }
    fn latest(ptr: *anyopaque, _: Allocator, from_sequence: u64, hint: replay_source_mod.TargetHint) anyerror!u64 {
        const self: *FakeSource = @ptrCast(@alignCast(ptr));
        var last = from_sequence;
        for (self.records) |record| {
            if (record.sequence > last and try change_journal_mod.encodedRecordHasHint(record.payload, hint)) last = record.sequence;
        }
        return last;
    }
    fn collectGroups(_: *anyopaque, _: Allocator, _: u64) anyerror![]replay_source_mod.PendingDocumentGroup {
        return error.Unsupported;
    }
    fn isVisible(_: *anyopaque, _: u64) anyerror!bool {
        return error.Unsupported;
    }
};

test "catchUpWindow promotes resolution artifacts referenced by a replay record" {
    const alloc = testing.allocator;
    var map = MapStore{ .alloc = alloc };
    defer map.deinit();

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);
    try map.put(resolution_key, sample_resolution);

    const payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 9,
        .changed_artifact_keys = &.{resolution_key},
        .target_hints = &.{.promotion},
    });
    defer alloc.free(payload);

    var fake_source = FakeSource{ .records = &.{.{ .sequence = 9, .payload = payload }} };
    var capture = CaptureSink{ .alloc = alloc };
    defer capture.deinit();

    const max_seen = try catchUpWindow(alloc, fake_source.source(), map.store(), capture.sink(), 1, 0);
    try testing.expectEqual(@as(u64, 9), max_seen);
    try testing.expectEqual(@as(usize, 2), capture.keys.items.len);
}

test "catchUpWindow leaves replay unapplied when a resolution artifact is malformed" {
    const alloc = testing.allocator;
    var map = MapStore{ .alloc = alloc };
    defer map.deinit();

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:bad", "resolution_v1");
    defer alloc.free(resolution_key);
    try map.put(resolution_key, "{}");

    const payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 9,
        .changed_artifact_keys = &.{resolution_key},
        .target_hints = &.{.promotion},
    });
    defer alloc.free(payload);

    var fake_source = FakeSource{ .records = &.{.{ .sequence = 9, .payload = payload }} };
    var capture = CaptureSink{ .alloc = alloc };
    defer capture.deinit();

    try testing.expectError(error.InvalidResolution, catchUpWindow(alloc, fake_source.source(), map.store(), capture.sink(), 1, 0));
    try testing.expectEqual(@as(usize, 0), capture.keys.items.len);
}

test "PromotionRuntime waits on source-shard leadership before promoting" {
    const alloc = testing.allocator;
    var map = MapStore{ .alloc = alloc };
    defer map.deinit();

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);
    try map.put(resolution_key, sample_resolution);

    const payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 9,
        .changed_artifact_keys = &.{resolution_key},
        .target_hints = &.{.promotion},
    });
    defer alloc.free(payload);

    var fake_source = FakeSource{ .records = &.{.{ .sequence = 9, .payload = payload }} };
    var capture = CaptureSink{ .alloc = alloc };
    defer capture.deinit();
    var owner = ToggleOwner{ .local_owner = false };
    var store_handle = try resolution_runtime.initRuntimeStore(alloc, map.backendStore());
    defer store_handle.deinit();

    var runtime = PromotionRuntime{
        .alloc = alloc,
        .store_handle = store_handle,
        .replay_source = fake_source.source(),
        .owner = owner.owner(),
        .sink = capture.sink(),
        .sink_available = .init(true),
        .missing_sink_blocked = .init(false),
        .missing_sink_policy = .wait,
        .applied_sequence = .init(1),
        .target_sequence = .init(9),
        .error_count = .init(0),
        .shutdown_flag = .init(false),
        .io = null,
        .future = null,
    };

    try runtime.catchUp();
    try testing.expectEqual(@as(u64, 1), runtime.applied_sequence.load(.acquire));
    try testing.expectEqual(@as(usize, 0), capture.keys.items.len);
    {
        lockMutex(&runtime.catch_up_mutex);
        defer runtime.catch_up_mutex.unlock();
        try testing.expectEqual(PromotionRuntime.RetirementReadiness.publication_not_owned, runtime.retirementReadinessLocked());
    }
    const follower_stats = runtime.stats();
    try testing.expect(follower_stats.blocked);
    try testing.expectEqualStrings("not_source_group_leader", follower_stats.blocked_reason);

    owner.local_owner = true;
    {
        lockMutex(&runtime.catch_up_mutex);
        defer runtime.catch_up_mutex.unlock();
        try testing.expectEqual(PromotionRuntime.RetirementReadiness.pending, runtime.retirementReadinessLocked());
    }

    try runtime.catchUp();
    {
        lockMutex(&runtime.catch_up_mutex);
        defer runtime.catch_up_mutex.unlock();
        try testing.expectEqual(PromotionRuntime.RetirementReadiness.ready, runtime.retirementReadinessLocked());
    }
    try testing.expectEqual(@as(u64, 9), runtime.applied_sequence.load(.acquire));
    try testing.expectEqual(@as(usize, 2), capture.keys.items.len);
    const leader_stats = runtime.stats();
    try testing.expect(!leader_stats.blocked);

    runtime.store_handle = undefined;
}

test "PromotionRuntime stats are nonblocking while catch-up owns the mutex" {
    var runtime = PromotionRuntime{
        .alloc = testing.allocator,
        .store_handle = undefined,
        .replay_source = undefined,
        .owner = null,
        .sink = null,
        .sink_available = .init(false),
        .missing_sink_blocked = .init(false),
        .missing_sink_policy = .wait,
        .applied_sequence = .init(1),
        .target_sequence = .init(2),
        .error_count = .init(3),
        .shutdown_flag = .init(false),
        .io = null,
        .future = null,
    };
    lockMutex(&runtime.catch_up_mutex);
    defer runtime.catch_up_mutex.unlock();

    const stats_snapshot = runtime.stats();
    try testing.expect(stats_snapshot.catch_up_required);
    try testing.expect(!stats_snapshot.blocked);
    try testing.expectEqual(@as(u64, 3), stats_snapshot.error_count);
}

test "PromotionRuntime missing sink blocks only on pending resolution artifacts" {
    const alloc = testing.allocator;
    var map = MapStore{ .alloc = alloc };
    defer map.deinit();

    const asset_key = try alloc.dupe(u8, "asset:doc:a:relations_v1");
    defer alloc.free(asset_key);
    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);

    const no_op_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 3,
        .changed_artifact_keys = &.{asset_key},
        .target_hints = &.{.promotion},
    });
    defer alloc.free(no_op_payload);
    const pending_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 9,
        .changed_artifact_keys = &.{resolution_key},
        .target_hints = &.{.promotion},
    });
    defer alloc.free(pending_payload);

    var fake_source = FakeSource{ .records = &.{
        .{ .sequence = 3, .payload = no_op_payload },
        .{ .sequence = 9, .payload = pending_payload },
    } };
    var store_handle = try resolution_runtime.initRuntimeStore(alloc, map.backendStore());
    defer store_handle.deinit();

    var runtime = PromotionRuntime{
        .alloc = alloc,
        .store_handle = store_handle,
        .replay_source = fake_source.source(),
        .owner = null,
        .sink = null,
        .sink_available = .init(false),
        .missing_sink_blocked = .init(false),
        .missing_sink_policy = .wait,
        .applied_sequence = .init(1),
        .target_sequence = .init(9),
        .error_count = .init(0),
        .shutdown_flag = .init(false),
        .io = null,
        .future = null,
    };

    try runtime.catchUp();
    try testing.expectEqual(@as(u64, 3), runtime.applied_sequence.load(.acquire));
    const stats_snapshot = runtime.stats();
    try testing.expect(stats_snapshot.catch_up_required);
    try testing.expect(stats_snapshot.blocked);
    try testing.expectEqualStrings("missing_entity_sink", stats_snapshot.blocked_reason);

    runtime.store_handle = undefined;
}

test "PromotionRuntime blocked retry observes sink wake generation" {
    const alloc = testing.allocator;
    var map = MapStore{ .alloc = alloc };
    defer map.deinit();

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);
    try map.put(resolution_key, sample_resolution);

    const payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 9,
        .changed_artifact_keys = &.{resolution_key},
        .target_hints = &.{.promotion},
    });
    defer alloc.free(payload);

    var fake_source = FakeSource{ .records = &.{.{ .sequence = 9, .payload = payload }} };
    var capture = CaptureSink{ .alloc = alloc };
    defer capture.deinit();
    var store_handle = try resolution_runtime.initRuntimeStore(alloc, map.backendStore());
    defer store_handle.deinit();

    var runtime = PromotionRuntime{
        .alloc = alloc,
        .store_handle = store_handle,
        .replay_source = fake_source.source(),
        .owner = null,
        .sink = null,
        .sink_available = .init(false),
        .missing_sink_blocked = .init(false),
        .missing_sink_policy = .wait,
        .applied_sequence = .init(1),
        .target_sequence = .init(1),
        .error_count = .init(0),
        .shutdown_flag = .init(false),
        .io = null,
        .future = null,
    };

    runtime.notifySequence(9);
    const observed_wake_generation = runtime.worker_wake_generation.load(.acquire);
    try runtime.catchUp();

    const blocked_stats = runtime.stats();
    try testing.expect(blocked_stats.blocked);
    try testing.expectEqualStrings("missing_entity_sink", blocked_stats.blocked_reason);
    try testing.expectEqual(@as(usize, 0), capture.keys.items.len);
    try testing.expect(runtime.shouldDelayBlockedRetry(observed_wake_generation));

    runtime.sink = capture.sink();
    runtime.sink_available.store(true, .release);
    runtime.missing_sink_blocked.store(false, .release);
    runtime.recordWorkerWake();

    try testing.expect(!runtime.shouldDelayBlockedRetry(observed_wake_generation));
    try runtime.catchUp();
    {
        lockMutex(&runtime.catch_up_mutex);
        defer runtime.catch_up_mutex.unlock();
        try testing.expectEqual(PromotionRuntime.RetirementReadiness.ready, runtime.retirementReadinessLocked());
    }
    try testing.expectEqual(@as(u64, 9), runtime.applied_sequence.load(.acquire));
    try testing.expectEqual(@as(usize, 2), capture.keys.items.len);

    runtime.store_handle = undefined;
}

test "PromotionRuntime retries pending work after dynamic leadership changes without a wake" {
    const alloc = testing.allocator;
    var map = MapStore{ .alloc = alloc };
    defer map.deinit();

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);
    try map.put(resolution_key, sample_resolution);

    const payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 9,
        .changed_artifact_keys = &.{resolution_key},
        .target_hints = &.{.promotion},
    });
    defer alloc.free(payload);

    var fake_source = FakeSource{ .records = &.{.{ .sequence = 9, .payload = payload }} };
    var capture = CaptureSink{ .alloc = alloc };
    defer capture.deinit();
    var owner = AtomicToggleOwner{};
    var backend_runtime = try background_runtime_mod.BackendRuntime.init(alloc, .{});
    defer backend_runtime.deinit();
    const test_io = backend_runtime.io() orelse return error.TestUnexpectedResult;
    var runtime = try PromotionRuntime.init(
        alloc,
        map.backendStore(),
        fake_source.source(),
        &backend_runtime,
        owner.owner(),
        capture.sink(),
        .wait,
    );
    defer runtime.deinit();

    try runtime.start();
    runtime.notifySequence(9);
    try test_io.sleep(
        Io.Duration.fromMilliseconds(2 * blocked_retry_min_interval_ms),
        .awake,
    );
    try testing.expectEqual(@as(u64, 0), runtime.applied_sequence.load(.acquire));

    // Deliberately change only the predicate. This models a Raft leadership
    // transition, which does not replace PromotionOwner or signal its worker.
    owner.local_owner.store(true, .release);

    var attempts: usize = 0;
    while (runtime.applied_sequence.load(.acquire) < 9 and attempts < 1500) : (attempts += 1) {
        try test_io.sleep(Io.Duration.fromMilliseconds(1), .awake);
    }
    try testing.expectEqual(@as(u64, 9), runtime.applied_sequence.load(.acquire));
    try testing.expectEqual(@as(usize, 2), capture.keys.items.len);
}

test "PromotionRuntime pending retry delay backs off to a bounded maximum" {
    try testing.expectEqual(@as(i64, 100), nextBlockedRetryIntervalMs(50));
    try testing.expectEqual(@as(i64, 1000), nextBlockedRetryIntervalMs(800));
    try testing.expectEqual(@as(i64, 1000), nextBlockedRetryIntervalMs(1000));
}

test "PromotionRuntime pending retry wait is interrupted by a worker signal" {
    var io_impl = std.Io.Threaded.init(testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var runtime: PromotionRuntime = undefined;
    runtime.worker_wake_generation = .init(0);
    const observed_wake_generation = runtime.worker_wake_generation.load(.acquire);

    const Wake = struct {
        fn run(wake_io: Io, promotion: *PromotionRuntime) void {
            wake_io.sleep(Io.Duration.fromMilliseconds(1), .awake) catch {};
            promotion.signalWorker(wake_io);
        }
    };
    var wake = try io.concurrent(Wake.run, .{ io, &runtime });
    defer _ = wake.await(io);

    try testing.expect(runtime.waitForWorkerSignal(io, observed_wake_generation, 60 * 1000));
}

test "catchUpWindow with no matching records returns from_sequence" {
    const alloc = testing.allocator;
    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    var capture = CaptureSink{ .alloc = alloc };
    defer capture.deinit();
    var fake_source = FakeSource{ .records = &.{} };

    const max_seen = try catchUpWindow(alloc, fake_source.source(), map.store(), capture.sink(), 5, 0);
    try testing.expectEqual(@as(u64, 5), max_seen);
    try testing.expectEqual(@as(usize, 0), capture.keys.items.len);
}

test "PromotionRuntime compiles end-to-end" {
    testing.refAllDecls(PromotionRuntime);
}

test "processRecordKeys checks delegated writes on admission and pending retry" {
    try checkDelegatedPromotion(false);
}

test "promotion retry requires both live destination access and current work" {
    try checkDelegatedPromotion(true);
}

fn checkDelegatedPromotion(owned: bool) !void {
    const a = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/secrets.json", .{tmp.sub_path});
    defer a.free(path);
    const secrets = @import("../../common/secrets.zig");
    var file = try secrets.FileStore.init(a, path);
    defer file.deinit();
    const access: DestinationAccess = .{ .store = &file, .issuer = "cloudaf", .secret = "01234567890123456789012345678901" };
    const cfg: ResolverConfig = .{
        .name = "people",
        .table = "entities",
        .source_artifact = "relations",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ slug _entity.text }}",
        .config_generation = 3,
        .external_principal = "external:cloudaf:instance:key",
    };
    var map = MapStore{ .alloc = a };
    defer map.deinit();
    const key = try internal_keys.resolutionArtifactKeyAlloc(a, "doc:a", cfg.resolution_artifact);
    defer a.free(key);
    try map.put(key, sample_resolution);
    var capture = CaptureSink{ .alloc = a, .lost_replies = 1 };
    defer capture.deinit();
    const Owner = struct {
        capture: *CaptureSink,
        current: EntitySink.WorkToken = @splat(1),

        fn rejectUnowned(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8, _: []const u8) anyerror!void {
            return error.MissingPromotionWork;
        }

        fn publish(ptr: *anyopaque, alloc: Allocator, entries: []const EntityUpsert, source: EntitySink.PromotionSource) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try testing.expectEqualStrings("doc:a", source.key);
            if (!std.meta.eql(source.work, self.current)) return error.ShardWorkChanged;
            try self.capture.sink().upsertBatch(alloc, entries);
        }

        const vtable = EntitySink.VTable{ .upsert = rejectUnowned, .upsert_owned_batch = publish };
    };
    var owner = Owner{ .capture = &capture };
    var publisher: PromotionSink = if (owned)
        .{ .sink = .{ .ptr = &owner, .vtable = &Owner.vtable }, .work = owner.current }
    else
        .{ .sink = capture.sink() };
    try testing.expectError(error.StoredDestinationAuthorizationRevoked, processResolutionArtifactWithCatalog(a, map.store(), key, publisher, &.{cfg}, access));
    try testing.expectEqual(@as(usize, 0), capture.batch_calls);

    const now: i64 = @intCast(@divFloor(std.Io.Timestamp.now(file.io, .real).nanoseconds, std.time.ns_per_s));
    const body = try std.fmt.allocPrint(a,
        \\{{"issuer":"cloudaf","tenant":"instance","issued":{d},"expires":{d},"excluded":[],"grants":[{{"subject":"key","expires":{d},"tables":["entities"]}}]}}
    , .{ now, now + 300, now + 300 });
    defer a.free(body);
    var h = std.crypto.auth.hmac.sha2.HmacSha256.init(access.secret);
    h.update("antfly.destination-policy.v1\x00");
    h.update(body);
    var digest: [32]u8 = undefined;
    h.final(&digest);
    const raw = try std.fmt.allocPrint(a, "{s}.{s}", .{ std.fmt.bytesToHex(digest, .lower), body });
    defer a.free(raw);
    const policy_key = @import("../../common/destination_policy.zig").key;
    var entry = try file.put(a, policy_key, raw);
    defer entry.deinit(a);
    try testing.expectError(error.HttpConnectionClosing, processResolutionArtifactWithCatalog(a, map.store(), key, publisher, &.{cfg}, access));
    try testing.expect(try file.delete(policy_key));
    try testing.expectError(error.StoredDestinationAuthorizationRevoked, processResolutionArtifactWithCatalog(a, map.store(), key, publisher, &.{}, access));
    try testing.expectEqual(@as(usize, 1), capture.batch_calls);
    var restored = try file.put(a, policy_key, raw);
    defer restored.deinit(a);
    if (owned) {
        owner.current = @splat(2);
        try testing.expectError(error.ShardWorkChanged, processResolutionArtifactWithCatalog(a, map.store(), key, publisher, &.{cfg}, access));
        try testing.expectEqual(@as(usize, 1), capture.batch_calls);
        publisher.work = owner.current;
    }
    _ = try processResolutionArtifactWithCatalog(a, map.store(), key, publisher, &.{cfg}, access);
    try testing.expectEqual(@as(usize, 2), capture.batch_calls);
}
