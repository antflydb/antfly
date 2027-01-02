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

//! Admin maintenance contract. Stable operation IDs resolve saved catalog
//! intents; defaults plan only. File vacuum requires an explicit ownership and
//! external-reader retention contract, independent of ordinary table writes.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const catalog = local.serverless_external_source_mod.lake_catalog;
const configured = @import("../serverless/configured_object_store_support.zig");
const ingestion = @import("../serverless/lake_ingestion.zig");
const overlay = @import("lake_search_overlay.zig");
const server_api = @import("antfly_source_root").antfly_sources.http_server;
const A = std.mem.Allocator;
const Request = struct { action: enum { compact, vacuum, wal_gc, status, enrichment_status }, operation_id: []const u8 = "", dry_run: bool = true, exclusive_ownership: bool = false, max_rows: u64 = 16384, max_bytes: u64 = 32 * 1024 * 1024, retain_ms: u64 = 7 * 24 * 60 * 60 * 1000, keep_latest: usize = 2, max_deleted: usize = 4096 };
pub const Result = struct { body: []u8, mutated: bool, retry_delay_ms: u64 = 0 };
pub fn execute(a: A, server: *server_api.ApiHttpServer, table: local.common_topology_records.TableRecord, binding: local.serverless_external_source_catalog_binding.Binding, options: configured.BindingObjectStoreOpenOptions, context: catalog.types.Context, request_context: local.api_operation.RequestContext, body: []const u8) !Result {
    if (body.len > 16384) return error.InvalidLakeMaintenanceLimits;
    var parsed = try record_reader.parseFromSlice(Request, a, body, .{});
    defer parsed.deinit();
    const request = parsed.value;
    if (request.action == .enrichment_status) {
        var store = try @import("lake_index_store.zig").Store.openNativeWithTransport(a, server.cfg.node_config, server.cfg.secret_store, true, server.cfg.deployment_mode, server.cfg.native_lake_artifact_base_dir, try server.lakeProviderTransport());
        defer store.deinit();
        return .{ .body = try @import("lake_recent_vectors.zig").status(a, &store, table, context), .mutated = false };
    }
    if (request.action == .status) return .{ .body = try @import("lake_maintenance_scheduler.zig").status(a, binding, options, context), .mutated = false };
    if (request.operation_id.len == 0 or request.operation_id.len > 256) return error.InvalidLakeMaintenanceLimits;
    if (request.action == .compact) {
        const result = try @import("../serverless/lake_compaction.zig").run(a, binding, options, context, .{ .operation_id = request.operation_id, .dry_run = request.dry_run, .max_rows = request.max_rows, .max_bytes = request.max_bytes });
        return .{ .body = try std.json.Stringify.valueAlloc(a, result, .{}), .mutated = result.committed };
    }
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var current = try configured.executeLakeCatalogAlloc(a, binding, options, context, .load);
    defer current.deinit(a);
    const root = try catalog.metadata.parse(scratch, current.table.metadata_json);
    var protected: std.ArrayList([]const u8) = .empty;
    var wal_cut = try ingestion.coverage(a, current.table);
    // The lifecycle is the admission authority for index-generation readers.
    // Only current, live readers and in-flight publication inputs are roots;
    // an unleased historical publication cannot admit a new reader.
    const authority = server.source.lakeIndexLifecycleAuthority(request_context) orelse return error.ExternalLakeIndexUnavailable;
    const state = try authority.readState(scratch, table.table_id);
    const now = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms;
    if (request.action == .wal_gc) wal_cut = try ingestion.retainedWalFloor(scratch, root, wal_cut, now, request.retain_ms, request.keep_latest);
    for (try state.gcPublications(scratch)) |publication| {
        const building = if (state.checkpoint) |saved| saved.generation == publication.generation and std.mem.eql(u8, &saved.token, &publication.token) else false;
        const live_reader = for (state.readers) |reader| {
            if (reader.generation == publication.generation and reader.expires_ms +| @import("../metadata/lake_index_lifecycle.zig").grace_ms >= now) break true;
        } else false;
        if (!building and state.current != publication.generation and !live_reader) continue;
        if (publication.base_source != .external_iceberg) return error.InvalidLakeCatalog;
        const id = publication.base_source.external_iceberg.snapshot_id;
        try protected.append(scratch, id);
        const coverage = overlay.snapshotCoverage(root, id) catch {
            wal_cut = 0;
            continue;
        };
        wal_cut = @min(wal_cut, coverage);
    }
    if (request.action == .vacuum) {
        const vacuum = @import("../serverless/lake_vacuum.zig");
        const protected_snapshots = try vacuum.protectOverlayAncestry(scratch, root, protected.items);
        const result = try vacuum.run(a, binding, options, context, .{ .operation_id = request.operation_id, .dry_run = request.dry_run, .exclusive_ownership = request.exclusive_ownership, .retain_ms = request.retain_ms, .keep_latest = request.keep_latest, .max_deleted = request.max_deleted, .protect_committed_history = true }, protected_snapshots);
        return .{ .body = try std.json.Stringify.valueAlloc(a, result, .{}), .mutated = !request.dry_run and result.expired_snapshots != 0 };
    }
    var opened = try ingestion.openQueue(a, binding, options);
    defer opened.deinit();
    const wal: @import("../serverless/lake_wal.zig").Store = .{ .client = opened.client, .bucket = opened.bucket, .prefix = try ingestion.prefix(scratch, opened.prefix, binding, options), .context = context, .native_owner = if (options.native_owner) |owner| owner.token else null };
    var result = try wal.prune(scratch, wal_cut, request.max_deleted, request.dry_run);
    if (!request.dry_run and result.complete) {
        var artifacts = try @import("lake_index_store.zig").Store.openNativeWithTransport(scratch, server.cfg.node_config, server.cfg.secret_store, true, server.cfg.deployment_mode, server.cfg.native_lake_artifact_base_dir, try server.lakeProviderTransport());
        defer artifacts.deinit();
        const identity = @import("lake_wal_image.zig").digest(.{ .storage = artifacts.identity, .table = table.table_id, .generation = table.object_storage_generation, .prefix = wal.prefix });
        var shared = try wal.open(scratch, false);
        defer shared.deinit();
        result.collection = try server.lake_wal_collectors.step(scratch, identity, shared.indexed.?, server.embedding_provider_runtime.io, wal.collectionNamespace(), request.max_deleted, catalog.types.contextCancellation(&context));
        result.complete = result.collection.?.phase == .finished or result.collection.?.phase == .idle;
    }
    const retry_delay_ms: u64 = if (result.collection) |collection| switch (collection.phase) {
        .waiting, .deferred => 1000,
        else => 0,
    } else 0;
    return .{ .body = try std.json.Stringify.valueAlloc(a, result, .{}), .mutated = false, .retry_delay_ms = retry_delay_ms };
}
