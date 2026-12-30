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

//! Generated passage load in its own Linux cgroup. Keep the serving DB
//! live while the second DB ingests, catches up, and receives its first
//! queries. Only the replay control intentionally holds dense indexing.
const std = @import("std");
const platform = @import("antfly_platform");
const types = @import("types.zig");
const Device = @import("../benchmark_device_io.zig").Device;
const Manager = @import("../resource_manager.zig").ResourceManager;
const Cache = @import("../lsm_backend/mod.zig").Cache;
const normalizedVector = @import("memory_cycles.zig").normalizedVector;
const execution = @import("query/search_exec.zig");
const hbc = @import("antfly_vectorindex").hbc_index;
const now = platform.time.monotonicNs;
const dims = 768;
const k = 100;
const active_rows = 5120;
const groups = [_][]const u8{ "alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel", "india", "juliet" };
const interval = 500 * std.time.ns_per_ms;

const Study = enum { none, baseline, adaptive, guarded, tight75, tight50, certified, routing };

fn studyMode() !Study {
    const name = platform.env.getenv("ANTFLY_BENCH_PASSAGE_STUDY") orelse return .none;
    return std.meta.stringToEnum(Study, name) orelse error.InvalidStudy;
}

// Nested postings for known population sizes on the 65,536-row fixture.
// An odd multiplier permutes the low 16 bits and scatters IDs over the file.
const tiers = [_]struct { word: []const u8, rows: usize }{
    .{ .word = "copper", .rows = 256 },   .{ .word = "silver", .rows = 512 },
    .{ .word = "bronze", .rows = 1024 },  .{ .word = "iron", .rows = 2048 },
    .{ .word = "bamboo", .rows = 4096 },  .{ .word = "cedar", .rows = 8192 },
    .{ .word = "willow", .rows = 16384 },
};

fn tierPosition(id: usize) usize {
    return (id *% 40503) & 65535;
}

fn emit(comptime name: []const u8, value: anytype) void {
    std.debug.print("passage_" ++ name ++ " {f}\n", .{std.json.fmt(value, .{})});
}

fn generated(id: usize) [dims]f32 {
    return normalizedVector(dims, id, 0);
}

fn configure(db: anytype, a: std.mem.Allocator) !void {
    return configureWithRouting(db, a, false);
}

fn configureWithRouting(db: anytype, a: std.mem.Allocator, flat: bool) !void {
    try db.setSchemaJson(a,
        \\{"version":1,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","additionalProperties":true,"x-antfly-dynamic-indexing":{"mode":"infer_types"}}}}}
    );
    try db.addIndex(.{ .name = "text", .kind = .full_text, .config_json = "{}" });
    try db.addIndex(.{ .name = "vec", .kind = .dense_vector, .config_json = if (flat)
        \\{"field":"embedding","dims":768,"metric":"cosine","external":true,"quantization_bits":4,"centroid_directory_mode":"flat_exact"}
    else
        \\{"field":"embedding","dims":768,"metric":"cosine","external":true,"quantization_bits":4}
    });
}

fn ingest(db: anytype, rows: usize, controlled: bool) !u64 {
    return ingestRange(db, 0, rows, controlled);
}

fn ingestRange(db: anytype, first: usize, rows: usize, controlled: bool) !u64 {
    const routing = rows == 65536 and try studyMode() == .routing;
    var pending: [128]types.BatchWrite = undefined;
    var held = false;
    defer if (held) db.abortDenseAutoBulkIngestSession();
    var start = first;
    while (start < rows) : (start += pending.len) {
        if (controlled and start == @max(first, pending.len)) {
            try db.waitForCurrentSyncLevel(.full_index);
            try db.beginDenseAutoBulkIngestSession();
            held = true;
        }
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const batch = pending[0..@min(rows - start, pending.len)];
        for (batch, start..) |*write, id| {
            const key = try std.fmt.allocPrint(a, "row-{d}", .{id});
            var body = try std.fmt.allocPrint(a, "synthetic passage {d} {s}", .{ id, groups[id % groups.len] });
            if (routing) for (tiers) |tier| {
                if (tierPosition(id) < tier.rows) body = try std.fmt.allocPrint(a, "{s} {s}", .{ body, tier.word });
            };
            const values = generated(id);
            write.* = .{ .key = key, .value = try std.json.Stringify.valueAlloc(a, .{
                .body = body,
                .page = key,
                ._embeddings = .{ .vec = &values },
            }, .{}) };
        }
        try db.batch(.{ .writes = batch, .sync_level = .write });
    }
    const ack = now();
    if (held) {
        held = false;
        try db.finishDenseAutoBulkIngestSessionWithOptions(.{ .compact = false });
    }
    try db.waitForCurrentSyncLevel(.full_index);
    return ack;
}

const Result = struct {
    ids: [k]u32,
    scores: [k]f32,
};

// Time and count logical work separately from whole-cgroup device I/O.
// An exact scan of a small filter cannot provide evidence about posting
// I/O on the large HBC index. Check the actual thread-local route below.
const Work = struct {
    ordinal_lookups: u64 = 0,
    ordinal_cache_hits: u64 = 0,
    constraint_ns: u64 = 0,
    hbc_search_ns: u64 = 0,
    hbc_admission_wait_ns: u64 = 0,
    hbc_leaves_explored: u64 = 0,
    hbc_leaf_scan_bytes: u64 = 0,
    hbc_leaf_score_ns: u64 = 0,
    hbc_approx_vectors_scored: u64 = 0,
    hbc_reranked_vectors: u64 = 0,
    hbc_rerank_candidate_count: u64 = 0,
    hbc_rerank_batches: u64 = 0,
    hbc_rerank_candidates_skipped_by_bound: u64 = 0,
    hbc_subgroup_leaves_scored: u64 = 0,
    hbc_subgroup_vectors_skipped: u64 = 0,
    hbc_traversal_bound_resolutions: u64 = 0,
    hbc_traversal_bound_stops: u64 = 0,
    hbc_traversal_bound_fallbacks: u64 = 0,
    hbc_rerank_metadata_lookup_ns: u64 = 0,
    hbc_rerank_artifact_read_ns: u64 = 0,
    hbc_rerank_artifact_decode_ns: u64 = 0,
    hbc_rerank_artifact_vectors_loaded: u64 = 0,
    hbc_rerank_artifact_cache_hits: u64 = 0,
    hbc_rerank_vector_block_hits: u64 = 0,
    hbc_rerank_vector_block_misses: u64 = 0,
    hbc_rerank_vector_block_fallbacks: u64 = 0,
    hbc_rerank_vector_projection_reads: u64 = 0,
    hbc_rerank_vector_projection_bytes: u64 = 0,
    hbc_rerank_vector_residual_reads: u64 = 0,
    hbc_rerank_vector_residual_bytes: u64 = 0,
    hbc_rerank_read_mapped_requests: u64 = 0,
    hbc_rerank_read_mapped_bytes: u64 = 0,
    route_estimated_exact_work_ns: u64 = 0,
    route_estimated_hbc_work_ns: u64 = 0,
    doc_key_resolve_ns: u64 = 0,
    load_projected_document_ns: u64 = 0,
};

// Interleave the groups across the entire keyspace. Verify every returned
// page against its own row and the filter, even on the serving DB.
fn search(db: anytype, rows: usize, q: usize, work: ?*Work) !Result {
    return searchSample(db, rows, q, work, null);
}

const Sample = struct {
    // A null tier in an explicit diagnostic request means unfiltered.
    tier: ?usize = null,
    interleaved: bool = false,
    mode: []const u8,
    exact: bool = false,
};

fn searchSample(db: anytype, rows: usize, q: usize, work: ?*Work, sample: ?*Sample) !Result {
    var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const query = generated(rows + q);
    const interleaved = sample == null or sample.?.interleaved;
    const term: ?[]const u8 = if (interleaved) groups[q % groups.len] else if (sample.?.tier) |t| tiers[t].word else null;
    const filter: []const u8 = if (term) |word| try std.json.Stringify.valueAlloc(a, .{ .match = .{ .field = "body", .text = word } }, .{}) else "";
    const req: types.SearchRequest = .{
        .index_name = "vec",
        .filter_query_json = filter,
        .primary_text_index_name = "text",
        .limit = k,
        .dense = .{ .vector = &query, .k = k },
        .search_effort = 0.50,
        .fields = &.{"page"},
        .include_all_fields = false,
    };
    var result = if (work) |total| blk: {
        // A detached read labels the outer profile hbc_snapshot even
        // when the planner chose exact scoring. Observe the choice at
        // dispatch, preserving normal routing unless explicitly pinned.
        const old_route = execution.passage_route;
        const old_selected = execution.passage_selected;
        defer execution.passage_route = old_route;
        defer execution.passage_selected = old_selected;
        execution.passage_route = if (sample) |s| s.mode else platform.env.getenv("ANTFLY_BENCH_PASSAGE_ROUTE") orelse "auto";
        execution.passage_selected = null;
        var measured = try db.searchWithDenseProfile(a, req);
        errdefer measured.result.deinit();
        const profile = measured.dense_profile orelse return error.MissingDenseProfile;
        const scorer = execution.passage_selected orelse return error.MissingRouteDecision;
        if (sample) |s| {
            s.exact = std.mem.eql(u8, scorer, "exact_native_filter");
            if (s.interleaved) {
                // Row zero belongs to the first group, so a partial last
                // cycle gives the first rows % groups.len groups one extra row.
                const population = rows / groups.len + @as(usize, @intFromBool(q % groups.len < rows % groups.len));
                if (profile.native_filter_candidate_count != population or
                    (s.exact and profile.exact_candidate_count != population)) return error.WrongFilterPopulation;
            }
            if (s.tier) |t| {
                if (profile.native_filter_candidate_count != tiers[t].rows) return error.WrongFilterPopulation;
                if (s.exact and profile.exact_candidate_count != tiers[t].rows) return error.IncompleteExactScan;
            }
            if (!std.mem.eql(u8, s.mode, "auto") and !std.mem.eql(u8, s.mode, if (s.exact) "exact" else "hbc")) return error.WrongScorer;
        }
        if ((sample == null or !sample.?.exact) and (!std.mem.eql(u8, scorer, "hbc") or profile.exact_candidate_count != 0 or profile.hbc_leaves_explored == 0)) {
            emit("route", .{
                .scorer = scorer,
                .reason = profile.route_reason,
                .candidates = profile.native_filter_candidate_count,
                .leaves = profile.hbc_leaves_explored,
                .exact = profile.exact_candidate_count,
                .request_ns = profile.db_request_ns,
                .estimated_exact_ns = profile.route_estimated_exact_work_ns,
                .estimated_hbc_ns = profile.route_estimated_hbc_work_ns,
            });
            return error.ExpectedHbcTraversal;
        }
        inline for (@typeInfo(Work).@"struct".field_names) |name|
            @field(total, name) += @field(profile, name);
        break :blk measured.result;
    } else try db.search(a, req);
    defer result.deinit();
    if (result.hits.len != k) return error.IncompletePassageResults;
    var answer: Result = undefined;
    for (result.hits, 0..) |hit, rank| {
        const projection = try std.json.parseFromSlice(struct { page: []const u8 }, a, hit.stored_data orelse return error.MissingPage, .{ .ignore_unknown_fields = true });
        defer projection.deinit();
        if (!std.mem.eql(u8, projection.value.page, hit.id) or !std.mem.startsWith(u8, hit.id, "row-")) return error.WrongPage;
        const id = try std.fmt.parseInt(u32, hit.id[4..], 10);
        const eligible = if (interleaved) id % groups.len == q % groups.len else if (sample.?.tier) |t| tierPosition(id) < tiers[t].rows else true;
        if (id >= rows or !eligible or std.mem.indexOfScalar(u32, answer.ids[0..rank], id) != null) return error.InvalidPassageHit;
        answer.ids[rank] = id;
        answer.scores[rank] = hit.score orelse return error.MissingVectorScore;
    }
    return answer;
}

fn distribution(samples: []u64) !struct { first_us: u64, p50_us: u64, p95_us: u64, p99_us: u64, max_us: u64 } {
    if (samples.len == 0) return error.NoConcurrentProbes;
    const first = samples[0];
    std.mem.sort(u64, samples, {}, std.sort.asc(u64));
    return .{
        .first_us = first,
        .p50_us = samples[(samples.len - 1) / 2],
        .p95_us = samples[(95 * samples.len - 1) / 100],
        .p99_us = samples[(99 * samples.len - 1) / 100],
        .max_us = samples[samples.len - 1],
    };
}

fn Serving(comptime DB: type) type {
    return struct {
        db: *DB,
        start: u64,
        stop: std.atomic.Value(u64) = .init(0),
        failure: ?anyerror = null,
        times: [16384]u64 = undefined,
        completed: usize = 0,
        slots: usize = 0,
        first_end: u64 = 0,

        fn runReader(self: *@This()) void {
            while (true) {
                const due = self.start + self.slots * interval;
                const t = now();
                if (self.stop.load(.acquire) != 0) break;
                if (due > t) {
                    platform.time.sleepNs(@min(due - t, 5 * std.time.ns_per_ms));
                    continue;
                }
                if (t >= due + interval) {
                    self.slots += (t - due) / interval;
                    continue;
                }
                if (self.completed == self.times.len) {
                    self.failure = error.ServingSampleLimit;
                    return;
                }
                _ = search(self.db, active_rows, self.slots % 40, null) catch |err| {
                    self.failure = err;
                    return;
                };
                const end = now();
                if (self.completed == 0) self.first_end = end;
                self.times[self.completed] = (end - t) / std.time.ns_per_us;
                self.completed += 1;
                self.slots += 1;
            }
        }
    };
}

const Snapshot = struct {
    io: Device,
    anon: u64,
    file: u64,
    workingset_refault_file: u64,
    pgmajfault: u64,

    fn sample() !Snapshot {
        const file = try std.Io.Dir.cwd().openFile(std.testing.io, "/sys/fs/cgroup/memory.stat", .{});
        defer file.close(std.testing.io);
        var buffer: [4096]u8 = undefined;
        var reader = file.readerStreaming(std.testing.io, &buffer);
        const raw = try reader.interface.allocRemaining(std.heap.page_allocator, .limited(65536));
        defer std.heap.page_allocator.free(raw);
        var result: Snapshot = undefined;
        result.io = try Device.sample() orelse return error.MissingBenchmarkDevice;
        inline for (.{ "anon", "file", "workingset_refault_file", "pgmajfault" }) |key| {
            var lines = std.mem.tokenizeScalar(u8, raw, '\n');
            while (lines.next()) |line| {
                var fields = std.mem.tokenizeScalar(u8, line, ' ');
                if (!std.mem.eql(u8, fields.next() orelse continue, key)) continue;
                @field(result, key) = try std.fmt.parseInt(u64, fields.next() orelse return error.InvalidMemoryStat, 10);
                break;
            } else return error.MissingMemoryStat;
        }
        return result;
    }

    fn report(self: Snapshot, before: Snapshot, phase: []const u8, quarter: usize) !void {
        if (self.workingset_refault_file < before.workingset_refault_file or self.pgmajfault < before.pgmajfault) return error.MemoryCountersReset;
        emit("io", .{
            .phase = phase,
            .quarter = quarter,
            .device = try self.io.difference(before.io),
            .refaults = self.workingset_refault_file - before.workingset_refault_file,
            .major_faults = self.pgmajfault - before.pgmajfault,
            .anon = self.anon,
            .file = self.file,
        });
    }
};

// Test-only stable tip. The fixture owns the catalog and the sole writer.
// Serialize with normal backup/publication and index mutation, without
// taking DB admission or promoting the generation to mutation authority.
fn consolidate(db: anytype) !void {
    const entry = db.core.index_manager.denseIndex("vec") orelse return error.IndexNotFound;
    const deadline = now() + 30 * std.time.ns_per_s;
    while (now() < deadline) {
        if (db.core.index_manager.native_backup_pin_mu.tryLock()) {
            defer db.core.index_manager.native_backup_pin_mu.unlock();
            if (entry.apply_mutex.tryLock()) {
                defer entry.apply_mutex.unlock();
                _ = try entry.index.requestExperimentalPostingFullCheckpointForReadiness();
                _ = try entry.index.finishExperimentalPostingCheckpointForReadiness();
                if (!entry.index.nativePostingBaseHasVectors()) return error.MissingPostingBase;
                return;
            }
        }
        platform.time.sleepNs(std.time.ns_per_ms);
    }
    return error.CheckpointAdmissionTimeout;
}

fn load(comptime DB: type, active: *DB, db: *DB, rows: usize, controlled: bool, seed_rows: usize) !void {
    if (seed_rows != 0) {
        _ = try ingest(db, seed_rows, true);
        try consolidate(db);
        emit("seed", .{ .rows = seed_rows });
    }
    const before = try Snapshot.sample();
    var reader: Serving(DB) = .{ .db = active, .start = now() };
    const thread = try std.Thread.spawn(.{}, Serving(DB).runReader, .{&reader});
    var joined = false;
    defer if (!joined) {
        reader.stop.store(now(), .release);
        thread.join();
    };
    const ack = try ingestRange(db, seed_rows, rows, controlled);
    const searchable = now();
    if (seed_rows != 0) {
        // This interval includes concurrent serving. It excludes seed creation
        // and any automatic checkpoints that completed before catch-up.
        const prior = try Snapshot.sample();
        emit("rewrite_start", .{ .rows = rows });
        const start = now();
        try consolidate(db);
        const elapsed = now() - start;
        const after = try Snapshot.sample();
        emit("rewrite", .{
            .elapsed_us = elapsed / std.time.ns_per_us,
            .device = try after.io.difference(prior.io),
        });
    }
    const end = if (seed_rows != 0) now() else searchable;
    reader.stop.store(end, .release);
    thread.join();
    joined = true;
    if (reader.failure) |err| return err;
    const scheduled = (end - reader.start + interval - 1) / interval;
    if (reader.first_end >= ack or reader.completed > scheduled) return error.NoConcurrentIngestion;
    try (try Snapshot.sample()).report(before, "load", 0);
    emit("load", .{
        .ack_us = (ack - reader.start) / std.time.ns_per_us,
        .searchable_us = (searchable - reader.start) / std.time.ns_per_us,
        .serving_us = (end - reader.start) / std.time.ns_per_us,
        .completed = reader.completed,
        .skipped = scheduled - reader.completed,
        .latency = try distribution(reader.times[0..reader.completed]),
    });
}

// Each worker owns its result, allocator and thread-local route probe.
// Release the workers as a wave, then consume results in original order.
// The benchmark never abandons a thread that still holds a DB reference.
fn Wave(comptime Handle: type) type {
    return struct {
        db: Handle,
        rows: usize,
        start: usize,
        go: std.atomic.Value(bool) = .init(false),
        ready: std.atomic.Value(usize) = .init(0),
        results: [8]Result = undefined,
        errors: [8]?anyerror = @splat(null),
        profile: [8]Work = @splat(.{}),
        elapsed_us: [8]u64 = undefined,

        fn worker(self: *@This(), slot: usize) void {
            _ = self.ready.fetchAdd(1, .release);
            while (!self.go.load(.acquire)) platform.time.sleepNs(50 * std.time.ns_per_us);
            const t = now();
            self.results[slot] = search(self.db, self.rows, self.start + slot, &self.profile[slot]) catch |err| {
                self.errors[slot] = err;
                return;
            };
            self.elapsed_us[slot] = (now() - t) / std.time.ns_per_us;
        }

        fn run(self: *@This(), callers: usize) !u64 {
            if (callers == 1) {
                self.go.store(true, .release);
                self.worker(0);
                if (self.errors[0]) |err| return err;
                return self.elapsed_us[0];
            }
            var threads: [8]std.Thread = undefined;
            var started: usize = 0;
            var released: u64 = undefined;
            {
                defer {
                    self.go.store(true, .release);
                    for (threads[0..started]) |thread| thread.join();
                }
                for (0..callers) |slot| {
                    threads[slot] = try std.Thread.spawn(.{}, worker, .{ self, slot });
                    started += 1;
                }
                while (self.ready.load(.acquire) != callers) platform.time.sleepNs(50 * std.time.ns_per_us);
                released = now();
            }
            for (self.errors[0..callers]) |failure| if (failure) |err| return err;
            return (now() - released) / std.time.ns_per_us;
        }
    };
}

fn pass(db: anytype, manager: *Manager, rows: usize, answers: []Result, comptime phase: []const u8) !void {
    const study = try studyMode();
    var probe = hbc.PassageRerankProbe{
        .adaptive = study == .adaptive or study == .guarded,
        .tail_scale = if (study == .guarded) 2.5 else 1,
        .four_bit_scale = switch (study) {
            .tight75 => 0.75,
            .tight50 => 0.5,
            else => 1,
        },
    };
    const old_probe = hbc.passage_rerank_probe;
    defer hbc.passage_rerank_probe = old_probe;
    if (study != .none) hbc.passage_rerank_probe = &probe;
    _ = manager.exact_meter.take();
    var digest = std.crypto.hash.sha2.Sha256.init(.{});
    var times: [512]u64 = undefined;
    var work: Work = .{};
    var before = try Snapshot.sample();
    const stride = answers.len / 4;
    const callers = platform.env.getenvUsize("ANTFLY_BENCH_PASSAGE_CALLERS") orelse 1;
    // The meter follows the calling thread. Concurrent waves would count
    // the same cgroup I/O multiple times and miss the worker scopes.
    const trace = platform.env.getenvBool("ANTFLY_BENCH_FIXED_STAGE_IO");
    if (trace and callers != 1) return error.UnsupportedSearchIo;
    var meter: @import("../benchmark_device_io.zig").SearchIo = .{ .last = before.io };
    if (trace) try meter.attach();
    defer if (trace) meter.detach();
    var durations: [512]u64 = undefined;
    var start: usize = 0;
    while (start < answers.len) : (start += callers) {
        var wave: Wave(@TypeOf(db)) = .{ .db = db, .rows = rows, .start = start };
        durations[start / callers] = try wave.run(callers);
        for (answers[start..][0..callers], 0..) |*expected, slot| {
            const result = wave.results[slot];
            times[start + slot] = wave.elapsed_us[slot];
            inline for (@typeInfo(Work).@"struct".field_names) |name|
                @field(work, name) += @field(wave.profile[slot], name);
            if (comptime std.mem.eql(u8, phase, "indexed")) {
                expected.* = result;
            } else {
                if (!std.meta.eql(expected.ids, result.ids) or !std.meta.eql(expected.scores, result.scores))
                    return error.OrderedResultsChanged;
            }
            digest.update(std.mem.asBytes(&result.ids));
            digest.update(std.mem.asBytes(&result.scores));
        }
        if ((start + callers) % stride == 0) {
            const after = try Snapshot.sample();
            try after.report(before, phase, (start + callers) / stride);
            before = after;
        }
    }
    // Reuse the last quarter boundary so stage totals and pass totals
    // describe the same interval even with concurrent maintenance.
    if (trace) emit("stages", .{ .phase = phase, .stage_io = try meter.finish(before.io) });
    const ordered = std.fmt.bytesToHex(digest.finalResult(), .lower);
    if (platform.env.getenv("ANTFLY_BENCH_FIXED_TREE") != null)
        emit("residency", .{ .phase = phase, .hot_bytes = @import("antfly_vectorindex").quantized_directory.hotLeafBytes() });
    if (study != .none) emit("probe", .{ .phase = phase, .study = study, .counters = probe });
    emit("pass", .{ .phase = phase, .ordered = @as([]const u8, &ordered), .latency = try distribution(times[0..answers.len]), .waves = try distribution(durations[0 .. answers.len / callers]), .work = work, .locality = manager.exact_meter.take() });
}

// These diagnostics run after the recovery checks so neither forced exact
// scans nor unfiltered requests can warm the timed filtered workload.
fn subgroupSample(db: anytype, rows: usize) !void {
    var probe = hbc.PassageRerankProbe{};
    const saved = hbc.passage_rerank_probe;
    hbc.passage_rerank_probe = &probe;
    defer hbc.passage_rerank_probe = saved;
    var work = Work{};
    var digest = std.crypto.hash.sha2.Sha256.init(.{});
    var samples: [8]u64 = undefined;
    const start = try Snapshot.sample();
    for (&samples, 0..) |*latency, q| {
        var request = Sample{ .mode = "hbc" };
        const t = now();
        const answer = try searchSample(db, rows, q, &work, &request);
        latency.* = (now() - t) / std.time.ns_per_us;
        digest.update(std.mem.asBytes(&answer.ids));
        digest.update(std.mem.asBytes(&answer.scores));
    }
    const digest_hex = std.fmt.bytesToHex(digest.finalResult(), .lower);
    emit("unfiltered", .{ .work = work, .refined = probe.refined, .coverage = probe, .ordered = @as([]const u8, &digest_hex), .latency = try distribution(&samples), .device = try (try Snapshot.sample()).io.difference(start.io) });
}

fn routingSweep(db: anytype, rows: usize) !void {
    const probes = 4;
    const modes = [_][]const u8{ "auto", "hbc", "exact" };
    var results: [modes.len][tiers.len][probes]Result = undefined;
    // Observe auto before feeding the cost model any forced exact samples.
    // Reverse the order of the forced scorers on alternating queries.
    for (0..3) |round| {
        for (0..probes) |q| {
            const mode = if (round == 0 or q % 2 == 0) round else 3 - round;
            for (0..tiers.len) |i| {
                const tier = if (q % 2 == 0) i else tiers.len - 1 - i;
                var work = Work{};
                var request = Sample{ .tier = tier, .mode = modes[mode] };
                const before = try Snapshot.sample();
                const t = now();
                results[mode][tier][q] = try searchSample(db, rows, q, &work, &request);
                const us = (now() - t) / std.time.ns_per_us;
                const device = try (try Snapshot.sample()).io.difference(before.io);
                emit("route", .{ .eligible = tiers[tier].rows, .requested = modes[mode], .exact = request.exact, .us = us, .reads = device.reads, .bytes = device.bytes, .reranked = work.hbc_reranked_vectors, .estimated_exact_ns = work.route_estimated_exact_work_ns, .estimated_hbc_ns = work.route_estimated_hbc_work_ns });
            }
        }
    }
    for (tiers, 0..) |tier, i| {
        for (modes[0..2], 0..) |mode, index| {
            var matches: usize = 0;
            for (results[index][i], results[2][i]) |answer, reference| {
                for (answer.ids) |id| matches += @intFromBool(std.mem.indexOfScalar(u32, &reference.ids, id) != null);
            }
            emit("overlap", .{ .eligible = tier.rows, .requested = mode, .matches = matches, .total = probes * k });
        }
    }
}

// Compute exact cosine recall only after every timed phase. Generate each
// row once and compare only with held-out queries in its filter group.
fn truth(rows: usize, answers: []const Result) !void {
    const Probe = struct {
        query: [dims]f32,
        scores: [k]f64 = @splat(-std.math.inf(f64)),
        ids: [k]u32 = @splat(0),
    };
    const probes = try std.heap.page_allocator.alloc(Probe, answers.len);
    defer std.heap.page_allocator.free(probes);
    for (probes, 0..) |*probe, q| probe.* = .{ .query = generated(rows + q) };
    for (0..rows) |id| {
        const row = generated(id);
        var squared: f64 = 0;
        for (row) |x| squared += @as(f64, x) * x;
        var q = id % groups.len;
        while (q < probes.len) : (q += groups.len) {
            const probe = &probes[q];
            var dot: f64 = 0;
            for (row, probe.query) |x, y| dot += @as(f64, x) * y;
            const score = dot / @sqrt(squared);
            var pos: usize = k - 1;
            if (score <= probe.scores[pos]) continue;
            while (pos > 0 and score > probe.scores[pos - 1]) : (pos -= 1) {
                probe.scores[pos] = probe.scores[pos - 1];
                probe.ids[pos] = probe.ids[pos - 1];
            }
            probe.ids[pos] = @intCast(id);
            probe.scores[pos] = score;
        }
    }
    inline for (.{ 20, k }) |cutoff| {
        var matches: usize = 0;
        for (answers, probes) |*result, *probe| {
            for (result.ids[0..cutoff]) |id| {
                if (std.mem.indexOfScalar(u32, probe.ids[0..cutoff], id) != null) matches += 1;
            }
        }
        emit("truth", .{ .cutoff = cutoff, .matches = matches, .total = cutoff * answers.len });
    }
}

// Exercise the normal external-vector build, including source rows that
// remain in a pinned WAL at checkpoint time. An empty plan would preserve
// the digest too, so require the native range scorer on both opens.
pub fn checkSubgroupPublication(comptime DB: type, path: []const u8) !void {
    return checkPublication(DB, path, 0, false);
}

fn checkPublication(comptime DB: type, path: []const u8, comptime seed_rows: usize, flat: bool) !void {
    const rows = 8192;
    // Use the timed fixture's allocator. Giving every small persistent
    // allocation a page of its own exhausts the constrained Linux cgroup.
    const a = platform.allocator.processAllocator(std.heap.page_allocator);
    var first: [8]Result = undefined;
    for (0..2) |iteration| {
        var manager = Manager.init(.{});
        defer manager.deinit(a);
        var cache = Cache.init(a, 64 * 1024 * 1024);
        cache.attachResourceManager(&manager);
        defer cache.deinit();
        const db = try DB.openOwned(a, path, .{
            .resource_manager = &manager,
            .lsm_cache = &cache,
            .ttl_cleanup = .{ .enabled = false },
            .table_storage = .{ .dense_embeddings = .vector_store },
        });
        defer db.closeOwned();
        if (iteration == 0) {
            try configureWithRouting(db, a, flat);
            if (seed_rows != 0) {
                _ = try ingest(db, seed_rows, true);
                try consolidate(db);
            }
            _ = try ingestRange(db, seed_rows, rows, true);
            if (seed_rows != 0) {
                for (&first, 0..) |*expected, q| {
                    var work = Work{};
                    var request = Sample{ .mode = "hbc", .interleaved = true };
                    expected.* = try searchSample(db, rows, q, &work, &request);
                }
                try consolidate(db);
            }
            try db.runUntilIdle();
            try db.sync(false);
        }
        try db.waitForCurrentSyncLevel(.full_index);
        // Exercise the retained-index meter on generated data without
        // adding any sampling to the timed pressure comparison.
        const SearchIo = @import("../benchmark_device_io.zig").SearchIo;
        const trace = seed_rows != 0 and platform.env.getenvBool("ANTFLY_BENCH_RETAINED_STAGE_IO");
        var meter: SearchIo = undefined;
        if (trace) {
            meter = .{ .last = try Device.sample() orelse return error.MissingBenchmarkDevice };
            try meter.attach();
        }
        defer if (trace) meter.detach();
        const initial = if (trace) meter.last else undefined;
        for (&first, 0..) |*expected, q| {
            var work = Work{};
            var request = Sample{ .mode = "hbc", .interleaved = seed_rows != 0 };
            const answer = try searchSample(db, rows, q, &work, &request);
            if (seed_rows == 0) try std.testing.expect(work.hbc_subgroup_leaves_scored != 0);
            if (iteration == 0 and seed_rows == 0) {
                expected.* = answer;
            } else {
                try std.testing.expectEqualSlices(u32, &expected.ids, &answer.ids);
                try std.testing.expectEqualSlices(f32, &expected.scores, &answer.scores);
            }
        }
        if (trace) {
            const end = try Device.sample() orelse return error.MissingBenchmarkDevice;
            const totals = try meter.finish(end);
            const delta = try end.difference(initial);
            var reads: u64 = 0;
            var bytes: u64 = 0;
            inline for (@typeInfo(SearchIo.Totals).@"struct".field_names) |name| {
                reads += @field(totals, name).reads;
                bytes += @field(totals, name).bytes;
            }
            try std.testing.expect(totals.traversal.spans >= first.len);
            if (flat) try std.testing.expect(totals.scan_admission.spans >= first.len);
            try std.testing.expectEqual(delta.reads, reads);
            try std.testing.expectEqual(delta.bytes, bytes);
            emit("traversal_check", .{ .iteration = iteration, .device = delta, .stage_io = totals });
        }
    }
}

// Exercise the service flags on the same immutable tree. The probe records
// reordering but does not enable it, and "auto" leaves dispatch to the DB.
pub fn checkAdaptiveRouting(comptime DB: type, path: []const u8) !void {
    const a = std.heap.page_allocator;
    var first: Result = undefined;
    for (0..3) |i| {
        var manager = Manager.init(.{});
        defer manager.deinit(a);
        manager.adaptive_rerank = i != 0;
        manager.small_filter_exact = i != 0;
        var cache = Cache.init(a, 64 * 1024 * 1024);
        cache.attachResourceManager(&manager);
        defer cache.deinit();
        const db = try DB.openOwned(a, path, .{
            .resource_manager = &manager,
            .lsm_cache = &cache,
            .ttl_cleanup = .{ .enabled = false },
            .table_storage = .{ .dense_embeddings = .vector_store },
        });
        defer db.closeOwned();
        if (i == 0) {
            try configure(db, a);
            _ = try ingest(db, active_rows, true);
            try db.runUntilIdle();
            try db.sync(false);
        }
        try db.waitForCurrentSyncLevel(.full_index);
        var probe = hbc.PassageRerankProbe{};
        const saved = hbc.passage_rerank_probe;
        defer hbc.passage_rerank_probe = saved;
        hbc.passage_rerank_probe = &probe;
        var work: Work = .{};
        var broad = Sample{ .mode = "auto" };
        const result = try searchSample(db, active_rows, 0, &work, &broad);
        try std.testing.expect(!broad.exact);
        try std.testing.expectEqual(i != 0, probe.reordered != 0);
        if (i == 1) first = result;
        if (i == 2) {
            try std.testing.expectEqualSlices(u32, &first.ids, &result.ids);
            try std.testing.expectEqualSlices(f32, &first.scores, &result.scores);
        }
        if (i != 0) {
            // Reopening has no guarantee of a cached text owner. Make the
            // first filtered request exercise acquisition from durable state.
            db.core.lockApplyExclusive();
            db.core.index_manager.releaseTextCuts();
            db.core.unlockApplyExclusive();
            var narrow = Sample{ .mode = "auto", .interleaved = true };
            const auto = try searchSample(db, active_rows, 3, &work, &narrow);
            try std.testing.expect(narrow.exact);
            narrow.mode = "exact";
            const exact = try searchSample(db, active_rows, 3, &work, &narrow);
            try std.testing.expectEqualSlices(u32, &exact.ids, &auto.ids);
            try std.testing.expectEqualSlices(f32, &exact.scores, &auto.scores);
        }
    }
}

// The synthetic driver owns a disposable volume. Keep the tree there across
// launches so changing a read policy cannot change replay or leaf placement.
const fixed_path = "generated-pressure/index";
const Fixed = enum { seed, probe };

fn probeTree(comptime DB: type, backing: std.mem.Allocator, rows: usize, answers: []Result) !void {
    try std.Io.Dir.cwd().access(std.testing.io, fixed_path, .{});
    const observer = @import("open_memory.zig");
    const Probe = @import("../linked_allocation_probe.zig").Probe;
    const trace_open = platform.env.getenvBool("ANTFLY_BENCH_OPEN_MEMORY");
    const startup = platform.env.getenvBool("ANTFLY_BENCH_FIXED_STARTUP_POOL");
    var slabs: @import("../owner_slabs.zig") = .{ .pages = std.heap.page_allocator, .fallback = backing };
    defer slabs.deinit();
    if (startup) try slabs.useStartupPool(64 * 1024 * 1024);
    const owner = if (startup) slabs.allocator() else backing;
    const probe = if (trace_open) try std.heap.page_allocator.create(Probe) else null;
    defer if (probe) |p| {
        observer.end();
        std.heap.page_allocator.destroy(p);
    };
    const a = if (probe) |p| blk: {
        p.* = .{ .backing = owner };
        observer.begin(p);
        break :blk p.allocator();
    } else owner;
    const cache_mib = platform.env.getenvUsize("ANTFLY_BENCH_FIXED_LSM_MIB") orelse 64;
    if (cache_mib == 0 or cache_mib > 64) return error.InvalidFixture;
    var manager = Manager.init(.{});
    defer manager.deinit(a);
    var cache = Cache.init(a, cache_mib * 1024 * 1024);
    cache.attachResourceManager(&manager);
    defer cache.deinit();
    const before = try Snapshot.sample();
    const t = now();
    const db = try DB.openOwned(a, fixed_path, .{
        .resource_manager = &manager,
        .lsm_cache = &cache,
        .ttl_cleanup = .{ .enabled = false },
        .table_storage = .{ .dense_embeddings = .vector_store },
    });
    defer db.closeOwned();
    try db.waitForCurrentSyncLevel(.full_index);
    if (startup) slabs.finishStartup();
    emit("reopen", .{ .elapsed_us = (now() - t) / std.time.ns_per_us });
    if (startup) emit("startup", .{
        .peak = slabs.construction_peak.load(.acquire),
        .retained = slabs.committed.load(.acquire),
        .misses = slabs.construction.?.misses.load(.acquire),
    });
    observer.mark("synchronized");
    // primaryDocCount performs a full key sweep. Keep validation outside
    // the latency sample unless deliberately simulating scan pollution.
    const prime = platform.env.getenvBool("ANTFLY_BENCH_FIXED_PRIME");
    const initial = cache.currentBytes();
    const bypassed = bypassedBlocks(&cache);
    observer.used_counter = false;
    const count_start = now();
    if (prime) try std.testing.expectEqual(rows, try db.primaryDocCount(a));
    const count_us = (now() - count_start) / std.time.ns_per_us;
    const used_counter = observer.used_counter;
    emit("prime", .{ .enabled = prime, .used_counter = used_counter, .initial = initial, .after = cache.currentBytes(), .elapsed_us = count_us, .bypassed = bypassedBlocks(&cache) - bypassed });
    const opened = try Snapshot.sample();
    try opened.report(before, "open", 0);
    const idle = now();
    std.Io.sleep(std.testing.io, .fromMilliseconds(1000), .awake) catch return error.Canceled;
    const settled = try Snapshot.sample();
    try settled.report(opened, "idle", 0);
    emit("quiet", .{ .elapsed_us = (now() - idle) / std.time.ns_per_us });
    reportCache(&cache, &manager, "idle");
    observer.mark("idle");
    // The host checks each digest against the independently measured seed.
    // The second pass uses the same process, verification bits and page cache.
    try pass(db, &manager, rows, answers, "indexed");
    reportCache(&cache, &manager, "indexed");
    observer.mark("indexed");
    try pass(db, &manager, rows, answers, "repeat");
    reportCache(&cache, &manager, "repeat");
    observer.mark("repeat");
    if (!prime) try std.testing.expectEqual(rows, try db.primaryDocCount(a));
    // Never use the optimization as its own correctness oracle.
    if (used_counter or observer.used_counter) {
        const physical = try @import("range_cardinality.zig").countPrimaryDocuments(a, db.core.store, db.core.byteRange());
        try std.testing.expectEqual(rows, physical);
        emit("audit", .{ .physical = physical });
    }
}

fn bypassedBlocks(cache: *const Cache) u64 {
    const stats = cache.snapshotStats();
    return stats.run_table_block.policy_bypasses + stats.run_table_physical_block.policy_bypasses;
}

// Sample outside the timed windows. These charges overlap anonymous RSS.
fn reportCache(cache: *const Cache, manager: *Manager, phase: []const u8) void {
    const snapshot = manager.snapshot();
    const table = cache.snapshotStats().run_table_index;
    emit("cache", .{
        .table_loads = table.inserts + table.transient_serves,
        .table_hits = table.hits,
        .table_evictions = table.evictions,
        .table_bytes = table.used_bytes,
        .bypassed = bypassedBlocks(cache),
        .phase = phase,
        .capacity = cache.max_bytes,
        .used = cache.currentBytes(),
        .entries = cache.entryCount(),
        .managed = snapshot.memory.used_bytes,
        .reclaimed = snapshot.reclaimed_bytes,
    });
}

pub fn run(comptime DB: type, temporary_path: []const u8, schedule: []const u8) !void {
    if (std.mem.eql(u8, schedule, "check-seed")) return checkPublication(DB, temporary_path, 6144, false);
    if (std.mem.eql(u8, schedule, "check-flat-seed")) return checkPublication(DB, temporary_path, 6144, true);
    const controlled = std.mem.eql(u8, schedule, "controlled");
    if (!controlled and !std.mem.eql(u8, schedule, "live")) return error.InvalidSchedule;
    const rows = platform.env.getenvUsize("ANTFLY_BENCH_MEMORY_ROWS") orelse 65536;
    const queries = platform.env.getenvUsize("ANTFLY_BENCH_PASSAGE_QUERIES") orelse 80;
    if (rows < active_rows or rows > 1_000_000 or queries < 20 or queries > 512 or queries % 4 != 0) return error.InvalidFixture;
    const route = platform.env.getenv("ANTFLY_BENCH_PASSAGE_ROUTE") orelse "auto";
    if (!std.mem.eql(u8, route, "auto") and !std.mem.eql(u8, route, "hbc")) return error.InvalidRouteControl;
    const callers = platform.env.getenvUsize("ANTFLY_BENCH_PASSAGE_CALLERS") orelse 1;
    if ((callers != 1 and callers != 8) or queries % (4 * callers) != 0) return error.InvalidWave;
    const study = try studyMode();
    if (study != .none and (callers != 1 or !controlled or !std.mem.eql(u8, route, "hbc"))) return error.InvalidStudy;
    if (study == .routing and rows != 65536) return error.InvalidStudy;
    emit("config", .{ .rows = rows, .active_rows = active_rows, .schedule = schedule, .dims = dims, .k = k, .queries = queries, .route = route, .callers = callers });
    const answers = try std.heap.page_allocator.alloc(Result, queries);
    defer std.heap.page_allocator.free(answers);
    const a = platform.allocator.processAllocator(std.heap.page_allocator);
    const fixed = if (platform.env.getenv("ANTFLY_BENCH_FIXED_TREE")) |v|
        std.meta.stringToEnum(Fixed, v) orelse return error.InvalidFixture
    else
        null;
    if (fixed != null and (!controlled or study != .none or !std.mem.eql(u8, route, "hbc"))) return error.InvalidFixture;
    if (fixed == .probe) return probeTree(DB, a, rows, answers);
    if (fixed == .seed) try std.Io.Dir.cwd().createDir(std.testing.io, "generated-pressure", .default_dir);
    const path = if (fixed == .seed) fixed_path else temporary_path;
    const active_path = try std.fmt.allocPrint(a, "{s}-active", .{temporary_path});
    defer a.free(active_path);
    {
        var manager = Manager.init(.{});
        defer manager.deinit(a);
        var cache = Cache.init(a, 64 * 1024 * 1024);
        cache.attachResourceManager(&manager);
        defer cache.deinit();
        const active = try DB.openOwned(a, active_path, .{
            .resource_manager = &manager,
            .lsm_cache = &cache,
            .ttl_cleanup = .{ .enabled = false },
            .table_storage = .{ .dense_embeddings = .vector_store },
        });
        defer active.closeOwned();
        try configure(active, a);
        _ = try ingest(active, active_rows, true);
        _ = try search(active, active_rows, 0, null);

        const db = try DB.openOwned(a, path, .{
            .resource_manager = &manager,
            .lsm_cache = &cache,
            .ttl_cleanup = .{ .enabled = false },
            .table_storage = .{ .dense_embeddings = .vector_store },
        });
        defer db.closeOwned();
        try configure(db, a);
        const seed_rows = platform.env.getenvUsize("ANTFLY_BENCH_PASSAGE_SEED_ROWS") orelse 0;
        if (seed_rows != 0 and (!controlled or fixed != null or study != .none or callers != 1 or !std.mem.eql(u8, route, "hbc") or seed_rows < active_rows or seed_rows % 128 != 0 or seed_rows > rows - 1024)) return error.InvalidSeed;
        try load(DB, active, db, rows, controlled, seed_rows);
        try pass(db, &manager, rows, answers, "indexed");
        const table = cache.snapshotStats().run_table_index;
        emit("navigation", .{
            .enabled = cache.navigationEnabled(),
            .compact = cache.navigationEnabled() and @import("../dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_SST_COMPACT_PREFIXES"),
            .ceiling = cache.combinedLimit(),
            .loads = table.inserts + table.transient_serves,
            .hits = table.hits,
            .evictions = table.evictions,
            .bytes = table.used_bytes,
        });
        const before = try Snapshot.sample();
        const t = now();
        try db.forceCompactTextIndexes();
        try db.runUntilIdle();
        try db.sync(false);
        emit("maintenance", .{ .elapsed_us = (now() - t) / std.time.ns_per_us });
        try (try Snapshot.sample()).report(before, "maintenance", 0);
        try pass(db, &manager, rows, answers, "settled");
    }
    {
        var manager = Manager.init(.{});
        defer manager.deinit(a);
        var cache = Cache.init(a, 64 * 1024 * 1024);
        cache.attachResourceManager(&manager);
        defer cache.deinit();
        const t = now();
        const db = try DB.openOwned(a, path, .{
            .resource_manager = &manager,
            .lsm_cache = &cache,
            .ttl_cleanup = .{ .enabled = false },
            .table_storage = .{ .dense_embeddings = .vector_store },
        });
        defer db.closeOwned();
        try db.waitForCurrentSyncLevel(.full_index);
        emit("reopen", .{ .elapsed_us = (now() - t) / std.time.ns_per_us });
        try pass(db, &manager, rows, answers, "reopened");
        try pass(db, &manager, rows, answers, "repeat");
        try std.testing.expectEqual(rows, try db.primaryDocCount(a));
        if (study == .certified or study == .baseline) try subgroupSample(db, rows);
        if (study == .routing) try routingSweep(db, rows);
    }
    try truth(rows, answers);
}
