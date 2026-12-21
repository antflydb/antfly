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

//! Experimental embedded projection for a dedicated, single-writer database.
//! One atomic primary batch contains immutable version records and its high
//! water mark. The flat file is rebuildable scratch, never the commit record.
//! No service configuration or ordinary DB path uses this experiment.
const std = @import("std");
const DB = @import("db.zig").DB;
const policy = @import("query/search_exec.zig");
const types = @import("types.zig");
const hbc = @import("../hbc_adapter.zig");
const segments = @import("antfly_vectorindex").hbc_segments;
pub const Device = @import("../benchmark_device_io.zig").Device;
const vec = @import("antfly_vector").vector;
const now = @import("antfly_platform").time.monotonicNs;
const Atomic = std.atomic.Value;
const Controller = segments.Controller(Store);
const Span = segments.Span;
const Layout = segments.Layout;
const File = std.Io.File;
const cwd = std.Io.Dir.cwd;
const head_key = "dense-head";
const layout_key = "dense-current";
const prefix = "{\"data\":\"";
const suffix = "\"}";
const Key = [2]u64;
const Header = extern struct { dims: u64, epoch: u64, through: u64 };
const Version = struct {
    key: Key,
    tombstone: bool,
    until: Atomic(u64) = .init(std.math.maxInt(u64)),
};
pub const Mutation = struct { tenant: u64, id: u64, vector: ?[]const f32 };
pub const Hit = struct {
    id: u64,
    distance: f32,
    fn less(_: void, x: Hit, y: Hit) bool {
        return x.distance < y.distance or (x.distance == y.distance and x.id < y.id);
    }
};
const Top = struct {
    dest: []Hit,
    len: usize = 0,
    fn add(self: *Top, hit: Hit) !void {
        if (!std.math.isFinite(hit.distance)) return error.InvalidDistance;
        if (self.len == self.dest.len and !Hit.less({}, hit, self.dest[self.len - 1])) return;
        var end = @min(self.len, self.dest.len - 1);
        while (end > 0 and Hit.less({}, hit, self.dest[end - 1])) : (end -= 1) self.dest[end] = self.dest[end - 1];
        self.dest[end] = hit;
        self.len = @min(self.len + 1, self.dest.len);
    }
};
fn encode(a: std.mem.Allocator, data: []const u8) ![]u8 {
    const enc = std.base64.standard.Encoder;
    const s = try a.alloc(u8, prefix.len + enc.calcSize(data.len) + suffix.len);
    @memcpy(s[0..prefix.len], prefix);
    _ = enc.encode(s[prefix.len..][0..enc.calcSize(data.len)], data);
    @memcpy(s[s.len - suffix.len ..], suffix);
    return s;
}
fn decode(dest: []u8, s: []const u8) ![]u8 {
    if (s.len < prefix.len + suffix.len or !std.mem.startsWith(u8, s, prefix) or !std.mem.endsWith(u8, s, suffix)) return error.InvalidRecord;
    const data = s[prefix.len .. s.len - suffix.len];
    const dec = std.base64.standard.Decoder;
    const n = try dec.calcSizeForSlice(data);
    if (n > dest.len) return error.InvalidRecord;
    try dec.decode(dest[0..n], data);
    return dest[0..n];
}

pub const Store = struct {
    pub const Options = struct {
        dims: usize,
        max_versions: usize,
        target: usize = 50_000,
        // Explicit pause for lifecycle tests. The producer remains bounded.
        hold_merges: bool = false,
    };
    a: std.mem.Allocator,
    io: std.Io,
    root: []const u8,
    db: DB,
    file: File,
    cfg: Options,
    epoch: u64,
    versions: []Version,
    latest: std.AutoHashMapUnmanaged(Key, usize) = .empty,
    end: Atomic(usize) = .init(0),
    service: Controller,
    merger: ?std.Thread = null,
    sealer: ?std.Thread = null,
    gate: std.Io.Mutex = .init,
    changed: std.Io.Condition = .init,
    sealing_done: bool = false,
    failure: ?anyerror = null,
    sealed: usize = 0,
    paused: Atomic(bool) = .init(false),
    merging: Atomic(bool) = .init(false),
    fail_publish: Atomic(bool) = .init(false),
    retire_failed: Atomic(bool) = .init(false),
    seal_ns: Atomic(u64) = .init(0),
    merge_ns: Atomic(u64) = .init(0),
    seal_rows: Atomic(u64) = .init(0),
    merge_rows: Atomic(u64) = .init(0),
    checkpoint_bytes: Atomic(u64) = .init(0),

    pub fn open(a: std.mem.Allocator, io: std.Io, root: []const u8, cfg: Options) !*Store {
        if (cfg.dims < 2 or cfg.dims > 16384 or cfg.max_versions == 0 or cfg.max_versions > std.math.maxInt(u32) or cfg.target < 128 or cfg.target > 100_000) return error.BadShape;
        const self = try a.create(Store);
        errdefer a.destroy(self);
        const owned = try a.dupe(u8, root);
        errdefer a.free(owned);
        const versions = try a.alloc(Version, cfg.max_versions);
        errdefer a.free(versions);
        const dbpath = try std.fmt.allocPrint(a, "{s}/primary", .{root});
        defer a.free(dbpath);
        self.* = .{ .a = a, .io = io, .root = owned, .versions = versions, .epoch = undefined, .cfg = cfg, .service = undefined, .file = undefined, .db = try DB.open(a, dbpath, .{ .ttl_cleanup = .{ .enabled = false } }) };
        errdefer self.db.close();
        errdefer self.latest.deinit(a);
        const flat = try std.fmt.allocPrint(a, "{s}/version-cache.f32", .{root});
        defer a.free(flat);
        self.file = try cwd().createFile(io, flat, .{ .read = true, .truncate = true });
        errdefer self.file.close(io);
        var head: Header = .{ .epoch = 0, .through = 0, .dims = cfg.dims };
        if (try self.db.get(a, head_key)) |s| {
            defer a.free(s);
            if ((try decode(std.mem.asBytes(&head), s)).len != @sizeOf(Header) or head.dims != cfg.dims or head.through > cfg.max_versions or head.epoch == 0) return error.InvalidSource;
        } else {
            io.random(std.mem.asBytes(&head.epoch));
            head.epoch |= 1;
        }
        self.epoch = head.epoch;
        try self.recoverVersions(@intCast(head.through));
        var layout = Layout{ .epoch = self.epoch };
        if (try self.db.get(a, layout_key)) |s| {
            defer a.free(s);
            var bytes: [Layout.max_bytes]u8 = undefined;
            layout = try Layout.decode(try decode(&bytes, s), self.epoch);
            if (layout.through() > head.through) return error.InvalidFrontier;
        }
        var view = Controller.View{ .layout = layout };
        var opened: usize = 0;
        errdefer for (view.runs[0..opened]) |p| self.release(p);
        for (layout.runs[0..layout.len], 0..) |span, i| {
            view.runs[i] = try self.openRun(span, false);
            opened += 1;
        }
        self.sealed = @intCast(layout.through());
        self.service = .{ .io = io, .host = self, .live = view, .high_water = layout.len };
        if (!cfg.hold_merges) try self.startMerges();
        errdefer if (self.merger) |t| {
            self.service.stop();
            t.join();
        };
        self.sealer = try std.Thread.spawn(.{}, sealWorker, .{self});
        return self;
    }
    // Readers must have released their views before close. Stop both
    // workers and leave any unpublished suffix in the primary journal.
    pub fn close(self: *Store) void {
        self.service.stop();
        self.gate.lockUncancelable(self.io);
        self.changed.broadcast(self.io);
        self.gate.unlock(self.io);
        if (self.sealer) |t| t.join();
        if (self.merger) |t| t.join();
        self.service.live.release(self);
        self.file.close(self.io);
        self.db.close();
        self.latest.deinit(self.a);
        self.a.free(self.versions);
        self.a.free(self.root);
        self.a.destroy(self);
    }
    fn stride(self: *const Store) usize {
        return self.cfg.dims * @sizeOf(f32);
    }
    fn install(self: *Store, i: usize, key: Key, deleted: bool) void {
        const e = self.latest.getOrPutAssumeCapacity(key);
        if (e.found_existing) self.versions[e.value_ptr.*].until.store(i + 1, .release);
        e.value_ptr.* = i;
        self.versions[i] = .{ .key = key, .tombstone = deleted };
    }
    fn recoverVersions(self: *Store, count: usize) !void {
        try self.latest.ensureTotalCapacity(self.a, @intCast(count));
        const raw = try self.a.alloc(u8, self.stride() + 17);
        defer self.a.free(raw);
        for (0..count) |i| {
            var buf: [32]u8 = undefined;
            const key = try std.fmt.bufPrint(&buf, "version-{d}", .{i});
            const s = try self.db.get(self.a, key) orelse return error.MissingVersion;
            defer self.a.free(s);
            if ((try decode(raw, s)).len != raw.len or raw[16] > 1) return error.InvalidRecord;
            self.install(i, std.mem.bytesToValue(Key, raw[0..16]), raw[16] != 0);
            try self.file.writePositionalAll(self.io, raw[17..], i * self.stride());
        }
        self.end.store(count, .release);
    }
    /// One ordered producer. No commit can expose a partial version batch.
    pub fn append(self: *Store, changes: []const Mutation) !void {
        const start = self.end.load(.acquire);
        if (changes.len == 0 or changes.len > self.cfg.target or changes.len > self.versions.len - start) return error.BadBatch;
        const next = start + changes.len;
        if (self.cfg.hold_merges and next > self.cfg.target * segments.limit) return error.TooManySegments;
        {
            self.gate.lockUncancelable(self.io);
            defer self.gate.unlock(self.io);
            while (true) {
                if (self.failure) |err| return err;
                if (self.sealing_done or self.service.stopping.load(.acquire)) return error.Closed;
                if (next - self.sealed <= 2 * self.cfg.target) break;
                self.changed.waitUncancelable(self.io, &self.gate);
            }
        }
        try self.latest.ensureUnusedCapacity(self.a, @intCast(changes.len));
        var arena = std.heap.ArenaAllocator.init(self.a);
        defer arena.deinit();
        const a = arena.allocator();
        const writes = try a.alloc(types.BatchWrite, changes.len + 1);
        const stride_bytes = self.stride();
        const values = try a.alloc(u8, changes.len * stride_bytes);
        const raw = try a.alloc(u8, stride_bytes + 17);
        for (changes, 0..) |m, i| {
            const k = Key{ m.tenant, m.id };
            @memcpy(raw[0..16], std.mem.asBytes(&k));
            raw[16] = @intFromBool(m.vector == null);
            if (m.vector) |v| {
                if (v.len != self.cfg.dims) return error.BadShape;
                for (v) |x| if (!std.math.isFinite(x)) return error.InvalidVector;
                @memcpy(raw[17..], std.mem.sliceAsBytes(v));
            } else @memset(raw[17..], 0);
            @memcpy(values[i * stride_bytes ..][0..stride_bytes], raw[17..]);
            writes[i] = .{ .key = try std.fmt.allocPrint(a, "version-{d}", .{start + i}), .value = try encode(a, raw) };
        }
        const hdr = Header{ .dims = self.cfg.dims, .epoch = self.epoch, .through = next };
        writes[changes.len] = .{ .key = head_key, .value = try encode(a, std.mem.asBytes(&hdr)) };
        try self.file.writePositionalAll(self.io, values, start * stride_bytes);
        self.db.batch(.{ .writes = writes, .sync_level = .write }) catch |err| {
            self.fail(err);
            return err;
        };
        for (changes, 0..) |m, i| self.install(start + i, .{ m.tenant, m.id }, m.vector == null);
        self.end.store(next, .release);
        self.gate.lockUncancelable(self.io);
        self.changed.broadcast(self.io);
        self.gate.unlock(self.io);
    }

    pub const Run = struct {
        owner: *Store,
        span: Span,
        path: [:0]u8,
        index: hbc.HBCIndex,
        opened: bool = false,
        refs: Atomic(usize) = .init(1),
        retired: Atomic(bool) = .init(false),

        fn loadInto(ptr: *anyopaque, id: u64, _: []const u8, scratch: []f32) ![]const f32 {
            const r: *Run = @ptrCast(@alignCast(ptr));
            if (id <= r.span.start or id > r.span.end or scratch.len < r.owner.cfg.dims) return error.InvalidVectorID;
            const dst = scratch[0..r.owner.cfg.dims];
            try r.owner.read(id - 1, dst);
            return dst;
        }
        fn load(ptr: *anyopaque, a: std.mem.Allocator, id: u64, metadata: []const u8) ![]f32 {
            const r: *Run = @ptrCast(@alignCast(ptr));
            const out = try a.alloc(f32, r.owner.cfg.dims);
            errdefer a.free(out);
            _ = try loadInto(ptr, id, metadata, out);
            return out;
        }
        fn start(r: *Run) !void {
            r.index = try hbc.HBCIndex.open(r.owner.a, r.path.ptr, .{
                .dims = @intCast(r.owner.cfg.dims),
                .metric = .cosine,
                .leaf_size = 128,
                .branching_factor = 16,
                .quantization_bits = 4,
                .use_random_ortho_trans = true,
                .storage_backend = .lsm,
                .max_cached_vectors = 0,
                .max_cached_metadata = 0,
                .max_cached_nodes = 32,
                .pinned_tree_depth = 0,
                .bulk_build_algo = .recursive,
                .rerank_policy = .boundary,
                .quantizer_seed = 42,
                .kmeans_backend = .cpu,
            });
            r.opened = true;
            r.index.setIo(r.owner.io);
            r.index.setExternalVectorLoader(r, load);
            r.index.setExternalVectorScratchLoader(r, loadInto);
            r.index.setBypassExternalVectorCache(true);
        }
        fn validate(r: *Run) !void {
            const idx = &r.index;
            try idx.activateExperimentalPostingReads(r.span.end);
            if (idx.config.metric != .cosine or idx.config.dims != r.owner.cfg.dims or idx.config.quantization_bits != 4 or idx.stats().active_count != r.span.size() or !(try idx.verifyTreeLinks()).consistent()) return error.InvalidSegment;
        }
    };

    fn read(self: *Store, offset: u64, values: []f32) !void {
        const dst = std.mem.sliceAsBytes(values);
        if (try self.file.readPositionalAll(self.io, dst, offset * self.stride()) != dst.len) return error.MissingVector;
    }
    pub fn retain(_: *Store, r: *Run) void {
        _ = r.refs.fetchAdd(1, .monotonic);
    }
    pub fn retire(_: *Store, r: *Run) void {
        r.retired.store(true, .release);
    }
    pub fn release(self: *Store, r: *Run) void {
        if (r.refs.fetchSub(1, .acq_rel) != 1) return;
        if (r.opened) r.index.close();
        if (r.retired.load(.acquire)) cwd().deleteTree(self.io, r.path) catch {
            self.retire_failed.store(true, .release);
        };
        self.a.free(r.path);
        self.a.destroy(r);
    }
    fn openRun(self: *Store, span: Span, fresh: bool) !*Run {
        if (span.start >= span.end or span.end > self.end.load(.acquire)) return error.InvalidFrontier;
        const p = try std.fmt.allocPrintSentinel(self.a, "{s}/tree-{x}-{d}-{d}", .{ self.root, self.epoch, span.start, span.end }, 0);
        errdefer self.a.free(p);
        if (fresh) {
            // The append producer only builds a new suffix. A merge only
            // builds a strict union. Neither can overwrite a published span.
            cwd().createDir(self.io, p, .fromMode(0o700)) catch |err| {
                if (err != error.PathAlreadyExists) return err;
                const orphan = try std.fmt.allocPrint(self.a, "{s}.unpublished-{d}", .{ p, now() });
                defer self.a.free(orphan);
                try cwd().rename(p, .cwd(), orphan, self.io);
                try cwd().createDir(self.io, p, .fromMode(0o700));
            };
        } else try cwd().access(self.io, p, .{});
        const r = try self.a.create(Run);
        errdefer self.a.destroy(r);
        r.* = .{ .owner = self, .span = span, .path = p, .index = undefined };
        try r.start();
        errdefer r.index.close();
        if (!fresh) try r.validate();
        return r;
    }
    pub fn persist(self: *Store, layout: *const Layout) !void {
        if (layout.epoch != self.epoch or layout.through() > self.end.load(.acquire)) return error.InvalidFrontier;
        var bytes: [Layout.max_bytes]u8 = undefined;
        const value = try encode(self.a, try layout.encode(&bytes));
        defer self.a.free(value);
        if (self.fail_publish.swap(false, .acq_rel)) return error.InjectedBeforePublish;
        // A single primary commit installs a complete range map. If its
        // outcome is unknown keep both sets of files until reopen.
        self.db.batch(.{ .writes = &.{.{ .key = layout_key, .value = value }}, .sync_level = .write }) catch |err| {
            self.service.stop();
            return err;
        };
    }

    const Pace = struct {
        store: *Store,
        stop: *Atomic(bool),
        merge: bool,
        started: u64,
        fn check(ptr: *anyopaque) anyerror!void {
            const p: *Pace = @ptrCast(@alignCast(ptr));
            if (p.stop.load(.acquire)) return error.Cancelled;
            if (p.merge and p.store.paused.load(.acquire) and now() -| p.started > 8 * std.time.ns_per_ms) {
                try p.store.io.sleep(.fromNanoseconds(2 * std.time.ns_per_ms), .awake);
                p.started = now();
            }
        }
    };
    fn construct(self: *Store, r: *Run, pace: *Pace) !void {
        const p = try std.fmt.allocPrint(self.a, "{s}/spool", .{r.path});
        defer self.a.free(p);
        try cwd().createDir(self.io, p, .fromMode(0o700));
        defer cwd().deleteTree(self.io, p) catch {};
        const dir = try cwd().openDir(self.io, p, .{});
        defer dir.close(self.io);
        var spool: hbc.HBCIndex.BulkSpool = .{ .dir = dir, .io = self.io, .dims = self.cfg.dims };
        var write_buf: [64 * 1024]u8 = undefined;
        var output = try spool.create(&write_buf);
        var open_output = true;
        defer if (open_output) output.abort(spool);
        const opts = hbc.HBCIndex.SpoolBuildOptions{ .algorithm = .lloyd, .context = pace, .check = Pace.check };
        try output.enableSample(self.a, 512, opts.sample_bytes, r.index.rng.intN(std.math.maxInt(usize)));
        const tile = @max(1, 1024 * 1024 / self.stride());
        const matrix = try self.a.alloc(f32, tile * self.cfg.dims);
        defer self.a.free(matrix);
        const rotated = try self.a.alloc(f32, self.cfg.dims);
        defer self.a.free(rotated);
        var offset: usize = @intCast(r.span.start);
        while (offset < r.span.end) {
            try Pace.check(pace);
            const n = @min(tile, r.span.end - offset);
            try self.read(offset, matrix[0 .. n * self.cfg.dims]);
            for (0..n) |i| {
                const row: u64 = offset + i + 1;
                const raw = matrix[i * self.cfg.dims ..][0..self.cfg.dims];
                // IDs are physical versions. Even a tombstone has a slot in
                // the spool. Only the visibility check can admit a version.
                if (self.versions[row - 1].tombstone) raw[0] = 1;
                try output.append(row, std.mem.asBytes(&row), r.index.transformVector(raw, rotated));
            }
            offset += n;
        }
        const part = try output.finish(self.io);
        open_output = false;
        try r.index.bulkBuildSpool(&spool, part, opts);
    }
    pub fn build(self: *Store, span: Span, inputs: []const *Run, stop: *Atomic(bool)) !*Run {
        const start = now();
        const merging = inputs.len != 0;
        if (merging) self.merging.store(true, .release);
        defer if (merging) self.merging.store(false, .release);
        var pace = Pace{ .store = self, .stop = stop, .merge = merging, .started = start };
        const r = try self.openRun(span, true);
        errdefer {
            self.retire(r);
            self.release(r);
        }
        try self.construct(r, &pace);
        try Pace.check(&pace);
        r.index.setExperimentalPostingAuthorityTransitionPermitted(true);
        try r.index.finalizeExperimentalPostingGenerationAtAppliedSequence(span.end, .{ .flatten = true, .make_authoritative = true });
        // Reopen the immutable generation before it becomes visible.
        r.index.close();
        r.opened = false;
        try r.start();
        try r.validate();
        var dir = try cwd().openDir(self.io, r.path, .{ .iterate = true });
        defer dir.close(self.io);
        var walker = try dir.walk(self.a);
        defer walker.deinit();
        var output_bytes: u64 = 0;
        while (try walker.next(self.io)) |entry| {
            if (entry.kind != .file) continue;
            const file = try dir.openFile(self.io, entry.path, .{});
            defer file.close(self.io);
            output_bytes += try file.length(self.io);
        }
        _ = self.checkpoint_bytes.fetchAdd(output_bytes, .monotonic);
        if (merging) {
            _ = self.merge_ns.fetchAdd(now() - start, .monotonic);
            _ = self.merge_rows.fetchAdd(span.size(), .monotonic);
        } else {
            _ = self.seal_ns.fetchAdd(now() - start, .monotonic);
            _ = self.seal_rows.fetchAdd(span.size(), .monotonic);
        }
        return r;
    }
    fn fail(self: *Store, err: anyerror) void {
        self.service.stop();
        self.gate.lockUncancelable(self.io);
        defer self.gate.unlock(self.io);
        if (self.failure == null) self.failure = err;
        self.changed.broadcast(self.io);
    }
    fn sealWorker(self: *Store) void {
        self.sealLoop() catch |err| self.fail(err);
    }
    fn sealLoop(self: *Store) !void {
        while (true) {
            self.gate.lockUncancelable(self.io);
            const n = while (true) {
                const pending = self.end.load(.acquire) - self.sealed;
                if (self.failure != null or self.service.stopping.load(.acquire) or (pending == 0 and self.sealing_done)) {
                    self.gate.unlock(self.io);
                    return;
                }
                if (pending >= self.cfg.target or self.sealing_done) break @min(pending, self.cfg.target);
                self.changed.waitUncancelable(self.io, &self.gate);
            };
            const start = self.sealed;
            self.gate.unlock(self.io);
            if (self.cfg.hold_merges and self.service.live.layout.len >= segments.limit) return error.TooManySegments;
            const slot = try self.service.waitForSlot();
            if (slot.through != start) return error.InvalidFrontier;
            const span = Span{ .start = start, .end = start + n, .generation = 0 };
            const candidate = try self.build(span, &.{}, &self.service.stopping);
            self.service.publish(candidate, span, self.epoch, null) catch |err| {
                self.release(candidate);
                return err;
            };
            self.gate.lockUncancelable(self.io);
            self.sealed += n;
            self.changed.broadcast(self.io);
            self.gate.unlock(self.io);
        }
    }
    pub fn finishWrites(self: *Store) !void {
        self.gate.lockUncancelable(self.io);
        self.sealing_done = true;
        self.changed.broadcast(self.io);
        self.gate.unlock(self.io);
        if (self.sealer) |t| {
            t.join();
            self.sealer = null;
        }
        if (self.failure) |err| return err;
        if (self.sealed != self.end.load(.acquire)) return error.InvalidFrontier;
    }
    pub fn startMerges(self: *Store) !void {
        if (self.merger != null) return error.AlreadyStarted;
        self.merger = try std.Thread.spawn(.{}, Controller.run, .{&self.service});
    }
    pub fn publishedMerges(self: *Store) usize {
        self.service.gate.lockUncancelable(self.io);
        defer self.service.gate.unlock(self.io);
        return self.service.merges;
    }
    pub fn consolidate(self: *Store) !void {
        try self.finishWrites();
        if (self.merger == null) try self.startMerges();
        self.service.drain();
        self.merger.?.join();
        self.merger = null;
        if (self.service.failure) |err| return err;
        if (self.service.live.layout.len > 1 or self.retire_failed.load(.acquire)) return error.IncompleteMerge;
    }

    const Cut = struct {
        store: *Store,
        tenant: u64,
        end: usize,
        fn admits(self: *const Cut, id: u64) bool {
            if (id == 0 or id > self.end) return false;
            const item = &self.store.versions[id - 1];
            return item.key[0] == self.tenant and !item.tombstone and item.until.load(.acquire) > self.end;
        }
        fn allows(ptr: *anyopaque, data: []const u8) anyerror!bool {
            if (data.len != 8) return error.InvalidVectorID;
            const cut: *const Cut = @ptrCast(@alignCast(ptr));
            return cut.admits(std.mem.bytesToValue(u64, data[0..8]));
        }
    };
    const Reader = struct {
        view: Controller.View,
        cut: Cut,
        fn release(reader: *Reader) void {
            reader.view.release(reader.cut.store);
            reader.* = undefined;
        }
    };
    fn pin(self: *Store, tenant: u64) Reader {
        // Reading the durable frontier *after* the manifest pin can only
        // extend the exact suffix. An older query keeps the old versions.
        const view = self.service.pin();
        return .{ .view = view, .cut = .{ .store = self, .tenant = tenant, .end = self.end.load(.acquire) } };
    }
    pub fn search(self: *Store, tenant: u64, q: []const f32, dest: []Hit, effort: f32) ![]const Hit {
        var reader = self.pin(tenant);
        defer reader.release();
        return searchPinned(&reader, q, dest, effort);
    }
    fn searchPinned(reader: *Reader, q: []const f32, dest: []Hit, effort: f32) ![]const Hit {
        const self = reader.cut.store;
        var cut = reader.cut;
        const view = &reader.view;
        if (q.len != self.cfg.dims or dest.len == 0 or !(effort >= 0 and effort <= 1)) return error.InvalidRequest;
        for (q) |x| if (!std.math.isFinite(x)) return error.InvalidVector;
        const start = now();
        var top = Top{ .dest = dest };
        for (view.items()) |r| {
            // Apply the DB policy independently to each tree. A raw HBC
            // request with only search_effort would use storage defaults.
            const k: u32 = @intCast(@min(r.span.size(), dest.len));
            var result = try r.index.searchWithRequest(.{
                .query = q,
                .k = k,
                .search_effort = effort,
                .search_width = policy.resolveSearchWidth(k, effort, r.index.stats()),
                .epsilon = policy.resolveSearchEpsilon(effort),
                .rerank_factor = policy.resolveRerankFactor(effort),
                .exact_result_scores = true,
                .load_metadata = false,
                .key_predicate = .{ .ptr = &cut, .allows = Cut.allows },
            });
            defer result.deinit();
            for (result.getHits()) |hit| {
                const id = hit.vector_id;
                if (id <= r.span.start or id > r.span.end or !cut.admits(id)) return error.InvalidVisibility;
                try top.add(.{ .id = self.versions[id - 1].key[1], .distance = hit.distance });
            }
        }
        var offset: usize = @intCast(view.layout.through());
        if (offset < cut.end) {
            const tile = @min(cut.end - offset, @max(1, 1024 * 1024 / self.stride()));
            const buf = try self.a.alloc(f32, tile * self.cfg.dims);
            defer self.a.free(buf);
            while (offset < cut.end) {
                const n = @min(cut.end - offset, tile);
                try self.read(offset, buf[0 .. n * self.cfg.dims]);
                for (0..n) |i| {
                    if (!cut.admits(offset + i + 1)) continue;
                    const distance = vec.distance(q, buf[i * self.cfg.dims ..][0..self.cfg.dims], .cosine);
                    try top.add(.{ .id = self.versions[offset + i].key[1], .distance = distance });
                }
                offset += n;
            }
        }
        self.paused.store(now() - start > 50 * std.time.ns_per_ms, .release);
        return dest[0..top.len];
    }
};

pub fn exercise(a: std.mem.Allocator, io: std.Io, path: []const u8) !void {
    const opts = Store.Options{ .dims = 4, .max_versions = 2048, .target = 256, .hold_merges = true };
    var hits: [10]Hit = undefined;
    const q = [_]f32{ 1, 0, 0, 0 };
    const other = [_]f32{ 0, 1, 0, 0 };
    const cold = [_]f32{ 0, 0, 1, 0 };
    var expected: [10]Hit = undefined;
    {
        const store = try Store.open(a, io, path, opts);
        defer store.close();
        // Commit an initial range and simulate a failed manifest write.
        var batch: [256]Mutation = undefined;
        var values: [256][4]f32 = undefined;
        for (&batch, 0..) |*m, i| {
            const f: f32 = @floatFromInt(i + 1);
            values[i] = .{ 1, f * 0.01, f * 0.003, 0.1 };
            m.* = .{ .tenant = 1, .id = i + 1, .vector = &values[i] };
        }
        store.fail_publish.store(true, .release);
        try store.append(&batch);
        try std.testing.expectError(error.InjectedBeforePublish, store.finishWrites());
        try std.testing.expectEqual(@as(usize, 0), store.service.live.layout.len);
    }
    {
        const store = try Store.open(a, io, path, opts);
        defer store.close();
        try std.testing.expectEqual(@as(usize, 256), store.end.load(.acquire));
        var prior = store.pin(1);
        defer prior.release();
        var before: [10]Hit = undefined;
        try std.testing.expectEqual(@as(usize, 10), (try Store.searchPinned(&prior, &q, &before, 1)).len);
        try std.testing.expectEqual(@as(u64, 1), before[0].id);
        const vecs = [_]Mutation{
            .{ .tenant = 1, .id = 1, .vector = &other },
            .{ .tenant = 1, .id = 2, .vector = null },
            .{ .tenant = 2, .id = 1, .vector = &q },
            .{ .tenant = 1, .id = 257, .vector = &q },
        };
        try store.append(&vecs);
        try std.testing.expectEqual(@as(u64, 257), (try store.search(1, &q, &hits, 1))[0].id);
        try std.testing.expectEqual(@as(usize, 0), (try store.search(3, &q, &hits, 1)).len);
        try std.testing.expectEqual(@as(u64, 1), (try store.search(2, &q, &hits, 1))[0].id);
        var batch: [256]Mutation = undefined;
        for (&batch, 0..) |*m, i| m.* = .{ .tenant = 1, .id = 258 + i, .vector = &cold };
        try store.append(&batch);
        try store.finishWrites();
        var old = store.pin(1);
        defer old.release();
        try std.testing.expectEqual(@as(usize, 3), old.view.layout.len);
        const top = try store.search(1, &q, &hits, 1);
        try std.testing.expectEqual(@as(u64, 257), top[0].id);
        for (top) |hit| try std.testing.expect(hit.id != 1 and hit.id != 2);
        const before_merge = hits;
        try store.consolidate();
        try std.testing.expectEqual(@as(usize, 1), store.service.live.layout.len);
        try std.testing.expectEqualSlices(Hit, &before, try Store.searchPinned(&prior, &q, &hits, 1));
        try std.testing.expectEqualSlices(Hit, &before_merge, try Store.searchPinned(&old, &q, &hits, 1));
        const merged = try store.search(1, &q, &hits, 1);
        try std.testing.expectEqual(@as(usize, expected.len), merged.len);
        @memcpy(&expected, merged);
        try std.testing.expectEqual(@as(u64, 257), expected[0].id);
        try std.testing.expectEqual(@as(u64, 1), (try store.search(1, &other, &hits, 1))[0].id);
    }
    {
        const store = try Store.open(a, io, path, opts);
        defer store.close();
        try std.testing.expectEqualSlices(Hit, &expected, try store.search(1, &q, &hits, 1));
        const scoped = try store.search(2, &q, &hits, 1);
        try std.testing.expectEqual(@as(usize, 1), scoped.len);
        try std.testing.expectEqual(@as(u64, 1), scoped[0].id);
        try store.append(&.{.{ .tenant = 2, .id = 1, .vector = null }});
        try std.testing.expectEqual(@as(usize, 0), (try store.search(2, &q, &hits, 1)).len);
        try std.testing.expectEqualSlices(Hit, &expected, try store.search(1, &q, &hits, 1));
    }
    {
        const store = try Store.open(a, io, path, opts);
        defer store.close();
        try std.testing.expectEqual(@as(usize, 0), (try store.search(2, &q, &hits, 1)).len);
        try store.consolidate();
        try std.testing.expectEqual(@as(usize, 0), (try store.search(2, &q, &hits, 1)).len);
        try std.testing.expectEqual(@as(u64, 257), (try store.search(1, &q, &hits, 1))[0].id);
    }
}
