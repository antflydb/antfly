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

//! One leased reader per loaded decoder. A decoder handle must pin this cache
//! throughout every borrow. Request tensors/KV never enter the retained entry.
//! `ReaderCache(Owner)` is generic over the owner: `Owner.runtime` supplies
//! `weightPlan`/`requireLimits`/`requireAdmission` and `Owner.identity_files`
//! the pinned files whose drift retires the entry.
const std = @import("std");
const reader = @import("../models/memorilla_runtime.zig");
const research = @import("../models/memorilla_research_runtime.zig");
const encoder_lora = @import("../models/memorilla_encoder_lora.zig");
const reader_bundle = @import("../models/memorilla.zig");
const span_head = @import("../models/memorilla_span_head_runtime.zig");
const memory = @import("../runtime/root.zig").tier.memory;
const BackendType = @import("../backends/backends.zig").BackendType;
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const A = std.mem.Allocator;

pub const Identity = struct {
    path: [32]u8,
    generation: [32]u8,
};

/// Crypto validation remains mandatory on misses. Hits fence replacement,
/// mutation, symlink retargeting and directory changes without hashing 388 MB.
/// `files` are the owner's pinned files; the directory itself is always fenced.
pub fn identity(a: A, io: std.Io, directory: []const u8, files: []const []const u8, control: Control) !Identity {
    try control.check();
    const canonical = try std.Io.Dir.cwd().realPathFileAlloc(io, directory, a);
    defer a.free(canonical);
    var path_hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(canonical, &path_hash, .{});
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly.memorilla.reader-generation.v1\x00");
    hash.update(&path_hash);
    for (0..files.len + 1) |index| {
        const name: []const u8 = if (index == 0) "." else files[index - 1];
        try control.check();
        const path = try std.fs.path.join(a, &.{ directory, name });
        defer a.free(path);
        const real = try std.Io.Dir.cwd().realPathFileAlloc(io, path, a);
        defer a.free(real);
        hash.update(name);
        hash.update("\x00");
        hash.update(real);
        hash.update("\x00");
        const stat = try std.Io.Dir.cwd().statFile(io, path, .{});
        hash.update(std.mem.asBytes(&stat.inode));
        hash.update(std.mem.asBytes(&stat.size));
        const mtime: i128 = stat.mtime.toNanoseconds();
        const ctime: i128 = stat.ctime.toNanoseconds();
        hash.update(std.mem.asBytes(&mtime));
        hash.update(std.mem.asBytes(&ctime));
    }
    try control.check();
    return .{ .path = path_hash, .generation = hash.finalResult() };
}

pub const Cache = ReaderCache(reader.Owner);
pub const ResearchCache = ReaderCache(research.Owner);
/// The device-resident span head of a hybrid span-window bundle.
pub const SpanHeadCache = ReaderCache(span_head.Owner);

pub fn ReaderCache(comptime Owner: type) type {
    return struct {
        const Self = @This();
        const runtime = Owner.runtime;
        const identity_files: []const []const u8 = &Owner.identity_files;
        const Entry = struct { owner: Owner, lease: memory.AdmissionLease, identity: Identity, backend: BackendType, invalid: bool = false };
        mutex: std.atomic.Mutex = .unlocked,
        entry: ?Entry = null,

        pub const Handle = struct {
            cache: *Self,
            allocator: A,
            io: std.Io,
            directory: []const u8,

            pub fn owner(self: *const Handle) *Owner {
                return &self.cache.entry.?.owner;
            }

            pub fn invalidate(self: *Handle) void {
                self.cache.entry.?.invalid = true;
            }

            /// Mark drift while borrowed, then retire only after request GPU
            /// scopes have drained and Handle.deinit releases the borrow.
            pub fn verify(self: *Handle, control: Control) !void {
                const observed = identity(self.allocator, self.io, self.directory, identity_files, control) catch |err| switch (err) {
                    error.FileNotFound, error.NotDir => {
                        self.cache.entry.?.invalid = true;
                        return error.ModelArtifactsChanging;
                    },
                    else => return err,
                };
                if (!std.meta.eql(self.cache.entry.?.identity, observed)) {
                    self.cache.entry.?.invalid = true;
                    return error.ModelArtifactsChanging;
                }
            }

            pub fn deinit(self: *Handle) void {
                if (self.cache.entry.?.invalid) self.cache.retire();
                self.cache.mutex.unlock();
                self.* = undefined;
            }
        };

        fn retire(self: *Self) void {
            if (self.entry) |*entry| {
                // Physical destruction must precede the admission refund.
                entry.owner.deinit();
                entry.lease.release();
                self.entry = null;
            }
        }

        /// Called only by the decoder's final owner, after all pins drain.
        pub fn deinit(self: *Self) void {
            self.retire();
            self.* = undefined;
        }

        fn inspect(self: *Self, a: A, io: std.Io, directory: []const u8, limits: memory.Limits, control: Control, backend: BackendType) !Identity {
            const observed = identity(a, io, directory, identity_files, control) catch |err| switch (err) {
                error.FileNotFound, error.NotDir => {
                    if (self.entry != null) {
                        self.retire();
                        return error.ModelArtifactsChanging;
                    }
                    return err;
                },
                else => return err,
            };
            if (self.entry) |*entry| {
                if (entry.backend == backend and std.mem.eql(u8, &entry.identity.path, &observed.path)) {
                    if (!std.meta.eql(entry.identity, observed)) {
                        self.retire();
                        return error.ModelArtifactsChanging;
                    }
                    try runtime.requireAdmission(&entry.lease, limits);
                } else self.retire(); // A profile switch keeps only one reader.
            }
            return observed;
        }

        /// No manager admission/eviction occurs under the cache mutex. A
        /// racing miss can reserve a temporary second lease, then reuse the
        /// winner and immediately refund its unused reservation.
        pub fn acquire(self: *Self, a: A, io: std.Io, manager: anytype, directory: []const u8, limits: memory.Limits, control: Control) !Handle {
            return self.acquireForBackend(a, io, manager, directory, limits, control, .cuda);
        }

        pub fn acquireForBackend(self: *Self, a: A, io: std.Io, manager: anytype, directory: []const u8, limits: memory.Limits, control: Control, backend: BackendType) !Handle {
            if (!@hasDecl(Owner, "openForBackend") and backend != .cuda) return error.UnsupportedMemorillaBackend;
            try runtime.requireLimits(limits);
            try control.lock(&self.mutex);
            const first = self.inspect(a, io, directory, limits, control, backend) catch |err| {
                self.mutex.unlock();
                return err;
            };
            if (self.entry != null) return .{ .cache = self, .allocator = a, .io = io, .directory = directory };
            self.mutex.unlock();
            const plan = if (@hasDecl(runtime, "weightPlanForBackend")) runtime.weightPlanForBackend(backend) else runtime.weightPlan();
            var lease = try manager.acquireRunResourceAmounts(.gpu, limits, plan);
            var transferred = false;
            defer if (!transferred) lease.release();
            try control.lock(&self.mutex);
            errdefer self.mutex.unlock();
            const before = try self.inspect(a, io, directory, limits, control, backend);
            if (!std.meta.eql(first, before)) return error.ModelArtifactsChanging;
            if (self.entry == null) {
                var owner = if (@hasDecl(Owner, "openForBackend"))
                    try Owner.openForBackend(a, io, directory, &lease, limits, control, backend)
                else
                    try Owner.open(a, io, directory, &lease, limits, control);
                errdefer owner.deinit();
                const after = try identity(a, io, directory, identity_files, control);
                if (!std.meta.eql(before, after)) return error.ModelArtifactsChanging;
                self.entry = .{ .owner = owner, .lease = lease, .identity = after, .backend = backend };
                transferred = true;
            }
            return .{ .cache = self, .allocator = a, .io = io, .directory = directory };
        }
    };
}

const TestOwner = struct {
    pub const runtime = reader;
    pub const identity_files = reader.Owner.identity_files;
    controller: *memory.AdmissionController,
    var opened: usize = 0;
    var closed: usize = 0;
    var fail_load: bool = false;

    pub fn open(_: A, _: std.Io, _: []const u8, lease: *memory.AdmissionLease, limits: memory.Limits, _: Control) !TestOwner {
        try reader.requireAdmission(lease, limits);
        if (fail_load) return error.TestReaderLoadFailure;
        opened += 1;
        return .{ .controller = lease.controller.? };
    }
    pub fn deinit(self: *TestOwner) void {
        std.debug.assert(self.controller.snapshot().backend_weight_bytes >= reader.parameter_bytes);
        closed += 1;
    }
};

const TestCache = ReaderCache(TestOwner);

const ResearchTestOwner = struct {
    pub const runtime = research;
    pub const identity_files = research.Owner.identity_files;
    controller: *memory.AdmissionController,
    var opened: usize = 0;
    var closed: usize = 0;

    pub fn open(_: A, _: std.Io, _: []const u8, lease: *memory.AdmissionLease, limits: memory.Limits, _: Control) !ResearchTestOwner {
        try research.requireAdmission(lease, limits);
        opened += 1;
        return .{ .controller = lease.controller.? };
    }
    pub fn deinit(self: *ResearchTestOwner) void {
        std.debug.assert(self.controller.snapshot().backend_weight_bytes >= research.parameter_bytes);
        closed += 1;
    }
};

const ResearchTestCache = ReaderCache(ResearchTestOwner);
const TestManager = struct {
    controller: memory.AdmissionController = .{},
    cache_mutex: *std.atomic.Mutex,
    admissions: usize = 0,

    pub fn acquireRunResourceAmounts(self: *@This(), class: memory.BackendClass, limits: memory.Limits, amounts: memory.AdmissionAmounts) !memory.AdmissionLease {
        // Admission may evict models: the production cache cannot hold its
        // mutex while entering the manager. Exercise that lock rule here.
        if (!self.cache_mutex.tryLock()) return error.TestAdmissionUnderCacheLock;
        self.cache_mutex.unlock();
        self.admissions += 1;
        return self.controller.tryAcquire(class, limits, amounts, false);
    }
};

test "Memorilla reader cache retains bounded admission, fences drift and refunds failed loads" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    for ([_][]const u8{ "a", "b" }) |dir| {
        try temp.dir.createDir(io, dir, .default_dir);
        for ([_][]const u8{ "manifest.json", "config.json", "memory.safetensors" }) |name| {
            const path = try std.fs.path.join(a, &.{ dir, name });
            defer a.free(path);
            try temp.dir.writeFile(io, .{ .sub_path = path, .data = "mock immutable bytes" });
        }
    }
    const first = try temp.dir.realPathFileAlloc(io, "a", a);
    defer a.free(first);
    const second = try temp.dir.realPathFileAlloc(io, "b", a);
    defer a.free(second);
    const limits = memory.Limits{ .host_limit_bytes = 4 << 30, .backend_limit_bytes = 4 << 30, .combined_limit_bytes = 6 << 30 };
    var cache = TestCache{};
    var manager = TestManager{ .cache_mutex = &cache.mutex };
    defer manager.controller.deinit();
    defer cache.deinit();
    TestOwner.opened = 0;
    TestOwner.closed = 0;
    TestOwner.fail_load = false;

    // One owner/lease survives request release; a hit performs no admission.
    var cold = try cache.acquire(a, io, &manager, first, limits, .{});
    try cold.verify(.{});
    cold.deinit();
    try std.testing.expectEqual(@as(usize, 1), TestOwner.opened);
    try std.testing.expectEqual(reader.parameter_bytes, manager.controller.snapshot().backend_weight_bytes);
    var hit = try cache.acquire(a, io, &manager, first, limits, .{});
    hit.deinit();
    try std.testing.expectEqual(@as(usize, 1), manager.admissions);
    var tight = limits;
    tight.backend_limit_bytes = 1;
    try std.testing.expectError(error.ResourceLimitExceeded, cache.acquire(a, io, &manager, first, tight, .{}));
    try std.testing.expectEqual(@as(usize, 0), TestOwner.closed);
    const Cancel = struct {
        fn check(_: ?*anyopaque) anyerror!void {
            return error.Cancelled;
        }
    };
    try std.testing.expectError(error.Cancelled, cache.acquire(a, io, &manager, first, limits, .{ .check_fn = Cancel.check }));
    try std.testing.expectEqual(reader.parameter_bytes, manager.controller.snapshot().backend_weight_bytes);

    // A profile switch retires before reserving its replacement; capacity
    // never grows with the number of profiles sharing this decoder.
    var switched = try cache.acquire(a, io, &manager, second, limits, .{});
    switched.deinit();
    try std.testing.expectEqual(@as(usize, 2), TestOwner.opened);
    try std.testing.expectEqual(@as(usize, 1), TestOwner.closed);
    try std.testing.expectEqual(reader.parameter_bytes, manager.controller.snapshot().backend_weight_bytes);

    try temp.dir.writeFile(io, .{ .sub_path = "b/config.json", .data = "changed config" });
    try std.testing.expectError(error.ModelArtifactsChanging, cache.acquire(a, io, &manager, second, limits, .{}));
    try std.testing.expectEqual(@as(usize, 2), TestOwner.closed);
    try std.testing.expectEqual(@as(usize, 0), manager.controller.snapshot().backend_weight_bytes);
    TestOwner.fail_load = true;
    try std.testing.expectError(error.TestReaderLoadFailure, cache.acquire(a, io, &manager, second, limits, .{}));
    try std.testing.expectEqual(@as(usize, 0), manager.controller.snapshot().backend_weight_bytes);
    TestOwner.fail_load = false;

    // In-flight drift must not free an owner while GPU scopes still borrow it.
    var changed = try cache.acquire(a, io, &manager, second, limits, .{});
    try temp.dir.writeFile(io, .{ .sub_path = "b/extra.json", .data = "{}" });
    try std.testing.expectError(error.ModelArtifactsChanging, changed.verify(.{}));
    try std.testing.expectEqual(@as(usize, 2), TestOwner.closed);
    _ = changed.owner();
    changed.deinit();
    try std.testing.expectEqual(@as(usize, 3), TestOwner.closed);
    try std.testing.expectEqual(@as(usize, 0), manager.controller.snapshot().backend_weight_bytes);
}

test "Memorilla research reader cache fences every pinned research file with its own plan" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    try temp.dir.createDir(io, "r", .default_dir);
    for (research.Owner.identity_files) |name| {
        const path = try std.fs.path.join(a, &.{ "r", name });
        defer a.free(path);
        try temp.dir.writeFile(io, .{ .sub_path = path, .data = "mock immutable bytes" });
    }
    const directory = try temp.dir.realPathFileAlloc(io, "r", a);
    defer a.free(directory);
    const limits = memory.Limits{ .host_limit_bytes = 4 << 30, .backend_limit_bytes = 4 << 30, .combined_limit_bytes = 6 << 30 };
    var cache = ResearchTestCache{};
    var manager = TestManager{ .cache_mutex = &cache.mutex };
    defer manager.controller.deinit();
    defer cache.deinit();
    ResearchTestOwner.opened = 0;
    ResearchTestOwner.closed = 0;

    // The research plan reserves the reader on the device and the copy head
    // (plus table norms) on the host; a released-plan lease is insufficient.
    const released_plan = reader.weightPlan();
    var short = try manager.controller.tryAcquire(.gpu, limits, released_plan, false);
    try std.testing.expectError(error.MemorillaReaderAdmissionRequired, research.requireAdmission(&short, limits));
    short.release();

    var cold = try cache.acquire(a, io, &manager, directory, limits, .{});
    try cold.verify(.{});
    cold.deinit();
    try std.testing.expectEqual(@as(usize, 1), ResearchTestOwner.opened);
    try std.testing.expectEqual(research.parameter_bytes, manager.controller.snapshot().backend_weight_bytes);
    try std.testing.expectEqual(research.weightPlan().host_weight_bytes, manager.controller.snapshot().host_weight_bytes);
    var hit = try cache.acquire(a, io, &manager, directory, limits, .{});
    hit.deinit();
    try std.testing.expectEqual(@as(usize, 1), manager.admissions);

    // Drift in a research-only pinned file retires the entry; the released
    // identity list would not have noticed it.
    const before = try identity(a, io, directory, &reader.Owner.identity_files, .{});
    try temp.dir.writeFile(io, .{ .sub_path = "r/protocol.json", .data = "{\"system_prompt\":\"changed\"}" });
    const after = try identity(a, io, directory, &reader.Owner.identity_files, .{});
    try std.testing.expect(std.mem.eql(u8, &before.path, &after.path));
    try std.testing.expectError(error.ModelArtifactsChanging, cache.acquire(a, io, &manager, directory, limits, .{}));
    try std.testing.expectEqual(@as(usize, 1), ResearchTestOwner.closed);
    try std.testing.expectEqual(@as(usize, 0), manager.controller.snapshot().backend_weight_bytes);
    var reloaded = try cache.acquire(a, io, &manager, directory, limits, .{});
    try temp.dir.writeFile(io, .{ .sub_path = "r/copy-head.safetensors", .data = "replaced copy head" });
    try std.testing.expectError(error.ModelArtifactsChanging, reloaded.verify(.{}));
    reloaded.deinit();
    try std.testing.expectEqual(@as(usize, 2), ResearchTestOwner.closed);
    try std.testing.expectEqual(@as(usize, 0), manager.controller.snapshot().backend_weight_bytes);
}

/// The bundle's run-time encoder LoRA (`encoder-lora.safetensors`, pinned with
/// `candidate.json` and `protocol.json`), cached per encoder with the same
/// fence: full verification on a miss, stat identity on a hit.
pub const adapter_identity_files = [_][]const u8{ "manifest.json", encoder_lora.file_name, reader_bundle.research_candidate_file, reader_bundle.research_protocol_file };

pub const AdapterCache = struct {
    const Entry = struct { adapter: encoder_lora.Adapter, identity: Identity, geometry: encoder_lora.Geometry, lease: memory.AdmissionLease };

    mutex: std.atomic.Mutex = .unlocked,
    entry: ?Entry = null,

    /// Holds the cache mutex: the adapter is read-only while borrowed.
    pub const Handle = struct {
        cache: *AdapterCache,

        pub fn adapter(self: *const Handle) *const encoder_lora.Adapter {
            return &self.cache.entry.?.adapter;
        }

        pub fn deinit(self: *Handle) void {
            self.cache.mutex.unlock();
            self.* = undefined;
        }
    };

    fn retire(self: *AdapterCache) void {
        if (self.entry) |*entry| {
            entry.adapter.deinit();
            entry.lease.release();
            self.entry = null;
        }
    }

    pub fn deinit(self: *AdapterCache) void {
        self.retire();
        self.* = undefined;
    }

    fn observe(self: *AdapterCache, a: A, io: std.Io, directory: []const u8, geometry: encoder_lora.Geometry, control: Control, observed: *Identity) !bool {
        observed.* = identity(a, io, directory, &adapter_identity_files, control) catch |err| {
            self.retire();
            return err;
        };
        if (self.entry) |*entry| {
            if (std.meta.eql(entry.identity, observed.*) and std.meta.eql(entry.geometry, geometry)) return true;
            self.retire();
        }
        return false;
    }

    /// Borrow the bundle's adapter, loading and verifying it on a miss into
    /// `allocator` (the encoder's long-lived allocator). The load and the
    /// admission happen outside the mutex.
    pub fn acquire(self: *AdapterCache, allocator: A, a: A, io: std.Io, manager: anytype, directory: []const u8, geometry: encoder_lora.Geometry, limits: memory.Limits, control: Control) !Handle {
        var first: Identity = undefined;
        try control.lock(&self.mutex);
        const hit = self.observe(a, io, directory, geometry, control, &first) catch |err| {
            self.mutex.unlock();
            return err;
        };
        if (hit) return .{ .cache = self };
        self.mutex.unlock();
        var loaded = try encoder_lora.loadBundle(allocator, directory, geometry);
        var owns_loaded = true;
        defer if (owns_loaded) loaded.deinit();
        const after = try identity(a, io, directory, &adapter_identity_files, control);
        if (!std.meta.eql(first, after)) return error.ModelArtifactsChanging;
        var lease = try manager.acquireRunResourceAmounts(.cpu, limits, .{ .host_weight_bytes = loaded.bytes() });
        var owns_lease = true;
        defer if (owns_lease) lease.release();
        try control.lock(&self.mutex);
        errdefer self.mutex.unlock();
        var now: Identity = undefined;
        // A racing miss may have installed the same adapter: reuse it.
        if (try self.observe(a, io, directory, geometry, control, &now)) return .{ .cache = self };
        if (!std.meta.eql(now, after)) return error.ModelArtifactsChanging;
        self.entry = .{ .adapter = loaded, .identity = now, .geometry = geometry, .lease = lease };
        owns_loaded = false;
        owns_lease = false;
        return .{ .cache = self };
    }
};
