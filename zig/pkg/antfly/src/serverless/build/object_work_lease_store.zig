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

//! Durable serverless work leases backed by conditional object-store writes.
//! The record is retained after release so fencing tokens never move backwards.

const std = @import("std");
const objectstore = @import("objectstore");
const work_lease = @import("work_lease.zig");
const head_coordination = @import("../head_coordination.zig");

const Allocator = std.mem.Allocator;

const CurrentLease = struct {
    head_version: u64,
    owner_id: ?[]u8,
    fencing_token: u64,
    expires_at_unix_ns: u64,
    released: bool,
    body_carries_coordination_etag: bool,
    revision: objectstore.ObjectRevision,

    pub fn deinit(self: *CurrentLease, alloc: Allocator) void {
        if (self.owner_id) |owner_id| alloc.free(owner_id);
        var owned = self.revision;
        owned.deinit(alloc);
        self.* = undefined;
    }
};

const CurrentFenceFloor = struct {
    value: u64,
    revision: objectstore.ObjectRevision,

    pub fn deinit(self: *CurrentFenceFloor, alloc: Allocator) void {
        var owned = self.revision;
        owned.deinit(alloc);
        self.* = undefined;
    }
};

pub const ObjectWorkLeaseStore = struct {
    alloc: Allocator,
    client: objectstore.Client,
    bucket: []u8,
    prefix: []u8,

    pub fn initWithClient(
        alloc: Allocator,
        client: objectstore.Client,
        bucket: []const u8,
        prefix: []const u8,
    ) !ObjectWorkLeaseStore {
        var borrowed_client = client;
        if (!(try borrowed_client.bucketExists(bucket))) {
            try borrowed_client.makeBucket(bucket);
        }
        return .{
            .alloc = alloc,
            .client = borrowed_client,
            .bucket = try alloc.dupe(u8, bucket),
            .prefix = try alloc.dupe(u8, prefix),
        };
    }

    pub fn deinit(self: *ObjectWorkLeaseStore) void {
        self.alloc.free(self.bucket);
        self.alloc.free(self.prefix);
        self.* = undefined;
    }

    pub fn provider(self: *ObjectWorkLeaseStore) work_lease.Provider {
        return .{ .ptr = self, .vtable = &vtable };
    }

    pub fn acquire(
        self: *ObjectWorkLeaseStore,
        namespace: []const u8,
        owner_id: []const u8,
        now_unix_ns: u64,
        ttl_ns: u64,
    ) !?work_lease.Acquisition {
        const expires_at = std.math.add(u64, now_unix_ns, ttl_ns) catch {
            return error.LeaseExpiryOverflow;
        };
        const key = try keyAlloc(self.alloc, self.prefix, namespace);
        defer self.alloc.free(key);

        var current = try self.readCurrentAlloc(key);
        defer if (current) |*value| value.deinit(self.alloc);

        var took_over = false;
        var fencing_token: u64 = if (current == null) try self.reserveFencingToken(namespace, 0) else 0;
        if (current) |value| {
            // Acquisition denotes a new worker incarnation. Even a matching
            // configured owner must not inherit an active token: only renew()
            // may extend the exact held lease.
            if (!value.released and value.expires_at_unix_ns > now_unix_ns) {
                // Seed the separate floor while rolling forward from binaries
                // that only stored their token in HEAD metadata.
                if (!value.body_carries_coordination_etag) {
                    try self.ensureFencingFloor(namespace, value.fencing_token);
                }
                return null;
            }
            if (value.released or value.expires_at_unix_ns <= now_unix_ns) {
                fencing_token = try self.reserveFencingToken(namespace, value.fencing_token);
                took_over = !value.released;
            }
        }

        const proposed = head_coordination.Record{
            .head_version = if (current) |value| value.head_version else 0,
            .owner_id = owner_id,
            .fencing_token = fencing_token,
            .expires_at_unix_ns = expires_at,
            .released = false,
        };
        const payload = try head_coordination.payloadAlloc(self.alloc, proposed);
        defer self.alloc.free(payload);
        const content_type = try head_coordination.contentTypeAlloc(self.alloc, proposed);
        defer self.alloc.free(content_type);

        var result = self.client.compareAndPut(self.bucket, key, payload, if (current) |value| value.revision else null, .{
            .content_type = content_type,
        }) catch |err| switch (err) {
            error.PreconditionFailed => return null,
            else => {
                if (try self.recordMatches(key, proposed)) {
                    return .{
                        .fencing_token = fencing_token,
                        .expires_at_unix_ns = expires_at,
                        .took_over = took_over,
                    };
                }
                return err;
            },
        };
        defer result.deinit(self.alloc);
        return .{
            .fencing_token = fencing_token,
            .expires_at_unix_ns = expires_at,
            .took_over = took_over,
        };
    }

    pub fn validate(
        self: *ObjectWorkLeaseStore,
        namespace: []const u8,
        owner_id: []const u8,
        fencing_token: u64,
        now_unix_ns: u64,
    ) !void {
        const key = try keyAlloc(self.alloc, self.prefix, namespace);
        defer self.alloc.free(key);
        var current = (try self.readCurrentAlloc(key)) orelse return error.WorkLeaseLost;
        defer current.deinit(self.alloc);
        if (current.owner_id == null or
            !std.mem.eql(u8, current.owner_id.?, owner_id) or
            current.fencing_token != fencing_token or
            current.released or
            current.expires_at_unix_ns <= now_unix_ns)
        {
            return error.WorkLeaseLost;
        }
    }

    pub fn acquireBootstrap(
        self: *ObjectWorkLeaseStore,
        namespace: []const u8,
        owner_id: []const u8,
        now_unix_ns: u64,
        ttl_ns: u64,
    ) !?work_lease.Acquisition {
        return self.acquire(namespace, owner_id, now_unix_ns, ttl_ns);
    }

    pub fn releaseBootstrap(self: *ObjectWorkLeaseStore, namespace: []const u8, owner_id: []const u8, fencing_token: u64) !bool {
        return self.release(namespace, owner_id, fencing_token);
    }

    pub fn renewBootstrap(self: *ObjectWorkLeaseStore, namespace: []const u8, owner_id: []const u8, fencing_token: u64, now_unix_ns: u64, ttl_ns: u64) !u64 {
        return self.renew(namespace, owner_id, fencing_token, now_unix_ns, ttl_ns);
    }

    pub fn renew(
        self: *ObjectWorkLeaseStore,
        namespace: []const u8,
        owner_id: []const u8,
        fencing_token: u64,
        now_unix_ns: u64,
        ttl_ns: u64,
    ) !u64 {
        const expires_at = std.math.add(u64, now_unix_ns, ttl_ns) catch {
            return error.LeaseExpiryOverflow;
        };
        const key = try keyAlloc(self.alloc, self.prefix, namespace);
        defer self.alloc.free(key);
        var current = (try self.readCurrentAlloc(key)) orelse return error.WorkLeaseLost;
        defer current.deinit(self.alloc);
        if (current.owner_id == null or
            !std.mem.eql(u8, current.owner_id.?, owner_id) or
            current.fencing_token != fencing_token or
            current.released)
        {
            return error.WorkLeaseLost;
        }

        const proposed = head_coordination.Record{
            .head_version = current.head_version,
            .owner_id = owner_id,
            .fencing_token = fencing_token,
            .expires_at_unix_ns = expires_at,
            .released = false,
        };
        const payload = try head_coordination.payloadAlloc(self.alloc, proposed);
        defer self.alloc.free(payload);
        const content_type = try head_coordination.contentTypeAlloc(self.alloc, proposed);
        defer self.alloc.free(content_type);
        var result = self.client.compareAndPut(self.bucket, key, payload, current.revision, .{
            .content_type = content_type,
        }) catch |err| switch (err) {
            error.PreconditionFailed => return error.WorkLeaseLost,
            else => {
                if (try self.recordMatches(key, proposed)) return expires_at;
                return err;
            },
        };
        defer result.deinit(self.alloc);
        return expires_at;
    }

    pub fn release(
        self: *ObjectWorkLeaseStore,
        namespace: []const u8,
        owner_id: []const u8,
        fencing_token: u64,
    ) !bool {
        const key = try keyAlloc(self.alloc, self.prefix, namespace);
        defer self.alloc.free(key);
        var current = (try self.readCurrentAlloc(key)) orelse return false;
        defer current.deinit(self.alloc);
        if (current.owner_id == null or
            !std.mem.eql(u8, current.owner_id.?, owner_id) or
            current.fencing_token != fencing_token)
        {
            return false;
        }

        const released_record = head_coordination.Record{
            .head_version = current.head_version,
            .owner_id = owner_id,
            .fencing_token = fencing_token,
            .expires_at_unix_ns = 0,
            .released = true,
        };
        const payload = try head_coordination.payloadAlloc(self.alloc, released_record);
        defer self.alloc.free(payload);
        const content_type = try head_coordination.contentTypeAlloc(self.alloc, released_record);
        defer self.alloc.free(content_type);
        var result = self.client.compareAndPut(self.bucket, key, payload, current.revision, .{
            .content_type = content_type,
        }) catch |err| switch (err) {
            error.PreconditionFailed => return false,
            else => {
                if (try self.recordMatches(key, released_record)) return true;
                return err;
            },
        };
        defer result.deinit(self.alloc);
        return true;
    }

    fn readCurrentAlloc(self: *ObjectWorkLeaseStore, key: []const u8) !?CurrentLease {
        var result = self.client.getObject(self.bucket, key, .{ .skip_metadata_probe = true }) catch |err| switch (err) {
            error.FileNotFound => return null,
            else => return err,
        };
        defer result.deinit(self.alloc);
        const revision = result.metadata.writeRevision() orelse return error.MissingLeaseObjectEtag;
        const trimmed = std.mem.trim(u8, result.body, " \t\r\n");
        var record: head_coordination.Record = undefined;
        var owner_id: ?[]u8 = null;
        const body_head = std.fmt.parseInt(u64, trimmed, 10) catch return error.InvalidWorkLeaseRecord;
        if (try head_coordination.parseContentTypeAlloc(self.alloc, result.metadata.content_type)) |parsed_value| {
            var parsed = parsed_value;
            defer parsed.deinit();
            if (!head_coordination.valid(parsed.value) or parsed.value.head_version != body_head)
                return error.InvalidWorkLeaseRecord;
            if (parsed.value.owner_id) |borrowed_owner_id| {
                owner_id = try self.alloc.dupe(u8, borrowed_owner_id);
            }
            record = parsed.value;
        } else {
            record = head_coordination.Record.fromLegacyHead(body_head);
        }
        errdefer if (owner_id) |owned| self.alloc.free(owned);
        const owned_revision = try revision.clone(self.alloc);
        return .{
            .head_version = record.head_version,
            .owner_id = owner_id,
            .fencing_token = record.fencing_token,
            .expires_at_unix_ns = record.expires_at_unix_ns,
            .released = record.released,
            .body_carries_coordination_etag = head_coordination.hasPayloadFingerprint(result.body),
            .revision = owned_revision,
        };
    }

    fn recordMatches(self: *ObjectWorkLeaseStore, key: []const u8, expected: head_coordination.Record) !bool {
        var current = (try self.readCurrentAlloc(key)) orelse return false;
        defer current.deinit(self.alloc);
        return current.owner_id != null and
            expected.owner_id != null and
            std.mem.eql(u8, current.owner_id.?, expected.owner_id.?) and
            current.fencing_token == expected.fencing_token and
            current.expires_at_unix_ns == expected.expires_at_unix_ns and
            current.released == expected.released;
    }

    /// Allocate a token from a monotonic object that legacy HEAD writers do
    /// not know about and therefore cannot erase. Tokens may be burned by a
    /// lost HEAD CAS, but they can never be reused or move backwards.
    fn reserveFencingToken(self: *ObjectWorkLeaseStore, namespace: []const u8, minimum: u64) !u64 {
        const key = try fenceFloorKeyAlloc(self.alloc, self.prefix, namespace);
        defer self.alloc.free(key);
        while (true) {
            var current = try self.readFenceFloorAlloc(key);
            defer if (current) |*value| value.deinit(self.alloc);
            const floor = if (current) |value| @max(value.value, minimum) else minimum;
            const proposed = std.math.add(u64, floor, 1) catch
                return error.LeaseFencingTokenExhausted;
            const payload = try std.fmt.allocPrint(self.alloc, "{d}", .{proposed});
            defer self.alloc.free(payload);
            var result = self.client.compareAndPut(self.bucket, key, payload, if (current) |value| value.revision else null, .{
                .content_type = "text/plain",
            }) catch |err| switch (err) {
                error.PreconditionFailed => continue,
                else => {
                    var observed = try self.readFenceFloorAlloc(key);
                    defer if (observed) |*value| value.deinit(self.alloc);
                    if (observed) |value| {
                        // Equality does not prove that our request committed:
                        // a concurrent allocator may have proposed the same
                        // token. Advance again so an ambiguous result can burn
                        // a token but can never hand it out twice.
                        if (value.value >= proposed) continue;
                    }
                    return err;
                },
            };
            defer result.deinit(self.alloc);
            return proposed;
        }
    }

    fn ensureFencingFloor(self: *ObjectWorkLeaseStore, namespace: []const u8, minimum: u64) !void {
        const key = try fenceFloorKeyAlloc(self.alloc, self.prefix, namespace);
        defer self.alloc.free(key);
        while (true) {
            var current = try self.readFenceFloorAlloc(key);
            defer if (current) |*value| value.deinit(self.alloc);
            if (current) |value| {
                if (value.value >= minimum) return;
            }
            const payload = try std.fmt.allocPrint(self.alloc, "{d}", .{minimum});
            defer self.alloc.free(payload);
            var result = self.client.compareAndPut(self.bucket, key, payload, if (current) |value| value.revision else null, .{
                .content_type = "text/plain",
            }) catch |err| switch (err) {
                error.PreconditionFailed => continue,
                else => {
                    var observed = try self.readFenceFloorAlloc(key);
                    defer if (observed) |*value| value.deinit(self.alloc);
                    if (observed) |value| {
                        if (value.value >= minimum) return;
                    }
                    return err;
                },
            };
            defer result.deinit(self.alloc);
            return;
        }
    }

    fn readFenceFloorAlloc(self: *ObjectWorkLeaseStore, key: []const u8) !?CurrentFenceFloor {
        var result = self.client.getObject(self.bucket, key, .{ .skip_metadata_probe = true }) catch |err| switch (err) {
            error.FileNotFound => return null,
            else => return err,
        };
        defer result.deinit(self.alloc);
        const revision = result.metadata.writeRevision() orelse return error.MissingLeaseObjectEtag;
        return .{
            .value = try std.fmt.parseInt(u64, std.mem.trim(u8, result.body, " \t\r\n"), 10),
            .revision = try revision.clone(self.alloc),
        };
    }

    const vtable: work_lease.Provider.VTable = .{
        .acquire = erasedAcquire,
        .validate = erasedValidate,
        .renew = erasedRenew,
        .release = erasedRelease,
        .acquire_bootstrap = erasedAcquireBootstrap,
        .release_bootstrap = erasedReleaseBootstrap,
        .renew_bootstrap = erasedRenewBootstrap,
    };

    fn erasedAcquire(
        ptr: *anyopaque,
        namespace: []const u8,
        owner_id: []const u8,
        now_unix_ns: u64,
        ttl_ns: u64,
    ) !?work_lease.Acquisition {
        const self: *ObjectWorkLeaseStore = @ptrCast(@alignCast(ptr));
        return try self.acquire(namespace, owner_id, now_unix_ns, ttl_ns);
    }

    fn erasedValidate(
        ptr: *anyopaque,
        namespace: []const u8,
        owner_id: []const u8,
        fencing_token: u64,
        now_unix_ns: u64,
    ) !void {
        const self: *ObjectWorkLeaseStore = @ptrCast(@alignCast(ptr));
        try self.validate(namespace, owner_id, fencing_token, now_unix_ns);
    }

    fn erasedRelease(
        ptr: *anyopaque,
        namespace: []const u8,
        owner_id: []const u8,
        fencing_token: u64,
    ) !bool {
        const self: *ObjectWorkLeaseStore = @ptrCast(@alignCast(ptr));
        return try self.release(namespace, owner_id, fencing_token);
    }

    fn erasedRenew(
        ptr: *anyopaque,
        namespace: []const u8,
        owner_id: []const u8,
        fencing_token: u64,
        now_unix_ns: u64,
        ttl_ns: u64,
    ) !u64 {
        const self: *ObjectWorkLeaseStore = @ptrCast(@alignCast(ptr));
        return try self.renew(
            namespace,
            owner_id,
            fencing_token,
            now_unix_ns,
            ttl_ns,
        );
    }

    fn erasedAcquireBootstrap(
        ptr: *anyopaque,
        namespace: []const u8,
        owner_id: []const u8,
        now_unix_ns: u64,
        ttl_ns: u64,
    ) !?work_lease.Acquisition {
        const self: *ObjectWorkLeaseStore = @ptrCast(@alignCast(ptr));
        return try self.acquireBootstrap(namespace, owner_id, now_unix_ns, ttl_ns);
    }

    fn erasedReleaseBootstrap(
        ptr: *anyopaque,
        namespace: []const u8,
        owner_id: []const u8,
        fencing_token: u64,
    ) !bool {
        const self: *ObjectWorkLeaseStore = @ptrCast(@alignCast(ptr));
        return try self.releaseBootstrap(namespace, owner_id, fencing_token);
    }

    fn erasedRenewBootstrap(
        ptr: *anyopaque,
        namespace: []const u8,
        owner_id: []const u8,
        fencing_token: u64,
        now_unix_ns: u64,
        ttl_ns: u64,
    ) !u64 {
        const self: *ObjectWorkLeaseStore = @ptrCast(@alignCast(ptr));
        return try self.renewBootstrap(
            namespace,
            owner_id,
            fencing_token,
            now_unix_ns,
            ttl_ns,
        );
    }
};

fn keyAlloc(alloc: Allocator, prefix: []const u8, namespace: []const u8) ![]u8 {
    if (prefix.len == 0) {
        return try std.fmt.allocPrint(alloc, "{s}/HEAD", .{namespace});
    }
    return try std.fmt.allocPrint(alloc, "{s}/{s}/HEAD", .{ prefix, namespace });
}

fn fenceFloorKeyAlloc(alloc: Allocator, prefix: []const u8, namespace: []const u8) ![]u8 {
    if (prefix.len == 0) {
        return try std.fmt.allocPrint(alloc, "{s}/HEAD_FENCE", .{namespace});
    }
    return try std.fmt.allocPrint(alloc, "{s}/{s}/HEAD_FENCE", .{ prefix, namespace });
}

test "serverless object work lease fences stale owners and reconciles ambiguous acquisition" {
    const alloc = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(alloc);
    defer memory.deinit();
    var faults = objectstore.ScriptedFaultClient.init(alloc, memory.client());
    defer faults.deinit();
    var store = try ObjectWorkLeaseStore.initWithClient(
        alloc,
        faults.client(),
        "leases",
        "tenant",
    );
    defer store.deinit();
    const provider = store.provider();

    var seed_client = memory.client();
    var seed = try seed_client.putObject("leases", "tenant/docs/HEAD", "1", .{
        .content_type = "text/plain",
        .if_none_match = true,
    });
    seed.deinit(alloc);

    const first = (try provider.acquire("docs", "worker-a", 100, 10)).?;
    try std.testing.expectEqual(@as(u64, 1), first.fencing_token);
    try std.testing.expect(!(first.took_over));
    var legacy_client = memory.client();
    var legacy_head = try legacy_client.getObject("leases", "tenant/docs/HEAD", .{});
    defer legacy_head.deinit(alloc);
    try std.testing.expectEqual(
        @as(u64, 1),
        try std.fmt.parseInt(u64, std.mem.trim(u8, legacy_head.body, " \t\r\n"), 10),
    );
    try std.testing.expect((try provider.acquire("docs", "worker-a", 109, 10)) == null);
    try std.testing.expect((try provider.acquire("docs", "worker-b", 109, 10)) == null);
    try std.testing.expectError(
        error.WorkLeaseLost,
        provider.validate("docs", "worker-a", first.fencing_token, 110),
    );

    faults.commitNextPutThenFail(error.Timeout);
    const second = (try provider.acquire("docs", "worker-b", 110, 10)).?;
    try std.testing.expectEqual(@as(u64, 3), second.fencing_token);
    try std.testing.expect(second.took_over);
    try std.testing.expectError(
        error.WorkLeaseLost,
        provider.validate("docs", "worker-a", first.fencing_token, 111),
    );
    try provider.validate("docs", "worker-b", second.fencing_token, 111);

    try std.testing.expect(try provider.release("docs", "worker-b", second.fencing_token));
    const third = (try provider.acquire("docs", "worker-c", 112, 10)).?;
    try std.testing.expectEqual(@as(u64, 4), third.fencing_token);
    try std.testing.expect(!third.took_over);
}

test "serverless head publication atomically rejects a stale fencing token" {
    const alloc = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(alloc);
    defer memory.deinit();

    var progress_impl = try @import("../catalog/object_progress_store.zig").ObjectProgressStore.initWithClient(
        alloc,
        memory.client(),
        "coordination",
        "tenant",
    );
    var progress = progress_impl.progressStore();
    defer progress.deinit();
    var leases = try ObjectWorkLeaseStore.initWithClient(
        alloc,
        memory.client(),
        "coordination",
        "tenant",
    );
    defer leases.deinit();
    const provider = leases.provider();

    try std.testing.expect(try progress.compareAndSwapHead("docs", null, 1));

    const stale = (try provider.acquire("docs", "worker-a", 100, 10)).?;
    const replacement = (try provider.acquire("docs", "worker-b", 110, 100)).?;
    try std.testing.expect(replacement.fencing_token > stale.fencing_token);
    try std.testing.expectError(
        error.WorkLeaseLost,
        progress.compareAndSwapHeadFenced("docs", 1, 2, .{
            .owner_id = "worker-a",
            .fencing_token = stale.fencing_token,
        }),
    );
    try std.testing.expect(try progress.compareAndSwapHeadFenced("docs", 1, 2, .{
        .owner_id = "worker-b",
        .fencing_token = replacement.fencing_token,
    }));
    try std.testing.expectEqual(@as(u64, 2), try progress.getHead("docs"));
    var legacy_client = memory.client();
    var legacy_head = try legacy_client.getObject("coordination", "tenant/docs/HEAD", .{});
    defer legacy_head.deinit(alloc);
    try std.testing.expectEqual(
        @as(u64, 2),
        try std.fmt.parseInt(u64, std.mem.trim(u8, legacy_head.body, " \t\r\n"), 10),
    );
}

test "serverless bootstrap and first publication share one fenced ownership record" {
    const alloc = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(alloc);
    defer memory.deinit();
    var store = try ObjectWorkLeaseStore.initWithClient(
        alloc,
        memory.client(),
        "coordination",
        "tenant",
    );
    defer store.deinit();

    const bootstrap = (try store.provider().acquireBootstrap("docs", "new-worker", 100, 10)).?;
    try std.testing.expect(
        (try store.provider().acquireBootstrap("docs", "contender", 100, 10)) == null,
    );
    var progress_impl = try @import("../catalog/object_progress_store.zig").ObjectProgressStore.initWithClient(alloc, memory.client(), "coordination", "tenant");
    defer progress_impl.deinit();
    var progress = progress_impl.progressStore();
    try std.testing.expectError(error.FileNotFound, progress.getHead("docs"));
    const replacement = (try store.provider().acquire("docs", "contender", 111, 10)).?;
    try std.testing.expect(replacement.fencing_token > bootstrap.fencing_token);
    try std.testing.expectError(error.WorkLeaseLost, progress.compareAndSwapHeadFenced("docs", null, 1, .{ .owner_id = "new-worker", .fencing_token = bootstrap.fencing_token }));
    try std.testing.expect(try progress.compareAndSwapHeadFenced("docs", null, 1, .{ .owner_id = "contender", .fencing_token = replacement.fencing_token }));
    try std.testing.expectEqual(@as(u64, 1), try progress.getHead("docs"));
    try std.testing.expect(try store.provider().releaseBootstrap(
        "docs",
        "contender",
        replacement.fencing_token,
    ));
}

test "serverless bootstrap lease renewal prevents takeover past its original expiry" {
    const alloc = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(alloc);
    defer memory.deinit();
    var store = try ObjectWorkLeaseStore.initWithClient(
        alloc,
        memory.client(),
        "coordination",
        "tenant",
    );
    defer store.deinit();
    const provider = store.provider();

    const incumbent = (try provider.acquireBootstrap("docs", "worker-a", 100, 10)).?;
    try std.testing.expectEqual(
        @as(u64, 119),
        try provider.renewBootstrap(
            "docs",
            "worker-a",
            incumbent.fencing_token,
            109,
            10,
        ),
    );
    try std.testing.expect((try provider.acquireBootstrap("docs", "worker-b", 111, 10)) == null);

    const replacement = (try provider.acquireBootstrap("docs", "worker-b", 119, 10)).?;
    try std.testing.expect(replacement.fencing_token > incumbent.fencing_token);
    try std.testing.expectError(
        error.WorkLeaseLost,
        provider.renewBootstrap(
            "docs",
            "worker-a",
            incumbent.fencing_token,
            120,
            10,
        ),
    );
}

test "serverless lease body CAS rejects a stale metadata-only renewal" {
    const alloc = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(alloc);
    defer memory.deinit();
    var progress_impl = try @import("../catalog/object_progress_store.zig").ObjectProgressStore.initWithClient(
        alloc,
        memory.client(),
        "coordination",
        "tenant",
    );
    var progress = progress_impl.progressStore();
    defer progress.deinit();
    var leases = try ObjectWorkLeaseStore.initWithClient(
        alloc,
        memory.client(),
        "coordination",
        "tenant",
    );
    defer leases.deinit();
    const provider = leases.provider();

    try std.testing.expect(try progress.compareAndSwapHead("docs", null, 1));
    const stale = (try provider.acquire("docs", "worker-a", 100, 10)).?;
    var raw = memory.client();
    var before_takeover = try raw.getObject("coordination", "tenant/docs/HEAD", .{});
    const stale_etag = try alloc.dupe(u8, before_takeover.metadata.etag.?);
    before_takeover.deinit(alloc);
    defer alloc.free(stale_etag);

    const stale_renewal = head_coordination.Record{
        .head_version = 1,
        .owner_id = "worker-a",
        .fencing_token = stale.fencing_token,
        .expires_at_unix_ns = 210,
        .released = false,
    };
    const stale_payload = try head_coordination.payloadAlloc(alloc, stale_renewal);
    defer alloc.free(stale_payload);
    const stale_content_type = try head_coordination.contentTypeAlloc(alloc, stale_renewal);
    defer alloc.free(stale_content_type);

    const replacement = (try provider.acquire("docs", "worker-b", 110, 100)).?;
    try std.testing.expect(replacement.fencing_token > stale.fencing_token);
    try std.testing.expectError(
        error.PreconditionFailed,
        raw.putObject("coordination", "tenant/docs/HEAD", stale_payload, .{
            .content_type = stale_content_type,
            .if_match_etag = stale_etag,
        }),
    );
    try provider.validate("docs", "worker-b", replacement.fencing_token, 111);
}

test "serverless work lease and progress store reject JSON coordination HEAD bodies" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    var leases = try ObjectWorkLeaseStore.initWithClient(a, client, "coordination", "tenant");
    defer leases.deinit();
    var progress_impl = try @import("../catalog/object_progress_store.zig").ObjectProgressStore.initWithClient(a, client, "coordination", "tenant");
    var progress = progress_impl.progressStore();
    defer progress.deinit();

    const body = try std.json.Stringify.valueAlloc(a, head_coordination.Record{ .head_version = 7 }, .{});
    defer a.free(body);
    var stored = try client.putObject("coordination", "tenant/docs/HEAD", body, .{ .content_type = "application/json", .if_none_match = true });
    defer stored.deinit(a);
    try std.testing.expectError(error.InvalidHeadCoordinationRecord, progress.getHead("docs"));
    try std.testing.expectError(error.InvalidWorkLeaseRecord, leases.provider().acquire("docs", "worker", 100, 10));
}

test "serverless legacy head writer cannot reset the fencing epoch" {
    const alloc = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(alloc);
    defer memory.deinit();
    var progress_impl = try @import("../catalog/object_progress_store.zig").ObjectProgressStore.initWithClient(
        alloc,
        memory.client(),
        "coordination",
        "tenant",
    );
    var progress = progress_impl.progressStore();
    defer progress.deinit();
    var leases = try ObjectWorkLeaseStore.initWithClient(
        alloc,
        memory.client(),
        "coordination",
        "tenant",
    );
    defer leases.deinit();
    const provider = leases.provider();

    try std.testing.expect(try progress.compareAndSwapHead("docs", null, 1));
    const stale = (try provider.acquire("docs", "stable-owner", 100, 10)).?;
    try std.testing.expectEqual(@as(u64, 1), stale.fencing_token);

    var legacy_client = memory.client();
    var current = try legacy_client.getObject("coordination", "tenant/docs/HEAD", .{});
    const current_etag = try alloc.dupe(u8, current.metadata.etag.?);
    current.deinit(alloc);
    defer alloc.free(current_etag);
    var legacy_publish = try legacy_client.putObject("coordination", "tenant/docs/HEAD", "2", .{
        .content_type = "text/plain",
        .if_match_etag = current_etag,
    });
    legacy_publish.deinit(alloc);

    const replacement = (try provider.acquire("docs", "stable-owner", 101, 10)).?;
    try std.testing.expect(replacement.fencing_token > stale.fencing_token);
    try std.testing.expectError(
        error.WorkLeaseLost,
        progress.compareAndSwapHeadFenced("docs", 2, 3, .{
            .owner_id = "stable-owner",
            .fencing_token = stale.fencing_token,
        }),
    );
    try std.testing.expect(try progress.compareAndSwapHeadFenced("docs", 2, 3, .{
        .owner_id = "stable-owner",
        .fencing_token = replacement.fencing_token,
    }));
}

test "serverless active pre-floor lease seeds rollback-safe fencing epoch" {
    const alloc = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(alloc);
    defer memory.deinit();
    var leases = try ObjectWorkLeaseStore.initWithClient(
        alloc,
        memory.client(),
        "coordination",
        "tenant",
    );
    defer leases.deinit();

    const active = head_coordination.Record{
        .head_version = 7,
        .owner_id = "old-new-worker",
        .fencing_token = 41,
        .expires_at_unix_ns = 200,
        .released = false,
    };
    const active_content_type = try head_coordination.contentTypeAlloc(alloc, active);
    defer alloc.free(active_content_type);
    var raw = memory.client();
    var seeded = try raw.putObject("coordination", "tenant/docs/HEAD", "7", .{
        .content_type = active_content_type,
        .if_none_match = true,
    });
    seeded.deinit(alloc);

    // A conflicting new worker cannot inherit the active lease, but observing
    // it migrates the durable floor before an old binary can erase metadata.
    try std.testing.expect((try leases.provider().acquire("docs", "new-worker", 100, 10)) == null);
    var current = try raw.getObject("coordination", "tenant/docs/HEAD", .{});
    const current_etag = try alloc.dupe(u8, current.metadata.etag.?);
    current.deinit(alloc);
    defer alloc.free(current_etag);
    var legacy = try raw.putObject("coordination", "tenant/docs/HEAD", "7", .{
        .content_type = "text/plain",
        .if_match_etag = current_etag,
    });
    legacy.deinit(alloc);

    const replacement = (try leases.provider().acquire("docs", "new-worker", 101, 10)).?;
    try std.testing.expect(replacement.fencing_token > active.fencing_token);
}

test "serverless upload identities reuse a fresh lease while cutover still rejects takeover" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var leases = try ObjectWorkLeaseStore.initWithClient(a, memory.client(), "test", "scope");
    defer leases.deinit();
    const provider = leases.provider();
    var held = (try work_lease.acquireHeld(provider, std.testing.io, "docs", "original", std.time.ns_per_hour)).?;
    var client = memory.client();
    var before = try client.getObject("test", "scope/docs/HEAD", .{});
    defer before.deinit(a);
    const guard = held.guard();
    for (0..16) |_| try std.testing.expectEqual(held.acquisition.fencing_token, (try guard.uploadFence("docs")).?.fencing_token);
    var after = try client.getObject("test", "scope/docs/HEAD", .{});
    defer after.deinit(a);
    try std.testing.expectEqualStrings(before.metadata.etag.?, after.metadata.etag.?);
    try std.testing.expectError(error.WorkLeaseNamespaceMismatch, guard.uploadFence("other"));
    _ = try guard.preparePublication("docs");
    var renewed = try client.getObject("test", "scope/docs/HEAD", .{});
    defer renewed.deinit(a);
    try std.testing.expect(!std.mem.eql(u8, after.metadata.etag.?, renewed.metadata.etag.?));
    const replacement = (try provider.acquire("docs", "replacement", held.acquisition.expires_at_unix_ns + 1, std.time.ns_per_hour)).?;
    try std.testing.expect(replacement.fencing_token > held.acquisition.fencing_token);
    // A token may still identify orphan uploads. It grants no cutover authority.
    _ = try guard.uploadFence("docs");
    try std.testing.expectError(error.WorkLeaseLost, guard.preparePublication("docs"));
    var progress_impl = try @import("../catalog/object_progress_store.zig").ObjectProgressStore.initWithClient(a, memory.client(), "test", "scope");
    var progress = progress_impl.progressStore();
    defer progress.deinit();
    try std.testing.expectError(error.WorkLeaseLost, progress.compareAndSwapHeadFenced("docs", null, 1, .{ .owner_id = held.owner_id, .fencing_token = held.acquisition.fencing_token }));
    held.released = true;
    try std.testing.expectError(error.WorkLeaseLost, guard.uploadFence("docs"));
}
