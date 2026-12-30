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

//! Fail-closed deletion of one instance's complete portable HA seed namespace.
//!
//! The operation is deliberately bound to a canonical controller request. The
//! runtime accepts only the exact instance boundary, either directly below the
//! bucket or below Colony's `orgs/<org-id>/` tenant scope. It relists until that
//! exact trailing-slash prefix is empty and never broadens or trims it. A
//! concurrent writer therefore makes cleanup retry or fail rather than leaving
//! a false-success receipt.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const Allocator = std.mem.Allocator;
const Sha256 = std.crypto.hash.sha2.Sha256;
const object_storage = @import("antfly_local_sources").storage_object_storage;
const seed_namespace_control = @import("seed_namespace_control.zig");
const validation = @import("validation.zig");

pub const request_version: u16 = 1;
pub const request_kind = "DeleteHASeedPrefix";

pub const Store = struct {
    client: *object_storage.ObjectStorage,
    bucket: []const u8,
    /// Must be the exact, trailing-slash object prefix from `Request.location`.
    prefix: []const u8,
};

/// Field order is the canonical wire order shared with the Colony controller.
/// `request_sha256` is present but blank while its digest is calculated.
pub const Request = struct {
    version: u16,
    kind: []const u8,
    operation_id: []const u8,
    retry_token: []const u8,
    instance_id: []const u8,
    topology_id: []const u8,
    topology_generation: u64,
    location: []const u8,
    prefix_sha256: []const u8,
    credentials_secret_name: []const u8,
    delete_all: bool,
    request_sha256: []const u8,
};

/// Field order is the canonical wire order shared with the Colony controller.
/// Secret selection and the request's `delete_all` assertion are intentionally
/// not repeated in the durable public receipt.
pub const Receipt = struct {
    version: u16,
    kind: []const u8,
    operation_id: []const u8,
    retry_token: []const u8,
    instance_id: []const u8,
    topology_id: []const u8,
    topology_generation: u64,
    location: []const u8,
    prefix_sha256: []const u8,
    request_sha256: []const u8,
    deleted_generations: usize,
    deleted_objects: usize,
    retained_objects: usize,
    prefix_empty: bool,
    complete: bool,
    completed_at: []const u8,
    receipt_sha256: []const u8,
};

pub const Options = struct {
    max_keys: u32 = 1000,
    max_quiescence_rounds: usize = 8,
    /// Production cleanup must prove that live objects, every historical copy
    /// and every soft-deleted copy are gone. Tests using an explicitly
    /// non-versioned backend may disable this requirement.
    require_version_purge: bool = true,
    /// The controller verified that no publication can still be running.
    writers_stopped: bool = false,
    /// Runs deletions concurrently; the allocator must allow it.
    io: ?std.Io = null,
    /// Deterministic clock seam for unit tests. Production callers leave null.
    completed_at_override: ?[]const u8 = null,
};

pub const Result = struct {
    receipt_json: []u8,
    deleted_generations: usize,
    deleted_objects: usize,

    pub fn deinit(self: *Result, alloc: Allocator) void {
        alloc.free(self.receipt_json);
        self.* = undefined;
    }
};

pub fn sha256HexAlloc(alloc: Allocator, bytes: []const u8) ![]u8 {
    var digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(bytes, &digest, .{});
    return try hexAlloc(alloc, &digest);
}

/// SHA-256 over the compact canonical request with `request_sha256` blank.
pub fn requestSha256Alloc(alloc: Allocator, request: Request) ![]u8 {
    var canonical = request;
    canonical.request_sha256 = "";
    const body = try std.json.Stringify.valueAlloc(alloc, canonical, .{});
    defer alloc.free(body);
    return try sha256HexAlloc(alloc, body);
}

/// SHA-256 over the compact canonical receipt with `receipt_sha256` blank.
pub fn receiptSha256Alloc(alloc: Allocator, receipt: Receipt) ![]u8 {
    var canonical = receipt;
    canonical.receipt_sha256 = "";
    const body = try std.json.Stringify.valueAlloc(alloc, canonical, .{});
    defer alloc.free(body);
    return try sha256HexAlloc(alloc, body);
}

pub fn deleteAll(alloc: Allocator, store: Store, request: Request, options: Options) !Result {
    try validateRequestAuthority(alloc, request);
    try validateStoreBinding(store, request);
    if (options.max_keys == 0 or options.max_quiescence_rounds == 0)
        return error.InvalidSeedPrefixCleanupLimits;

    var acquisition = try seed_namespace_control.acquireDelete(alloc, .{
        .client = store.client,
        .bucket = store.bucket,
        .prefix = store.prefix,
    }, .{
        .topology_id = request.topology_id,
        .topology_generation = request.topology_generation,
    }, request.request_sha256, options.writers_stopped);
    defer acquisition.deinit(alloc);
    switch (acquisition) {
        .complete => |receipt_json| {
            var parsed = record_reader.parseFromSlice(Receipt, alloc, receipt_json, .{ .ignore_unknown_fields = false }) catch
                return error.InvalidSeedPrefixCleanupReceipt;
            defer parsed.deinit();
            try validateReceipt(alloc, parsed.value, request);
            return .{
                .receipt_json = try alloc.dupe(u8, receipt_json),
                .deleted_generations = parsed.value.deleted_generations,
                .deleted_objects = parsed.value.deleted_objects,
            };
        },
        .lease => {},
    }

    var deleted_objects = std.StringHashMapUnmanaged(void).empty;
    defer deinitOwnedSet(alloc, &deleted_objects);
    var deleted_generations = std.StringHashMapUnmanaged(void).empty;
    defer deinitOwnedSet(alloc, &deleted_generations);

    const lease = &acquisition.lease;
    var progress = Progress{ .alloc = alloc, .store = store, .request = request, .lease = lease, .objects = &deleted_objects, .generations = &deleted_generations };
    object_storage.purge.prefix(alloc, store.client, store.bucket, store.prefix, .{
        .max_keys = options.max_keys,
        .max_rounds = options.max_quiescence_rounds,
        .names_only = !options.require_version_purge,
        .io = options.io,
        .retained_until_ms = lease.retained_until_ms,
    }, .{ .ptr = &progress, .on_copy = Progress.onCopy, .on_retention = Progress.onRetention }) catch |err| return switch (err) {
        error.PrefixNotQuiescent => error.SeedPrefixCleanupNotQuiescent,
        error.PrefixRetentionActive => error.SeedPrefixCleanupRetentionActive,
        error.PrefixPaginationStalled => error.SeedPrefixCleanupPaginationStalled,
        error.PrefixListingEscaped => error.SeedPrefixCleanupListEscapedPrefix,
        else => err,
    };

    const completed_at = if (options.completed_at_override) |value| blk: {
        if (!isRfc3339Nano(value)) return error.InvalidSeedPrefixCleanupCompletedAt;
        break :blk try alloc.dupe(u8, value);
    } else try nowRfc3339NanoAlloc(alloc);
    defer alloc.free(completed_at);

    var receipt = Receipt{
        .version = request.version,
        .kind = request.kind,
        .operation_id = request.operation_id,
        .retry_token = request.retry_token,
        .instance_id = request.instance_id,
        .topology_id = request.topology_id,
        .topology_generation = request.topology_generation,
        .location = request.location,
        .prefix_sha256 = request.prefix_sha256,
        .request_sha256 = request.request_sha256,
        .deleted_generations = deleted_generations.count(),
        .deleted_objects = deleted_objects.count(),
        .retained_objects = 0,
        .prefix_empty = true,
        .complete = true,
        .completed_at = completed_at,
        .receipt_sha256 = "",
    };
    const receipt_sha256 = try receiptSha256Alloc(alloc, receipt);
    defer alloc.free(receipt_sha256);
    receipt.receipt_sha256 = receipt_sha256;
    const receipt_json = try std.json.Stringify.valueAlloc(alloc, receipt, .{});
    errdefer alloc.free(receipt_json);
    try seed_namespace_control.finishDelete(alloc, .{
        .client = store.client,
        .bucket = store.bucket,
        .prefix = store.prefix,
    }, .{
        .topology_id = request.topology_id,
        .topology_generation = request.topology_generation,
    }, request.request_sha256, acquisition.lease, receipt_json);
    return .{
        .receipt_json = receipt_json,
        .deleted_generations = receipt.deleted_generations,
        .deleted_objects = receipt.deleted_objects,
    };
}

pub fn validateReceipt(alloc: Allocator, receipt: Receipt, request: Request) !void {
    if (receipt.version != request.version or !std.mem.eql(u8, receipt.kind, request.kind) or
        !std.mem.eql(u8, receipt.operation_id, request.operation_id) or
        !std.mem.eql(u8, receipt.retry_token, request.retry_token) or
        !std.mem.eql(u8, receipt.instance_id, request.instance_id) or
        !std.mem.eql(u8, receipt.topology_id, request.topology_id) or
        receipt.topology_generation != request.topology_generation or
        !std.mem.eql(u8, receipt.location, request.location) or
        !std.mem.eql(u8, receipt.prefix_sha256, request.prefix_sha256) or
        !std.mem.eql(u8, receipt.request_sha256, request.request_sha256))
    {
        return error.SeedPrefixCleanupReceiptAuthorityMismatch;
    }
    if (!receipt.complete or !receipt.prefix_empty or receipt.retained_objects != 0)
        return error.SeedPrefixCleanupReceiptIncomplete;
    if (!isRfc3339Nano(receipt.completed_at)) return error.InvalidSeedPrefixCleanupCompletedAt;
    if (!isLowerSha256(receipt.receipt_sha256)) return error.InvalidSeedPrefixCleanupReceiptDigest;
    const expected = try receiptSha256Alloc(alloc, receipt);
    defer alloc.free(expected);
    if (!std.mem.eql(u8, expected, receipt.receipt_sha256))
        return error.SeedPrefixCleanupReceiptDigestMismatch;
}

/// Validates the immutable controller authority before any remote object-store
/// handle is opened. This keeps malformed bucket/prefix input side-effect free.
pub fn validateRequestAuthority(alloc: Allocator, request: Request) !void {
    if (request.version != request_version or !std.mem.eql(u8, request.kind, request_kind))
        return error.InvalidSeedPrefixCleanupSchema;
    if (!validation.isIdentifier(request.operation_id) or !validation.isIdentifier(request.retry_token) or
        !validation.isIdentifier(request.instance_id) or !validation.isIdentifier(request.topology_id) or
        request.topology_generation == 0)
    {
        return error.InvalidSeedPrefixCleanupAuthority;
    }
    if (!request.delete_all) return error.SeedPrefixCleanupDeleteAllRequired;

    const location = parseLocation(request.location) orelse return error.InvalidSeedPrefixCleanupPrefix;
    // GCS and Azure jobs can authenticate through the pod's own identity.
    if (request.credentials_secret_name.len == 0) {
        if (location.provider == .s3) return error.InvalidSeedPrefixCleanupCredentialsSecret;
    } else if (!isDNS1123Subdomain(request.credentials_secret_name)) {
        return error.InvalidSeedPrefixCleanupCredentialsSecret;
    }
    const prefix = location.prefix;
    const instance_prefix = try std.fmt.allocPrint(alloc, "instances/{s}/ha-seeds/", .{request.instance_id});
    defer alloc.free(instance_prefix);
    if (!validInstanceScopedPrefix(prefix, instance_prefix)) {
        return error.InvalidSeedPrefixCleanupPrefix;
    }

    if (!isLowerSha256(request.prefix_sha256) or !isLowerSha256(request.request_sha256))
        return error.InvalidSeedPrefixCleanupDigest;
    const prefix_sha256 = try sha256HexAlloc(alloc, request.location);
    defer alloc.free(prefix_sha256);
    if (!std.mem.eql(u8, prefix_sha256, request.prefix_sha256))
        return error.SeedPrefixCleanupPrefixDigestMismatch;
    const request_sha256 = try requestSha256Alloc(alloc, request);
    defer alloc.free(request_sha256);
    if (!std.mem.eql(u8, request_sha256, request.request_sha256))
        return error.SeedPrefixCleanupRequestDigestMismatch;
}

fn validateStoreBinding(store: Store, request: Request) !void {
    const location = parseLocation(request.location) orelse return error.InvalidSeedPrefixCleanupPrefix;
    if (!std.mem.eql(u8, store.bucket, location.bucket) or !std.mem.eql(u8, store.prefix, location.prefix))
        return error.InvalidSeedPrefixCleanupPrefix;
}

const Location = struct {
    provider: enum { s3, gcs, azure },
    /// For Azure this includes the account authority, when the URI names one.
    bucket: []const u8,
    prefix: []const u8,
};

/// Splits a location without canonicalizing it. Only the documented schemes
/// are accepted, and only with a well-formed bucket.
fn parseLocation(uri: []const u8) ?Location {
    const schemes = .{ .{ "s3://", .s3 }, .{ "gs://", .gcs }, .{ "az://", .azure }, .{ "abfss://", .azure } };
    inline for (schemes) |scheme| if (std.mem.startsWith(u8, uri, scheme[0])) {
        const rest = uri[scheme[0].len..];
        const slash = std.mem.indexOfScalar(u8, rest, '/') orelse return null;
        const location: Location = .{ .provider = scheme[1], .bucket = rest[0..slash], .prefix = rest[slash + 1 ..] };
        const valid = switch (location.provider) {
            .s3 => isDottedBucket(location.bucket, 255, false),
            .gcs => isDottedBucket(location.bucket, 222, true),
            .azure => isAzureContainer(location.bucket, comptime std.mem.eql(u8, scheme[0], "abfss://")),
        };
        return if (valid) location else null;
    };
    return null;
}

/// Returns the already-validated, exact trailing-slash object prefix. The
/// destructive CLI uses this instead of a generic URI parser that deliberately
/// canonicalizes away trailing slashes for non-destructive callers.
pub fn exactObjectPrefix(request: Request) []const u8 {
    return parseLocation(request.location).?.prefix;
}

fn validInstanceScopedPrefix(prefix: []const u8, instance_prefix: []const u8) bool {
    if (std.mem.eql(u8, prefix, instance_prefix)) return true;
    const orgs = "orgs/";
    if (!std.mem.startsWith(u8, prefix, orgs) or !std.mem.endsWith(u8, prefix, instance_prefix))
        return false;
    const org_end = prefix.len - instance_prefix.len;
    if (org_end <= orgs.len or prefix[org_end - 1] != '/') return false;
    const org_id = prefix[orgs.len .. org_end - 1];
    return std.mem.indexOfScalar(u8, org_id, '/') == null and validation.isIdentifier(org_id);
}

/// Counts distinct copies and generations. A current object which becomes an
/// older version keeps its ID, so both deletions count once.
const Progress = struct {
    alloc: Allocator,
    store: Store,
    request: Request,
    lease: *seed_namespace_control.Lease,
    objects: *std.StringHashMapUnmanaged(void),
    generations: *std.StringHashMapUnmanaged(void),

    fn onCopy(raw: *anyopaque, copy: object_storage.StoredCopy) !void {
        const self: *Progress = @ptrCast(@alignCast(raw));
        const identity = try versionIdentityAlloc(self.alloc, copy.key, copy.id);
        defer self.alloc.free(identity);
        try rememberOwned(self.alloc, self.objects, identity);
        try rememberGeneration(self.alloc, self.generations, self.store.prefix, copy.key);
    }

    fn onRetention(raw: *anyopaque, until_ms: u64) !void {
        const self: *Progress = @ptrCast(@alignCast(raw));
        try seed_namespace_control.recordRetention(self.alloc, .{
            .client = self.store.client,
            .bucket = self.store.bucket,
            .prefix = self.store.prefix,
        }, .{
            .topology_id = self.request.topology_id,
            .topology_generation = self.request.topology_generation,
        }, self.request.request_sha256, self.lease, until_ms);
    }
};

fn rememberGeneration(alloc: Allocator, generations: *std.StringHashMapUnmanaged(void), prefix: []const u8, key: []const u8) !void {
    if (generationFromKey(prefix, key)) |generation| {
        if (!generations.contains(generation)) try rememberOwned(alloc, generations, generation);
    }
}

fn versionIdentityAlloc(alloc: Allocator, key: []const u8, version_id: []const u8) ![]u8 {
    const identity = try alloc.alloc(u8, key.len + 1 + version_id.len);
    @memcpy(identity[0..key.len], key);
    identity[key.len] = 0;
    @memcpy(identity[key.len + 1 ..], version_id);
    return identity;
}

fn generationFromKey(prefix: []const u8, key: []const u8) ?[]const u8 {
    if (!std.mem.startsWith(u8, key, prefix)) return null;
    const generation_root = "generations/";
    const relative = key[prefix.len..];
    if (!std.mem.startsWith(u8, relative, generation_root)) return null;
    const rest = relative[generation_root.len..];
    const slash = std.mem.indexOfScalar(u8, rest, '/') orelse return null;
    const generation = rest[0..slash];
    if (!validation.isIdentifier(generation)) return null;
    return generation;
}

fn rememberOwned(alloc: Allocator, set: *std.StringHashMapUnmanaged(void), value: []const u8) !void {
    const result = try set.getOrPut(alloc, value);
    if (result.found_existing) return;
    errdefer _ = set.remove(value);
    result.key_ptr.* = try alloc.dupe(u8, value);
}

fn deinitOwnedSet(alloc: Allocator, set: *std.StringHashMapUnmanaged(void)) void {
    var it = set.keyIterator();
    while (it.next()) |key| alloc.free(key.*);
    set.deinit(alloc);
}

fn isLowerSha256(value: []const u8) bool {
    if (value.len != Sha256.digest_length * 2) return false;
    for (value) |byte| {
        if ((byte < '0' or byte > '9') and (byte < 'a' or byte > 'f')) return false;
    }
    return true;
}

fn isDottedBucket(value: []const u8, max_len: usize, allow_underscore: bool) bool {
    if (value.len < 3 or value.len > max_len) return false;
    if (!isLowerAlphaNumeric(value[0]) or !isLowerAlphaNumeric(value[value.len - 1])) return false;
    var previous_dot = false;
    for (value) |byte| {
        if (!isLowerAlphaNumeric(byte) and byte != '-' and byte != '.' and !(allow_underscore and byte == '_')) return false;
        if (byte == '.' and previous_dot) return false;
        previous_dot = byte == '.';
    }
    return true;
}

/// `az://` takes its account from the environment. `abfss://` names it, and
/// the storage client checks that host against the ones Azure serves.
fn isAzureContainer(value: []const u8, requires_account: bool) bool {
    const at = std.mem.indexOfScalar(u8, value, '@');
    if ((at != null) != requires_account) return false;
    const container = value[0 .. at orelse value.len];
    if (container.len != 0 and container[0] == '$') return false;
    object_storage.Azure.validateContainer(container) catch return false;
    return if (at) |index| isDNS1123Subdomain(value[index + 1 ..]) else true;
}

fn isDNS1123Subdomain(value: []const u8) bool {
    if (value.len == 0 or value.len > 253) return false;
    var labels = std.mem.splitScalar(u8, value, '.');
    while (labels.next()) |label| {
        if (label.len == 0 or label.len > 63) return false;
        if (!isLowerAlphaNumeric(label[0]) or !isLowerAlphaNumeric(label[label.len - 1])) return false;
        for (label) |byte| if (!isLowerAlphaNumeric(byte) and byte != '-') return false;
    }
    return true;
}

fn isLowerAlphaNumeric(byte: u8) bool {
    return (byte >= 'a' and byte <= 'z') or (byte >= '0' and byte <= '9');
}

fn isRfc3339Nano(value: []const u8) bool {
    if (value.len < 20 or value.len > 30 or value[value.len - 1] != 'Z') return false;
    if (value[4] != '-' or value[7] != '-' or value[10] != 'T' or
        value[13] != ':' or value[16] != ':') return false;
    for (value[0..19], 0..) |byte, index| switch (index) {
        4, 7, 10, 13, 16 => {},
        else => if (byte < '0' or byte > '9') return false,
    };
    if (value.len > 20) {
        if (value[19] != '.') return false;
        for (value[20 .. value.len - 1]) |byte| if (byte < '0' or byte > '9') return false;
    }
    return true;
}

fn nowRfc3339NanoAlloc(alloc: Allocator) ![]u8 {
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const raw = std.Io.Clock.real.now(io_impl.io()).nanoseconds;
    if (raw < 0 or raw > std.math.maxInt(u64)) return error.InvalidSeedPrefixCleanupClock;
    const ns: u64 = @intCast(raw);
    const epoch_seconds = std.time.epoch.EpochSeconds{ .secs = ns / std.time.ns_per_s };
    const year_day = epoch_seconds.getEpochDay().calculateYearDay();
    const month_day = year_day.calculateMonthDay();
    const day_seconds = epoch_seconds.getDaySeconds();
    return try std.fmt.allocPrint(alloc, "{d:0>4}-{d:0>2}-{d:0>2}T{d:0>2}:{d:0>2}:{d:0>2}.{d:0>9}Z", .{
        year_day.year,
        month_day.month.numeric(),
        month_day.day_index + 1,
        day_seconds.getHoursIntoDay(),
        day_seconds.getMinutesIntoHour(),
        day_seconds.getSecondsIntoMinute(),
        ns % std.time.ns_per_s,
    });
}

fn hexAlloc(alloc: Allocator, bytes: []const u8) ![]u8 {
    const out = try alloc.alloc(u8, bytes.len * 2);
    const alphabet = "0123456789abcdef";
    for (bytes, 0..) |byte, index| {
        out[index * 2] = alphabet[byte >> 4];
        out[index * 2 + 1] = alphabet[byte & 0x0f];
    }
    return out;
}
