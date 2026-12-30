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

//! Schema-independent immutable plans only: authorization, catalog resolution,
//! parameter values and bound plans MUST remain request-local. The allocator
//! must support concurrent calls; the owner and allocator outlive all leases.
//! Shutdown drains acquisitions/leases before deinit. All mutex operations use
//! std.Io; callers must use compatible Io executors for this shared mutex.
const std = @import("std");
const compiler = @import("antfly_local_sources").sql_compiler;
const Budget = @import("antfly_local_sources").sql_memory_budget;
const Digest = [32]u8;

pub const Config = struct {
    max_entries: usize = 256,
    max_bytes: usize = 32 << 20,
    max_compile_bytes: usize = 4 << 20,
    max_concurrent_compiles: usize = 4,
    compiler_limits: compiler.Limits = .{},
    /// Before catalog binding an ordinary query can target a managed table.
    /// Controllers with a managed grant issuer keep values out of shared ASTs.
    managed_literals: bool = false,
};
pub const Key = struct {
    statement: []const u8,
    /// An explicit managed operation can strengthen the cache default. This
    /// bit affects retention only and never partitions parameter-only plans.
    managed_literals: bool = false,
    principal: []const u8 = "",
    database: []const u8 = "",
    namespace: []const u8 = "",
};
pub const Stats = struct {
    hits: u64 = 0,
    misses: u64 = 0,
    /// Private compilations are charged like a miss but never published.
    bypasses: u64 = 0,
    evictions: u64 = 0,
    race_hits: u64 = 0,
    busy: u64 = 0,
    entries: usize = 0,
    compiling: usize = 0,
    leases: usize = 0,
    /// Includes fixed hash buckets, live entries, and full in-flight reservations.
    bytes: usize = 0,
};
const Entry = struct {
    digest: Digest,
    budget: Budget,
    reusable: bool,
    compiled: compiler.Compiled = undefined,
    refs: usize = 0,
    bucket_next: ?*Entry = null,
    prev: ?*Entry = null,
    next: ?*Entry = null,
};
pub const Lease = struct {
    cache: *Cache,
    entry: *Entry,

    pub fn compiled(self: *const Lease) *const compiler.Compiled {
        return &self.entry.compiled;
    }

    /// Also governs resources that would persist a copy of the input SQL.
    pub fn reusable(self: *const Lease) bool {
        return self.entry.reusable;
    }

    pub fn requireDurable(self: *const Lease) !void {
        if (!self.reusable()) return error.UnsupportedSqlExecution;
    }

    /// Move-only lease; release exactly once, even on cancellation/error.
    pub fn release(self: *Lease, io: std.Io) void {
        const cache = self.cache;
        cache.mutex.lockUncancelable(io);
        defer cache.mutex.unlock(io);
        std.debug.assert(self.entry.refs != 0);
        if (!self.entry.reusable) {
            std.debug.assert(self.entry.refs == 1);
            const cost = @sizeOf(Entry) + self.entry.budget.live;
            // Hold the lease and its admission until erasure completes.
            cache.mutex.unlock(io);
            cache.destroy(self.entry);
            cache.mutex.lockUncancelable(io);
            cache.counters.bytes -= cost;
            cache.counters.entries -= 1;
            cache.counters.leases -= 1;
            self.* = undefined;
            return;
        }
        self.entry.refs -= 1;
        cache.counters.leases -= 1;
        if (self.entry.refs == 0) cache.appendIdle(self.entry);
        self.* = undefined;
    }
};

pub const Cache = struct {
    allocator: std.mem.Allocator,
    config: Config,
    mutex: std.Io.Mutex = .init,
    buckets: []?*Entry = &.{},
    oldest: ?*Entry = null,
    newest: ?*Entry = null,
    counters: Stats = .{},
    initialized: bool = false,

    /// Lazy allocation permits embedding in an infallible server constructor.
    /// Keep the Cache address stable after its first acquisition.
    pub fn init(allocator: std.mem.Allocator, config: Config) Cache {
        return .{ .allocator = allocator, .config = config };
    }

    pub fn stats(self: *Cache, io: std.Io) Stats {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        return self.counters;
    }

    pub fn deinit(self: *Cache, io: std.Io) void {
        if (!self.initialized) {
            self.* = undefined;
            return;
        }
        self.mutex.lockUncancelable(io);
        std.debug.assert(self.counters.leases == 0 and self.counters.compiling == 0);
        while (self.oldest) |entry| {
            self.removeIdle(entry);
            self.destroy(entry);
        }
        self.allocator.free(self.buckets);
        self.mutex.unlock(io);
        self.* = undefined;
    }

    pub fn acquire(self: *Cache, io: std.Io, key: Key, diagnostic: *compiler.Diagnostic) !Lease {
        return self.acquireControlled(io, key, diagnostic, null);
    }

    pub fn acquireControlled(self: *Cache, io: std.Io, key: Key, diagnostic: *compiler.Diagnostic, control: ?compiler.WorkControl) !Lease {
        diagnostic.* = .{};
        try io.checkCancel();
        // Reject before hashing arbitrary request bytes or touching cache state.
        if (key.statement.len > self.config.compiler_limits.max_bytes) {
            diagnostic.message = "SQL statement byte budget exceeded";
            return error.SqlLimitExceeded;
        }
        if (key.principal.len > 4096 or key.database.len > 4096 or key.namespace.len > 4096)
            return error.SqlLimitExceeded;
        // Check before either cache lookup. The same SQL bytes can occur as
        // a standalone statement and within a managed operation. Bypasses
        // never observe or publish another request's reusable syntax.
        const retain = !try privateLiterals(key.statement, self.config.managed_literals or key.managed_literals, control);
        var digest: Digest = if (retain) try hash(key, control) else @splat(0);
        defer std.crypto.secureZero(u8, &digest);
        if (control) |c| try c.checkpoint(c.ptr);
        try self.mutex.lock(io);
        var locked = true;
        defer if (locked) self.mutex.unlock(io);
        try self.ensureBuckets();
        const reservation = self.config.max_compile_bytes + @sizeOf(Entry);
        while (true) {
            if (if (retain) self.find(digest) else null) |entry| {
                self.counters.hits +%= 1;
                var result = self.lease(entry);
                self.mutex.unlock(io);
                locked = false;
                errdefer result.release(io);
                if (control) |c| try c.checkpoint(c.ptr);
                return result;
            }
            if (self.counters.compiling >= self.config.max_concurrent_compiles) return self.busy();
            if (self.counters.entries + self.counters.compiling < self.config.max_entries and
                reservation <= self.config.max_bytes - self.counters.bytes) break;
            const victim = self.oldest orelse return self.busy();
            self.removeIdle(victim);
            self.removeBucket(victim);
            const reclaimed = @sizeOf(Entry) + victim.budget.live;
            // Keep bytes/entry charged while freeing outside the mutex. Another
            // miss cannot reserve memory that has not actually been released.
            self.mutex.unlock(io);
            self.destroy(victim);
            self.mutex.lockUncancelable(io);
            self.counters.entries -= 1;
            self.counters.bytes -= reclaimed;
            self.counters.evictions +%= 1;
        }
        self.counters.misses +%= 1;
        self.counters.compiling += 1;
        self.counters.bytes += reservation;
        self.mutex.unlock(io);
        locked = false;
        // Cleanup is uncancelable: every admission reservation is reclaimed.
        var reserved = true;
        defer if (reserved) {
            self.mutex.lockUncancelable(io);
            self.counters.compiling -= 1;
            self.counters.bytes -= reservation;
            self.mutex.unlock(io);
        };
        const entry = try self.allocator.create(Entry);
        errdefer self.freeEntry(entry);
        entry.* = .{
            .digest = if (retain) digest else @splat(0),
            .reusable = retain,
            .budget = .{ .backing = self.allocator, .limit = self.config.max_compile_bytes, .erase_on_free = !retain },
        };
        entry.compiled = compiler.compileDiagnosticControlled(entry.budget.allocator(), key.statement, self.config.compiler_limits, diagnostic, control) catch |err| {
            if (err == error.OutOfMemory and entry.budget.exhausted) {
                diagnostic.message = "SQL compilation memory budget exceeded";
                return error.SqlLimitExceeded;
            }
            return err;
        };
        errdefer entry.compiled.deinit();
        try io.checkCancel();
        if (control) |c| try c.checkpoint(c.ptr);
        try self.mutex.lock(io);
        locked = true;
        if (if (retain) self.find(digest) else null) |winner| {
            const result = self.lease(winner);
            self.counters.race_hits +%= 1;
            // Free losing compiled data without holding the publication mutex.
            self.mutex.unlock(io);
            locked = false;
            self.destroy(entry);
            return result;
        }
        self.counters.compiling -= 1;
        self.counters.entries += 1;
        self.counters.bytes -= reservation - (@sizeOf(Entry) + entry.budget.live);
        reserved = false;
        if (retain) {
            const bucket_index = self.bucket(digest);
            entry.bucket_next = self.buckets[bucket_index];
            self.buckets[bucket_index] = entry;
        } else {
            self.counters.bypasses +%= 1;
        }
        // New entries are not on the idle list until their first release.
        entry.refs = 1;
        self.counters.leases += 1;
        return .{ .cache = self, .entry = entry };
    }

    fn ensureBuckets(self: *Cache) !void {
        if (self.buckets.len != 0) return;
        if (self.config.max_entries == 0 or self.config.max_entries > 65536 or
            self.config.max_compile_bytes == 0 or self.config.max_concurrent_compiles == 0)
            return error.InvalidSqlPlanCacheConfig;
        const count = std.math.ceilPowerOfTwoAssert(usize, self.config.max_entries * 2);
        const metadata = count * @sizeOf(?*Entry);
        if (metadata >= self.config.max_bytes or self.config.max_compile_bytes > self.config.max_bytes - metadata or
            @sizeOf(Entry) > self.config.max_bytes - metadata - self.config.max_compile_bytes)
            return error.InvalidSqlPlanCacheConfig;
        self.buckets = try self.allocator.alloc(?*Entry, count);
        @memset(self.buckets, null);
        self.counters.bytes = metadata;
        self.initialized = true;
    }
    fn busy(self: *Cache) error{SqlPlanCacheBusy} {
        self.counters.busy +%= 1;
        return error.SqlPlanCacheBusy;
    }
    fn bucket(self: *Cache, digest: Digest) usize {
        return @as(usize, @truncate(std.mem.readInt(u64, digest[0..8], .little))) & (self.buckets.len - 1);
    }
    fn find(self: *Cache, digest: Digest) ?*Entry {
        var cursor = self.buckets[self.bucket(digest)];
        while (cursor) |entry| : (cursor = entry.bucket_next) {
            if (std.mem.eql(u8, &entry.digest, &digest)) return entry;
        }
        return null;
    }
    fn removeBucket(self: *Cache, entry: *Entry) void {
        var cursor = &self.buckets[self.bucket(entry.digest)];
        while (cursor.*.? != entry) cursor = &cursor.*.?.bucket_next;
        cursor.* = entry.bucket_next;
    }
    fn lease(self: *Cache, entry: *Entry) Lease {
        if (entry.refs == 0) self.removeIdle(entry);
        entry.refs += 1;
        self.counters.leases += 1;
        return .{ .cache = self, .entry = entry };
    }
    fn appendIdle(self: *Cache, entry: *Entry) void {
        entry.prev = self.newest;
        entry.next = null;
        if (self.newest) |previous| previous.next = entry else self.oldest = entry;
        self.newest = entry;
    }
    fn removeIdle(self: *Cache, entry: *Entry) void {
        if (entry.prev) |previous| previous.next = entry.next else self.oldest = entry.next;
        if (entry.next) |next| next.prev = entry.prev else self.newest = entry.prev;
        entry.prev = null;
        entry.next = null;
    }
    fn destroy(self: *Cache, entry: *Entry) void {
        entry.compiled.deinit();
        self.freeEntry(entry);
    }
    fn freeEntry(self: *Cache, entry: *Entry) void {
        std.debug.assert(entry.budget.live == 0);
        if (!entry.reusable) std.crypto.secureZero(u8, std.mem.asBytes(entry));
        self.allocator.destroy(entry);
    }
};

// Conservatively classify the whole source, including nested routine bodies,
// quoted or qualified function names and literals supplied by subqueries.
// A name in a comment can only disable retention. Parsing and binding remain
// the compiler's job. This allocation-free pass also checks cancellation.
fn privateLiterals(sql: []const u8, managed: bool, control: ?compiler.WorkControl) !bool {
    var sensitive = managed;
    var literal = false;
    var start: usize = 0;
    for (sql, 0..) |byte, i| {
        if (i != 0 and i % 16384 == 0) if (control) |c| try c.checkpoint(c.ptr);
        if (std.ascii.isAlphanumeric(byte) or byte == '_') {
            // A number in an identifier or a positional parameter isn't an
            // inline value. A standalone number may be cast to a passphrase.
            if (i == start and std.ascii.isDigit(byte) and (i == 0 or sql[i - 1] != '$')) literal = true;
        } else {
            if (managed and i > start and booleanLiteral(sql[start..i])) return true;
            if (!sensitive and i > start) sensitive = sensitiveWord(sql[start..i]);
            // Covers standard, escaped, bytea, $$ and tagged dollar strings.
            if (byte == '\'' or (byte == '$' and (i + 1 == sql.len or !std.ascii.isDigit(sql[i + 1])))) literal = true;
            start = i + 1;
        }
        if (sensitive and literal) return true;
    }
    return (managed and booleanLiteral(sql[start..])) or (literal and sensitiveWord(sql[start..]));
}

fn booleanLiteral(word: []const u8) bool {
    return std.ascii.eqlIgnoreCase(word, "true") or std.ascii.eqlIgnoreCase(word, "false");
}

fn sensitiveWord(word: []const u8) bool {
    if (std.ascii.startsWithIgnoreCase(word, "pgp_")) return true;
    for ([_][]const u8{
        "encrypt", "decrypt", "encrypt_iv", "decrypt_iv", "crypt",  "gen_salt",
        "hmac",    "digest",  "md5",        "sha224",     "sha256", "sha384",
        "sha512",  "armor",   "dearmor",    "password",
    }) |name| if (std.ascii.eqlIgnoreCase(word, name)) return true;
    return false;
}

fn hash(key: Key, control: ?compiler.WorkControl) !Digest {
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    defer std.crypto.secureZero(u8, std.mem.asBytes(&hasher));
    for ([_][]const u8{ "antfly.sql.compiled-plan.v1", key.principal, key.database, key.namespace, key.statement }) |field| {
        var length: [8]u8 = undefined;
        std.mem.writeInt(u64, &length, field.len, .little);
        hasher.update(&length);
        var rest = field;
        if (control) |c| while (rest.len > 16 * 1024) {
            hasher.update(rest[0 .. 16 * 1024]);
            rest = rest[16 * 1024 ..];
            try c.checkpoint(c.ptr);
        };
        hasher.update(rest);
    }
    return hasher.finalResult();
}

test "SQL plan cache keeps inline crypto inputs private while reusing parameterized plans" {
    const io = std.testing.io;
    var cache = Cache.init(std.testing.allocator, .{ .max_entries = 3 });
    defer cache.deinit(io);
    var diagnostic: compiler.Diagnostic = .{};
    const parameterized: Key = .{ .statement = "SELECT pgp_sym_encrypt($1::text,$2::text)", .principal = "reader", .database = "books" };
    var pinned = try cache.acquire(io, parameterized, &diagnostic);
    defer pinned.release(io);
    try std.testing.expect(pinned.reusable());
    try pinned.requireDurable();
    const baseline = cache.stats(io);
    const cases = [_][]const u8{
        "SELECT pgp_sym_encrypt($1::text, 'inline-passphrase')",
        "SELECT PGP_SYM_DECRYPT($1::bytea, $tag$inline-passphrase$tag$)",
        "SELECT hmac('inline-data', $1::text, 'sha256')",
        "SELECT crypt($1, 'inline-salt')",
    };
    for (cases) |statement| {
        const key: Key = .{ .statement = statement };
        {
            var first = try cache.acquire(io, key, &diagnostic);
            defer first.release(io);
            var second = try cache.acquire(io, key, &diagnostic);
            defer second.release(io);
            try std.testing.expect(!first.reusable() and !second.reusable());
            try std.testing.expectError(error.UnsupportedSqlExecution, first.requireDurable());
            try std.testing.expect(first.compiled() != second.compiled());
            try std.testing.expect(cache.find(try hash(key, null)) == null);
            try std.testing.expectEqual(@as(usize, 3), cache.stats(io).leases);
            try std.testing.expectError(error.SqlPlanCacheBusy, cache.acquire(io, key, &diagnostic));
        }
        const after = cache.stats(io);
        try std.testing.expectEqual(baseline.bytes, after.bytes);
        try std.testing.expectEqual(baseline.entries, after.entries);
        try std.testing.expectEqual(baseline.leases, after.leases);
    }
    var hit = try cache.acquire(io, parameterized, &diagnostic);
    defer hit.release(io);
    try std.testing.expect(hit.compiled() == pinned.compiled());
    try std.testing.expectEqual(@as(u64, 2 * cases.len), cache.stats(io).bypasses);
    try std.testing.expectEqual(@as(u64, 1), cache.stats(io).hits);
    for ([_][]const u8{
        "SELECT public.\"encrypt_iv\" /* gap */ (payload, E'inline-key', iv, mode)",
        "SELECT pgp_sym_encrypt(body, 1234::text) FROM t",
        "CREATE FUNCTION f() RETURNS text LANGUAGE sql AS $$SELECT crypt('p', 's')$$",
        "WITH k AS (SELECT 'key') SELECT hmac(body, k, algorithm) FROM t",
    }) |sql| try std.testing.expect(try privateLiterals(sql, false, null));
    for ([_][]const u8{
        "SELECT hmac($1, $2, $3)",
        "SELECT sha256(data) FROM encrypted_records",
        "SELECT 'ordinary' FROM encrypted_records",
    }) |sql| try std.testing.expect(!try privateLiterals(sql, false, null));
}

test "SQL plan cache managed literals bypass a preexisting entry and parameters stay reusable" {
    const t = std.testing;
    const io = t.io;
    var cache = Cache.init(t.allocator, .{});
    defer cache.deinit(io);
    var diagnostic: compiler.Diagnostic = .{};
    const statement = "UPDATE reports SET notes = 'private' WHERE id=$1";
    var ordinary = try cache.acquire(io, .{ .statement = statement }, &diagnostic);
    defer ordinary.release(io);
    try t.expect(ordinary.reusable());
    const baseline = cache.stats(io);
    {
        var private = try cache.acquire(io, .{ .statement = statement, .managed_literals = true }, &diagnostic);
        defer private.release(io);
        try t.expect(private.compiled() != ordinary.compiled());
        try t.expectError(error.UnsupportedSqlExecution, private.requireDurable());
        try t.expect(private.entry.budget.erase_on_free);
    }
    try t.expectEqual(baseline.bytes, cache.stats(io).bytes);
    try t.expectEqual(baseline.hits, cache.stats(io).hits);
    var managed = Cache.init(t.allocator, .{ .managed_literals = true });
    defer managed.deinit(io);
    for ([_][]const u8{
        statement,
        "SELECT id FROM reports WHERE notes = $$private$$",
        "SELECT id FROM reports WHERE visits = -123",
        "SELECT id FROM reports WHERE flag = TRUE",
    }) |sql| {
        var private = try managed.acquire(io, .{ .statement = sql }, &diagnostic);
        defer private.release(io);
        try t.expect(!private.reusable());
        try t.expect(managed.find(try hash(.{ .statement = sql }, null)) == null);
    }
    try t.expectEqual(0, managed.stats(io).entries);
    const key: Key = .{ .statement = "SELECT col42 FROM reports WHERE notes=$1 AND id=$2" };
    var first = try managed.acquire(io, key, &diagnostic);
    defer first.release(io);
    var second = try managed.acquire(io, key, &diagnostic);
    defer second.release(io);
    try t.expect(first.reusable() and first.compiled() == second.compiled());
}

test "SQL plan cache erases private compiler storage on success and failed parsing" {
    const Audit = struct {
        released: usize = 0,
        erased: bool = true,
        fn alloc(_: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
            return std.testing.allocator.rawAlloc(len, alignment, ra);
        }
        fn free(raw: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, ra: usize) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            // Exclude the single entry header and two hash buckets. Both
            // compiler arenas (token scratch and AST) must release wiped.
            if (bytes.len != @sizeOf(Entry) and bytes.len != 2 * @sizeOf(?*Entry)) {
                self.erased = self.erased and std.mem.allEqual(u8, bytes, 0);
                self.released += 1;
            }
            std.testing.allocator.rawFree(bytes, alignment, ra);
        }
        fn allocator(self: *@This()) std.mem.Allocator {
            return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = std.mem.Allocator.noResize, .remap = std.mem.Allocator.noRemap, .free = free } };
        }
    };
    const io = std.testing.io;
    var audit: Audit = .{};
    var cache = Cache.init(audit.allocator(), .{ .max_entries = 1 });
    defer cache.deinit(io);
    var diagnostic: compiler.Diagnostic = .{};
    var plan = try cache.acquire(io, .{ .statement = "SELECT pgp_sym_encrypt('message','inline-key')" }, &diagnostic);
    plan.release(io);
    var managed = try cache.acquire(io, .{ .statement = "SELECT id FROM reports WHERE notes = 'private'", .managed_literals = true }, &diagnostic);
    managed.release(io);
    const released = audit.released;
    try std.testing.expect(released > 0);
    if (cache.acquire(io, .{ .statement = "SELECT pgp_sym_encrypt('message','unterminated" }, &diagnostic)) |unexpected| {
        var item = unexpected;
        item.release(io);
        return error.TestUnexpectedResult;
    } else |_| {}
    try std.testing.expect(audit.released > released);
    try std.testing.expect(audit.erased);
    try std.testing.expectEqual(@as(usize, 0), cache.stats(io).entries);
    try std.testing.expectEqual(@as(usize, 0), cache.stats(io).compiling);
}

test "SQL plan cache private compiler allocation faults refund every reservation" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, struct {
        fn check(a: std.mem.Allocator) !void {
            var cache = Cache.init(a, .{});
            defer cache.deinit(std.testing.io);
            var diagnostic: compiler.Diagnostic = .{};
            var lease = try cache.acquire(std.testing.io, .{ .statement = "SELECT pgp_sym_decrypt($1::bytea, 'inline-key')" }, &diagnostic);
            lease.release(std.testing.io);
        }
    }.check, .{});
}

test "SQL plan cache leases survive churn, scope partitions and idle LRU is bounded" {
    const io = std.testing.io;
    var cache = Cache.init(std.testing.allocator, .{ .max_entries = 2 });
    defer cache.deinit(io);
    var diagnostic: compiler.Diagnostic = .{};
    const key: Key = .{ .statement = "SELECT _id FROM t WHERE _id=$1", .principal = "alice" };
    var pinned = try cache.acquire(io, key, &diagnostic);
    const identity = pinned.compiled();
    var same = try cache.acquire(io, key, &diagnostic);
    try std.testing.expect(identity == same.compiled());
    same.release(io);
    var other = try cache.acquire(io, .{ .statement = key.statement, .principal = "bob" }, &diagnostic);
    try std.testing.expect(other.compiled() != identity);
    try std.testing.expectError(error.SqlPlanCacheBusy, cache.acquire(io, .{ .statement = "SELECT * FROM u" }, &diagnostic));
    other.release(io);
    var replacement = try cache.acquire(io, .{ .statement = "SELECT * FROM u" }, &diagnostic);
    replacement.release(io);
    try std.testing.expectEqual(@as(u32, 1), pinned.compiled().parameter_count);
    pinned.release(io);
    const stats = cache.stats(io);
    try std.testing.expectEqual(@as(usize, 2), stats.entries);
    try std.testing.expectEqual(@as(u64, 1), stats.evictions);
    try std.testing.expect(stats.bytes <= cache.config.max_bytes);
    try std.testing.expectEqual(@as(usize, 0), stats.leases);
}

test "SQL plan cache owns callable bodies after request storage and lexer scratch are released" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var cache = Cache.init(a, .{});
    defer cache.deinit(io);
    const cases = [_]struct { statement: []const u8, body: []const u8 }{
        .{ .statement = "CREATE OR REPLACE FUNCTION f() RETURNS text LANGUAGE sql AS $$SELECT 'owned'$$", .body = "SELECT 'owned'" },
        .{ .statement = "CREATE FUNCTION quoted() RETURNS text LANGUAGE sql AS 'SELECT ''quoted Ω'''", .body = "SELECT 'quoted Ω'" },
        .{ .statement = "CREATE PROCEDURE p() LANGUAGE plpgsql AS $$BEGIN RAISE NOTICE 'owned'; END$$", .body = "BEGIN RAISE NOTICE 'owned'; END" },
    };
    var diagnostic: compiler.Diagnostic = .{};
    for (cases) |entry| {
        const request = try a.dupe(u8, entry.statement);
        defer a.free(request);
        {
            var lease = try cache.acquire(io, .{ .statement = request }, &diagnostic);
            defer lease.release(io);
            // HTTP releases request storage while immutable cached plans survive.
            @memset(request, 'x');
            try std.testing.expectEqualStrings(entry.body, lease.compiled().statement.catalog_ddl.routine.?.body orelse return error.TestUnexpectedResult);
        }
        var hit = try cache.acquire(io, .{ .statement = entry.statement }, &diagnostic);
        defer hit.release(io);
        try std.testing.expectEqualStrings(entry.body, hit.compiled().statement.catalog_ddl.routine.?.body orelse return error.TestUnexpectedResult);
        var arena: std.heap.ArenaAllocator = .init(a);
        defer arena.deinit();
        const native = @import("antfly_local_sources").sql_catalog.routines;
        const ddl = hit.compiled().statement.catalog_ddl;
        const definition = try native.definition(arena.allocator(), ddl.routine.?, .auth_disabled);
        try native.validateBody(arena.allocator(), .{ .kind = if (ddl.kind == .procedure) .procedure else .function, .id = 1, .generation = 1, .definition = definition });
    }
    try std.testing.expectEqual(@as(u64, cases.len), cache.stats(io).hits);
}

test "SQL plan cache callable body ownership releases partial allocations" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, struct {
        fn check(a: std.mem.Allocator) !void {
            var cache = Cache.init(a, .{});
            defer cache.deinit(std.testing.io);
            var diagnostic: compiler.Diagnostic = .{};
            var lease = try cache.acquire(std.testing.io, .{ .statement = "CREATE FUNCTION f() RETURNS text LANGUAGE sql AS 'SELECT ''owned'''" }, &diagnostic);
            lease.release(std.testing.io);
        }
    }.check, .{});
}

test "SQL plan cache failures preserve diagnostics and reclaim all admission" {
    const io = std.testing.io;
    var cache = Cache.init(std.testing.allocator, .{ .max_compile_bytes = 128 });
    defer cache.deinit(io);
    var diagnostic: compiler.Diagnostic = .{};
    try std.testing.expectError(error.SqlLimitExceeded, cache.acquire(io, .{ .statement = "SELECT * FROM t" }, &diagnostic));
    try std.testing.expectEqualStrings("SQL compilation memory budget exceeded", diagnostic.message);
    try std.testing.expectEqual(@as(usize, 0), cache.stats(io).compiling);
    var normal = Cache.init(std.testing.allocator, .{});
    defer normal.deinit(io);
    try std.testing.expectError(error.UnsupportedSqlShape, normal.acquire(io, .{ .statement = "SELECT id name extra FROM t" }, &diagnostic));
    try std.testing.expect(diagnostic.start > 0);
    try std.testing.expectEqual(@as(usize, 0), normal.stats(io).entries);
    try std.testing.expectEqual(@as(usize, 0), normal.stats(io).compiling);
}

test "SQL plan cache retains row-lock write admission across cache hits and allocation failures" {
    const Fixture = struct {
        fn run(a: std.mem.Allocator) !void {
            const io = std.testing.io;
            var cache = Cache.init(a, .{});
            defer cache.deinit(io);
            const statements = [_][]const u8{
                "SELECT * FROM t FOR UPDATE",
                "SELECT * FROM t FOR NO KEY UPDATE NOWAIT",
                "SELECT * FROM t FOR SHARE",
                "SELECT * FROM t FOR KEY SHARE SKIP LOCKED",
            };
            var diagnostic: compiler.Diagnostic = .{};
            for (statements) |statement| {
                var original = try cache.acquire(io, .{ .statement = statement }, &diagnostic);
                defer original.release(io);
                var hit = try cache.acquire(io, .{ .statement = statement }, &diagnostic);
                defer hit.release(io);
                try std.testing.expect(original.compiled() == hit.compiled());
                try std.testing.expect(hit.compiled().uses_row_locks);
                try std.testing.expect(hit.compiled().requiresWriteAdmission());
            }
            try std.testing.expectEqual(@as(u64, statements.len), cache.stats(io).hits);
            try std.testing.expectEqual(@as(usize, 0), cache.stats(io).leases);
            try std.testing.expectEqual(@as(usize, 0), cache.stats(io).compiling);
        }
    };
    try Fixture.run(std.testing.allocator);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "SQL plan cache bounds actual live allocation through byte-driven eviction" {
    // Compiler arena growth varies with optimization and Zig's layouts. Measure
    // one representative plan, then constrain the cache to fewer plans than its
    // entry limit rather than assuming that compilation fits in 4 KiB.
    var compile_budget: Budget = .{ .backing = std.testing.allocator, .limit = 1024 * 1024 };
    var probe = try compiler.compile(compile_budget.allocator(), "SELECT _id,name,age FROM t WHERE age>29", .{});
    const retained_bytes = compile_budget.live;
    // Leave room for arena growth when its backing allocator is another
    // admission budget rather than the testing allocator used by this probe.
    const compile_bytes = 2 * std.math.ceilPowerOfTwoAssert(usize, compile_budget.peak);
    probe.deinit();
    try std.testing.expectEqual(@as(usize, 0), compile_budget.live);
    const cache_bytes = compile_bytes + @sizeOf(Entry) + 2 * (retained_bytes + @sizeOf(Entry)) + 16 * @sizeOf(?*Entry);
    var backing: Budget = .{ .backing = std.testing.allocator, .limit = cache_bytes };
    var cache = Cache.init(backing.allocator(), .{ .max_entries = 8, .max_bytes = cache_bytes, .max_compile_bytes = compile_bytes });
    defer cache.deinit(std.testing.io);
    var diagnostic: compiler.Diagnostic = .{};
    for (0..30) |i| {
        var buffer: [128]u8 = undefined;
        const statement = try std.fmt.bufPrint(&buffer, "SELECT _id,name,age FROM t WHERE age>{d}", .{i});
        var lease = try cache.acquire(std.testing.io, .{ .statement = statement }, &diagnostic);
        lease.release(std.testing.io);
        try std.testing.expectEqual(backing.live, cache.stats(std.testing.io).bytes);
    }
    try std.testing.expect(cache.stats(std.testing.io).evictions > 0);
    try std.testing.expect(cache.stats(std.testing.io).entries < cache.config.max_entries);
    try std.testing.expect(backing.peak <= cache.config.max_bytes);
    try std.testing.expect(!backing.exhausted);
}

test "SQL plan cache releases partial allocations on failure" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, struct {
        fn check(alloc: std.mem.Allocator) !void {
            var cache = Cache.init(alloc, .{});
            defer cache.deinit(std.testing.io);
            var diagnostic: compiler.Diagnostic = .{};
            var lease = try cache.acquire(std.testing.io, .{ .statement = "SELECT name FROM users WHERE age > $1" }, &diagnostic);
            lease.release(std.testing.io);
        }
    }.check, .{});
}

test "SQL plan cache cancellation before publication releases the compiled plan" {
    const Cancellation = struct {
        var checks: usize = 0;
        fn check(_: ?*anyopaque) std.Io.Cancelable!void {
            checks += 1;
            if (checks == 2) return error.Canceled;
        }
    };
    var vtable = std.testing.io.vtable.*;
    vtable.checkCancel = Cancellation.check;
    var io = std.testing.io;
    io.vtable = &vtable;
    var cache = Cache.init(std.testing.allocator, .{});
    defer cache.deinit(io);
    var diagnostic: compiler.Diagnostic = .{};
    for ([_][]const u8{ "SELECT name FROM t", "SELECT pgp_sym_encrypt('value', 'inline-key')" }) |statement| {
        Cancellation.checks = 0;
        try std.testing.expectError(error.Canceled, cache.acquire(io, .{ .statement = statement }, &diagnostic));
        const observed = cache.stats(io);
        try std.testing.expectEqual(@as(usize, 0), observed.compiling);
        try std.testing.expectEqual(@as(usize, 0), observed.entries);
        try std.testing.expectEqual(cache.buckets.len * @sizeOf(?*Entry), observed.bytes);
    }
}

test "SQL plan cache racing misses publish one owned plan and return both reservations" {
    const Gate = struct {
        arrivals: std.atomic.Value(u32) = .init(0),
        ready: std.Io.Event = .unset,
        fn alloc(raw: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (len == @sizeOf(Entry)) {
                if (self.arrivals.fetchAdd(1, .acq_rel) == 0) self.ready.waitUncancelable(std.testing.io) else self.ready.set(std.testing.io);
            }
            return std.testing.allocator.rawAlloc(len, alignment, ra);
        }
        fn free(_: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, ra: usize) void {
            std.testing.allocator.rawFree(bytes, alignment, ra);
        }
        fn allocator(self: *@This()) std.mem.Allocator {
            return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = std.mem.Allocator.noResize, .remap = std.mem.Allocator.noRemap, .free = free } };
        }
    };
    const Worker = struct {
        cache: *Cache,
        managed: bool = false,
        reusable: bool = false,
        address: ?*const compiler.Compiled = null,
        failure: ?anyerror = null,
        fn run(self: *@This()) void {
            var diagnostic: compiler.Diagnostic = .{};
            var acquired = self.cache.acquire(std.testing.io, .{ .statement = "SELECT name FROM t WHERE age=37", .managed_literals = self.managed }, &diagnostic) catch |err| {
                self.failure = err;
                return;
            };
            self.reusable = acquired.reusable();
            if (self.reusable) self.address = acquired.compiled();
            acquired.release(std.testing.io);
        }
    };
    for ([_]bool{ false, true }) |private_second| {
        var gate: Gate = .{};
        var cache = Cache.init(gate.allocator(), .{});
        defer cache.deinit(std.testing.io);
        var first: Worker = .{ .cache = &cache };
        var second: Worker = .{ .cache = &cache, .managed = private_second };
        var first_task = try std.testing.io.concurrent(Worker.run, .{&first});
        errdefer {
            gate.ready.set(std.testing.io);
            first_task.await(std.testing.io);
        }
        var second_task = try std.testing.io.concurrent(Worker.run, .{&second});
        first_task.await(std.testing.io);
        second_task.await(std.testing.io);
        try std.testing.expect(first.failure == null and second.failure == null);
        try std.testing.expect(first.reusable and first.address != null);
        try std.testing.expectEqual(!private_second, second.reusable);
        if (!private_second) try std.testing.expect(first.address == second.address);
        const observed = cache.stats(std.testing.io);
        try std.testing.expectEqual(@as(u64, @intFromBool(!private_second)), observed.race_hits);
        try std.testing.expectEqual(@as(u64, @intFromBool(private_second)), observed.bypasses);
        try std.testing.expectEqual(@as(usize, 1), observed.entries);
        try std.testing.expectEqual(@as(usize, 0), observed.compiling);
        try std.testing.expectEqual(@as(usize, 0), observed.leases);
        try std.testing.expect(observed.bytes < cache.config.max_compile_bytes);
    }
}
