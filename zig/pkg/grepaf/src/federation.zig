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

//! Optional ranked source service. Never derive a credential destination from a catalog.
const std = @import("std");
const httpx = @import("httpx");
const connection = @import("connection.zig");
const Options = @import("options.zig").Options;
const A = std.mem.Allocator;
const Str = []const u8;
fn eq(a: Str, b: Str) bool {
    return std.mem.eql(u8, a, b);
}

const Source = struct {
    id: Str,
    name: Str,
    provider: Str,
    mode: Str,
    status: Str,
    methods: []const Str = &.{},
    filters: []const Str = &.{},
    last_sync: i64 = 0,
    sync_state: Str = "",
    unavailable_files: usize = 0,
};
const Page = struct { revision: Str, data: []const Source, next_cursor: Str = "" };
const Freshness = struct {
    read_revision: u64,
    target_revision: u64,
    caught_up: bool,
    group_id: ?u64 = null,

    fn check(self: Freshness) !void {
        if (self.read_revision > self.target_revision or self.caught_up != (self.read_revision == self.target_revision))
            return error.InvalidSourceResponse;
    }
};

fn laggingShards(a: A, scalar: ?Freshness, shards: []const Freshness) !usize {
    if (scalar) |f| {
        if (shards.len != 0 or f.group_id != null) return error.InvalidSourceResponse;
        try f.check();
    }
    var seen = std.AutoHashMapUnmanaged(u64, void).empty;
    defer seen.deinit(a);
    var lagging: usize = 0;
    for (shards) |shard| {
        const id = shard.group_id orelse return error.InvalidSourceResponse;
        if (id == 0 or (try seen.getOrPut(a, id)).found_existing) return error.InvalidSourceResponse;
        try shard.check();
        if (!shard.caught_up) lagging += 1;
    }
    return lagging;
}

const max_retry_seconds = 86_400;

// An optional advisory must not discard hits or change the raw JSON output.
// The response is already buffered, so borrow the number from the scanner.
const RetryHint = struct {
    seconds: u32 = 0,

    pub fn jsonParse(_: A, source: *std.json.Scanner, _: std.json.ParseOptions) !RetryHint {
        if (try source.peekNextTokenType() != .number) {
            try source.skipValue();
            return .{};
        }
        const raw = (try source.next()).number;
        const seconds = std.fmt.parseInt(u32, raw, 10) catch return .{};
        return .{ .seconds = if (seconds <= max_retry_seconds) seconds else 0 };
    }
};

const Outcome = struct {
    source_id: Str,
    status: Str,
    observed_at: i64,
    consistency: Str = "",
    freshness: ?Freshness = null,
    shard_freshness: []const Freshness = &.{},
    truncated: bool = false,
    retry_after: RetryHint = .{},
    method: Str = "",

    // Duplicate contract fields are ambiguous. A repeated retry hint is
    // only advisory: ignore all its values without losing healthy hits.
    pub fn jsonParse(a: A, source: *std.json.Scanner, options: std.json.ParseOptions) !Outcome {
        if (try source.next() != .object_begin) return error.UnexpectedToken;
        const fields = @typeInfo(Outcome).@"struct".field_names;
        var seen: [fields.len]bool = @splat(false);
        var out: Outcome = .{ .source_id = "", .status = "", .observed_at = 0 };
        while (true) {
            const key = try source.nextAllocMax(a, .alloc_if_needed, options.max_value_len.?);
            const name = switch (key) {
                .object_end => break,
                inline .string, .allocated_string => |value| value,
                else => return error.UnexpectedToken,
            };
            defer if (key == .allocated_string) a.free(key.allocated_string);
            inline for (fields, 0..) |field, i| {
                if (eq(field, name)) {
                    if (seen[i]) {
                        if (comptime !eq(field, "retry_after")) return error.DuplicateField;
                        try source.skipValue();
                        out.retry_after = .{};
                    } else if (comptime eq(field, "observed_at")) {
                        if (try source.peekNextTokenType() != .number) return error.UnexpectedToken;
                        out.observed_at = std.fmt.parseInt(i64, (try source.next()).number, 10) catch return error.UnexpectedToken;
                    } else {
                        @field(out, field) = try std.json.innerParse(@FieldType(Outcome, field), a, source, options);
                    }
                    seen[i] = true;
                    break;
                }
            } else {
                if (!options.ignore_unknown_fields) return error.UnknownField;
                try source.skipValue();
            }
        }
        if (out.source_id.len == 0 or out.status.len == 0 or out.observed_at <= 0) return error.MissingField;
        return out;
    }

    fn checkFreshness(self: Outcome, a: A) !usize {
        // Live and legacy outcomes may have no database observation.
        // Validate a successful published result before emitting any hits.
        if (eq(self.status, "ok") and eq(self.consistency, "published") and
            self.freshness == null and self.shard_freshness.len == 0)
            return error.InvalidSourceResponse;
        return laggingShards(a, self.freshness, self.shard_freshness);
    }
};

const Response = struct {
    hits: []const struct { source_id: Str, item_id: Str, title: Str, uri: Str = "", snippet: Str = "", probability: ?f64 = null },
    outcomes: []const Outcome,
    answer: Str = "",
    answer_status: Str = "",
    partial: bool,
    truncated: bool,
};

// Only print a parsed delay. Never echo the header or the error body, or
// replay a query that may have already reached a live provider.
fn reportRetryAfter(io: std.Io, headers: *const httpx.Headers) void {
    var value: ?Str = null;
    for (headers.iterator()) |h| {
        if (!std.ascii.eqlIgnoreCase(h.name, "retry-after")) continue;
        if (value != null) return;
        value = h.value;
    }
    const seconds = @import("http_date.zig").retrySeconds(value orelse return, std.Io.Clock.real.now(io).toSeconds()) orelse return;
    if (seconds > 0 and seconds <= max_retry_seconds) std.debug.print("Retry in {d}s\n", .{seconds});
}

fn request(a: A, http: *httpx.Client, session: *connection.Session, url: Str, timeout: u64, body: ?Str) !Str {
    for (0..2) |attempt| {
        const token = session.token();
        if (token.len == 0 or std.mem.indexOfAny(u8, token, "\r\n") != null) return error.MissingSourceServiceCredential;
        const headers = [_][2]Str{ .{ "Authorization", try std.fmt.allocPrint(a, "Bearer {s}", .{token}) }, .{ "Content-Type", "application/json" } };
        var result = if (body) |payload| try http.post(url, .{ .borrowed_body = payload, .headers = &headers, .timeout_ms = timeout, .max_response_size = 1024 * 1024, .max_retries = 0, .follow_redirects = false, .cookies_enabled = false }) else try http.get(url, .{ .headers = &headers, .timeout_ms = timeout, .max_response_size = 1024 * 1024, .max_retries = 0, .follow_redirects = false, .cookies_enabled = false });
        defer result.deinit();
        if (result.status.code == 401 and attempt == 0 and body == null) {
            try session.refresh(token);
            continue;
        }
        if (result.status.code == 409) return error.DiscoveryChanged;
        if (result.status.code == 422) return error.RankedStreamUnavailable;
        // Both endpoints return a complete page under HTTP 200. Only the
        // envelope can mark individual sources as partial.
        if (result.status.code != 200) {
            std.debug.print("source service returned HTTP {d}\n", .{result.status.code});
            if (result.status.code == 429 or result.status.code == 503) {
                reportRetryAfter(session.io, &result.headers);
            }
            if (result.status.code == 429) return error.SourceRateLimited;
            return error.SourceServiceUnavailable;
        }
        return a.dupe(u8, result.body orelse return error.InvalidSourceResponse);
    }
    return error.AuthenticationRequired;
}

fn clean(a: A, value: Str) !Str {
    const s = try a.dupe(u8, value);
    for (s) |*c| {
        if (c.* < 32 or c.* == 127) c.* = ' ';
    }
    return s;
}
fn label(rows: []const Source, id: Str) !Str {
    for (rows) |s| if (eq(s.id, id)) return s.name;
    return error.InvalidSourceResponse;
}

// Return null to keep exact retrieval on its established indexed path.
pub fn run(a: A, io: std.Io, env: *const std.process.Environ.Map, profile: connection.Profile, o: *Options) !?u8 {
    const raw = profile.sources_url orelse {
        if (o.search != null) return error.SourceServiceRequired;
        return null;
    };
    const base = std.mem.trimEnd(u8, raw, "/");
    try @import("providers.zig").validateCustom(base);
    if (profile.sources_credential_command.len > 64) return error.InvalidCredentialCommand;
    const token = if (env.get("ANTFLY_SOURCES_URL")) |u| if (eq(raw, u)) env.get("ANTFLY_SOURCES_TOKEN") else null else null;
    var session = try connection.Session.initService(a, io, base, profile.sources_credential_command, token);
    defer session.deinit();
    // A failed search needs only the status and headers. Do not wait for
    // diagnostics or let a stalled error body hide Retry-After.
    var http = httpx.Client.initWithConfig(session.arena.child_allocator, io, .{ .max_error_response_size = 0 });
    defer http.deinit();
    var sources: std.ArrayList(Source) = .empty;
    var rev: Str = "";
    var cursor: Str = "";
    for (0..32) |_| {
        const url = try std.fmt.allocPrint(a, "{s}/search/catalog?limit=100&cursor={s}", .{ base, cursor });
        const payload = try request(a, &http, &session, url, o.timeout_ms, null);
        const page = try std.json.parseFromSliceLeaky(Page, a, payload, .{ .ignore_unknown_fields = true });
        if (page.revision.len == 0 or (rev.len != 0 and !eq(rev, page.revision))) return error.DiscoveryChanged;
        rev = page.revision;
        if (page.data.len > 100 or sources.items.len + page.data.len > 1000) return error.InvalidSourceResponse;
        for (page.data) |s| {
            if ((!eq(s.mode, "indexed") and !eq(s.mode, "live") and !eq(s.mode, "hybrid")) or s.id.len == 0) return error.InvalidSourceResponse;
            if (sources.items.len > 0 and std.mem.order(u8, sources.items[sources.items.len - 1].id, s.id) != .lt) return error.InvalidSourceResponse;
            try sources.append(a, s);
        }
        cursor = page.next_cursor;
        if (cursor.len == 0) break;
        if (cursor.len > 512) return error.InvalidSourceResponse;
        for (cursor) |c| if (!std.ascii.isAlphanumeric(c) and c != '.' and c != '_' and c != '-') return error.InvalidSourceResponse;
    } else return error.InvalidSourceResponse;
    const rows = sources.items;
    const stdout = std.Io.File.stdout();
    var output: std.Io.Writer.Allocating = .init(a);
    const writer = &output.writer;
    if (o.source_list) {
        if (o.json) try writer.print("{s}\n", .{try std.json.Stringify.valueAlloc(a, rows, .{})}) else {
            try writer.writeAll("SOURCE\tPROVIDER\tMODE\tSTATUS\tREFRESH\tUNAVAILABLE FILES\tMETHODS\n");
            for (rows) |s| {
                try writer.print("{s}\t{s}\t{s}\t{s}\t{s}\t{d}\t", .{ try clean(a, s.name), try clean(a, s.provider), s.mode, try clean(a, s.status), try clean(a, s.sync_state), s.unavailable_files });
                for (s.methods, 0..) |method, i| {
                    if (i != 0) try writer.writeAll(",");
                    try writer.writeAll(try clean(a, method));
                }
                if (s.methods.len == 0 and eq(s.mode, "indexed")) try writer.writeAll("no ranked method");
                try writer.writeByte('\n');
            }
        }
        if (output.written().len > o.max_output_bytes) return error.OutputLimitExceeded;
        try stdout.writeStreamingAll(io, output.written());
        if (o.doctor) {
            // Diagnose the same authorized catalog used for ranked search. The
            // exact-search database may expose different sources and credentials.
            std.debug.print("Connected to the source service. {d} authorized sources.\n", .{rows.len});
            var unhealthy: usize = 0;
            for (rows) |s| {
                const missing_method = eq(s.mode, "indexed") and s.methods.len == 0;
                const failed_refresh = eq(s.sync_state, "failed") or eq(s.sync_state, "partial");
                if ((eq(s.status, "connected") or eq(s.status, "searchable")) and !missing_method and s.unavailable_files == 0 and !failed_refresh) continue;

                unhealthy += 1;
                const name = try clean(a, s.name);
                std.debug.print("{s}: status={s}, refresh={s}, unavailable files={d}\n", .{ name, try clean(a, s.status), try clean(a, s.sync_state), s.unavailable_files });
                if (missing_method) std.debug.print("{s}: configure a ranked search index and sync this source.\n", .{name});
            }
            if (unhealthy != 0) return 2;
        }
        return 0;
    }
    var ids: std.ArrayList(Str) = .empty;
    var live = false;
    for (o.sources.items) |selector| {
        const all = eq(selector, "all");
        if (all and o.sources.items.len != 1) return error.ConflictingSourceOptions;
        // Match the data-plane contract: an ID takes precedence over aliases.
        const by_id = for (rows) |s| {
            if (eq(s.id, selector)) break true;
        } else false;
        var matches: usize = 0;
        for (rows) |s| {
            if (all and (eq(s.id, "all") or eq(s.name, "all"))) return error.ReservedSourceSelectorAll;
            if (!all and !eq(selector, if (by_id) s.id else s.name)) continue;
            matches += 1;
            if (eq(s.mode, "live") or (eq(s.mode, "hybrid") and o.search != null)) {
                live = true;
                if (o.search == null) {
                    if (!all) return error.LiveSourceRequiresRankedSearch;
                    std.debug.print("exact search excludes live source {s}\n", .{try clean(a, s.name)});
                    continue;
                }
                if (!o.allow_live) std.debug.print("ranked search would send your query to {s} ({s})\n", .{ try clean(a, s.name), try clean(a, s.provider) });
            }
            if (o.search != null) for (ids.items) |prior| {
                if (eq(prior, s.id)) return error.DuplicateSource;
            };
            try ids.append(a, s.id);
        }
        if (!all and matches > 1) return error.AmbiguousSource;
        if (matches == 0) return error.UnknownSource;
    }
    if (ids.items.len == 0) return error.NoEligibleSources;
    const query = o.search orelse {
        o.source_ids = ids.items;
        return null;
    };
    if (live and !o.allow_live) return error.LiveSearchRequiresAllowLive;
    if (ids.items.len > 16) return error.TooManyRankedSources;
    const body = try std.json.Stringify.valueAlloc(a, .{ .sources = ids.items, .revision = rev, .text = query, .allow_live = o.allow_live, .task = o.source_task, .decider = o.source_decider, .generator = o.source_generator, .threshold = if (o.explicit_threshold) @as(?f64, o.threshold) else null }, .{ .emit_null_optional_fields = false });
    const url = try std.mem.concat(a, u8, &.{ base, "/search" });
    const raw_response = try request(a, &http, &session, url, o.timeout_ms, body);
    const response = try std.json.parseFromSliceLeaky(Response, a, raw_response, .{ .ignore_unknown_fields = true });
    // The server defaults to ten hits when the request omits limit.
    if (response.outcomes.len != ids.items.len or response.hits.len > 10) return error.InvalidSourceResponse;
    var seen: [16]bool = @splat(false);
    var successes: usize = 0;
    var lagging: [16]usize = undefined;
    for (response.outcomes, 0..) |item, i| {
        // Providers may complete in any order. Account for each selected
        // source exactly once before writing any part of the response.
        for (ids.items, 0..) |id, j| {
            if (!eq(item.source_id, id)) continue;
            if (seen[j]) return error.InvalidSourceResponse;
            seen[j] = true;
            break;
        } else return error.InvalidSourceResponse;
        lagging[i] = try item.checkFreshness(a);
        if (eq(item.status, "ok")) successes += 1;
    }
    const partial = successes != ids.items.len;
    if (successes == 0 or response.partial != partial) return error.InvalidSourceResponse;
    const unavailable = eq(response.answer_status, "decision_unavailable") or eq(response.answer_status, "generation_unavailable");
    if (eq(o.source_task orelse "", "answer")) {
        const generated = eq(response.answer_status, "generated");
        if (generated != (response.answer.len > 0) or (generated and (partial or response.hits.len == 0))) return error.InvalidSourceResponse;
        if (!unavailable and !generated and (!eq(response.answer_status, "insufficient_evidence") or response.hits.len != 0)) return error.InvalidSourceResponse;
    } else if (response.answer.len != 0 or response.answer_status.len != 0) return error.InvalidSourceResponse;
    for (response.hits) |hit| {
        if (hit.item_id.len == 0) return error.InvalidSourceResponse;
        if (o.source_task != null and !eq(response.answer_status, "decision_unavailable")) {
            const p = hit.probability orelse return error.InvalidSourceResponse;
            if (!std.math.isFinite(p) or p < (if (o.explicit_threshold) o.threshold else @as(f64, 0)) or p > 1) return error.InvalidSourceResponse;
        }
        for (response.outcomes) |item| {
            if (eq(item.source_id, hit.source_id) and eq(item.status, "ok")) break;
        } else return error.InvalidSourceResponse;
    }
    if (o.json) try writer.print("{s}\n", .{raw_response}) else {
        if (response.answer.len != 0) try writer.print("{s}\n\n", .{try clean(a, response.answer)}) else if (response.answer_status.len != 0) std.debug.print("Answer unavailable ({s}).\n", .{try clean(a, response.answer_status)});
        for (response.hits, 1..) |h, i| {
            if (h.probability) |prob| try writer.print("({d:.3}) ", .{prob});
            try writer.print("{d}. {s} [{s}] {s}\n", .{ i, try clean(a, h.title), try clean(a, try label(rows, h.source_id)), try clean(a, h.uri) });
            if (h.snippet.len != 0) try writer.print("   {s}\n", .{try clean(a, h.snippet)});
        }
        var source_truncated = false;
        for (response.outcomes, 0..) |s, i| {
            if (lagging[i] != 0) std.debug.print("{s} is catching up on {d} of {d} shards.\n", .{ try clean(a, try label(rows, s.source_id)), lagging[i], s.shard_freshness.len });
            source_truncated = source_truncated or s.truncated;
            if (s.freshness) |f| {
                if (!f.caught_up) std.debug.print("{s} is catching up (revision {d} of {d}).\n", .{ try clean(a, try label(rows, s.source_id)), f.read_revision, f.target_revision });
            }
            if (s.retry_after.seconds > 0 and (eq(s.status, "throttled") or eq(s.status, "unavailable"))) {
                std.debug.print("Retry {s} in {d}s\n", .{ try clean(a, try label(rows, s.source_id)), s.retry_after.seconds });
            }
            if (!eq(s.status, "ok") or s.truncated or eq(s.method, "keyword")) std.debug.print("{s}: {s} {s}{s}\n", .{ try clean(a, try label(rows, s.source_id)), try clean(a, s.status), try clean(a, s.method), if (s.truncated) " (truncated)" else "" });
        }
        if (response.truncated and !source_truncated) std.debug.print("Combined ranked results truncated.\n", .{});
    }
    if (output.written().len > o.max_output_bytes) return error.OutputLimitExceeded;
    try stdout.writeStreamingAll(io, output.written());
    return if (response.partial or unavailable) 2 else if (response.hits.len == 0) 1 else 0;
}

test "ranked freshness requires evidence on a successful published outcome" {
    const a = std.testing.allocator;
    var outcome: Outcome = .{ .source_id = "docs", .status = "ok", .observed_at = 1 };
    try std.testing.expectEqual(0, try outcome.checkFreshness(a));
    outcome.consistency = "live_read";
    try std.testing.expectEqual(0, try outcome.checkFreshness(a));
    outcome.consistency = "published";
    try std.testing.expectError(error.InvalidSourceResponse, outcome.checkFreshness(a));
    outcome.status = "unavailable";
    try std.testing.expectEqual(0, try outcome.checkFreshness(a));
}

test "ranked freshness validates independent shard counters" {
    const a = std.testing.allocator;
    const one: Freshness = .{ .group_id = 19, .read_revision = 103, .target_revision = 105, .caught_up = false };
    var two: Freshness = .{ .group_id = 23, .read_revision = 8, .target_revision = 8, .caught_up = true };
    try std.testing.expectEqual(@as(usize, 1), try laggingShards(a, null, &.{ one, two }));
    try std.testing.expectError(error.InvalidSourceResponse, laggingShards(a, null, &.{ one, one }));
    two.read_revision = 7;
    try std.testing.expectError(error.InvalidSourceResponse, laggingShards(a, null, &.{ one, two }));
}
