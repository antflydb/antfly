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

//! Portable source catalogs. Authentication belongs to the selected adapter;
//! catalog reader identities and filters are never an authorization boundary.
const std = @import("std");
const A = std.mem.Allocator;
const indexed = @import("indexed.zig");
pub const Source = struct {
    provider: ?[]const u8 = null,
    last_sync: ?i64 = null,
    acquisition_id: ?[]const u8 = null,
    knowledge: ?std.json.Value = null,
    search_version: u32 = 1,
    artifacts: []const std.json.Value = &.{},
    fields: ?@import("record_view.zig").Fields = null,
    streams: []const @import("record_view.zig").Stream = &.{},
    publication: []const u8 = "text",
    document_version: u32 = 1,
    published_revision: ?[]const u8 = null,
    id: []const u8,
    row_source_id: ?[]const u8 = null,
    alias: ?[]const u8 = null,
    table: []const u8,
    document_field: []const u8 = "grep",
    filter: std.json.Value,
    access_id: ?[]const u8 = null,
    status: []const u8,
    valid_until: ?i64 = null,

    fn legacyMedia(self: Source) bool {
        return self.document_version == 2 and std.mem.eql(u8, self.publication, "media");
    }
};
pub const Catalog = struct {
    version: u32,
    endpoint: []const u8,
    sources: []const Source,
    principals: []const []const u8 = &.{},
};
fn validateIdentity(source: Source) !void {
    if (source.id.len == 0 or source.id.len > 512 or std.mem.indexOfAny(u8, source.id, "\x00\r\n") != null) return error.InvalidSourceCatalog;
    if (source.alias) |alias| if (alias.len == 0) return error.InvalidSourceCatalog;
    if (!std.mem.eql(u8, source.status, "searchable") and !std.mem.eql(u8, source.status, "pending") and !std.mem.eql(u8, source.status, "syncing") and !std.mem.eql(u8, source.status, "stale")) return error.InvalidSourceCatalog;
}

pub fn table(source: Source) !indexed.Table {
    try validateIdentity(source);
    if ((source.document_version != 1 and source.document_version != 3) or (source.document_version < 3 and std.mem.eql(u8, source.publication, "media"))) return error.UnsupportedSourceKind;
    if (source.filter != .object or (source.document_version < 3 and !std.mem.eql(u8, source.document_field, "grep")) or (source.document_version == 3 and source.fields == null)) return error.InvalidSourceCatalog;
    if (source.table.len == 0 or std.mem.indexOfAny(u8, source.table, "\x00\r\n") != null or std.mem.eql(u8, source.table, ".") or std.mem.eql(u8, source.table, "..")) return error.InvalidSourceCatalog;
    if (source.row_source_id) |id| {
        if (id.len != 36) return error.InvalidSourceCatalog;
        for (id, 0..) |char, i| {
            switch (i) {
                8, 13, 18, 23 => if (char != '-') return error.InvalidSourceCatalog,
                else => if (!std.ascii.isDigit(char) and (char < 'a' or char > 'f')) return error.InvalidSourceCatalog,
            }
        }
        const conjuncts = source.filter.object.get("conjuncts") orelse return error.InvalidSourceCatalog;
        if (source.filter.object.count() != 1 or conjuncts != .array or conjuncts.array.items.len != 2) return error.InvalidSourceCatalog;
        for (conjuncts.array.items, [_][]const u8{ "source_id", "doc_type" }, [_][]const u8{ id, "source_item" }) |term, field, value| {
            if (term != .object or term.object.count() != 2) return error.InvalidSourceCatalog;
            const actual_field = term.object.get("field") orelse return error.InvalidSourceCatalog;
            const actual_value = term.object.get("equals") orelse return error.InvalidSourceCatalog;
            if (actual_field != .string or actual_value != .string or !std.mem.eql(u8, actual_field.string, field) or !std.mem.eql(u8, actual_value.string, value)) return error.InvalidSourceCatalog;
        }
    }
    if (source.access_id) |id| {
        if (id.len == 0 or id.len > 128) return error.InvalidSourceCatalog;
        for (id) |char| if (!std.ascii.isAlphanumeric(char) and char != '_' and char != '-') return error.InvalidSourceCatalog;
    }
    return .{ .acquisition_id = source.acquisition_id, .knowledge = source.knowledge, .search_version = source.search_version, .artifacts = source.artifacts, .fields = source.fields, .streams = source.streams, .name = source.id, .alias = source.alias, .table = source.table, .source_id = source.id, .row_source_id = source.row_source_id, .document_field = source.document_field, .source_filter = source.filter, .access_id = source.access_id, .status = source.status, .valid_until = source.valid_until, .published_revision = source.published_revision };
}
pub const Output = union(enum) {
    tables,
    all_tables,
    list: struct { doctor: bool = false, json: bool, max_bytes: usize },

    pub fn fromOptions(o: *const @import("options.zig").Options) Output {
        if (o.source_list) return .{ .list = .{ .doctor = o.doctor, .json = o.json, .max_bytes = o.max_output_bytes } };
        for (o.sources.items) |selector| if (std.mem.eql(u8, selector, "all")) return .all_tables;
        return .tables;
    }
};

const Row = struct {
    provider: ?[]const u8,
    last_sync: ?i64,
    id: []const u8,
    alias: ?[]const u8,
    status: []const u8,

    fn less(_: void, x: Row, y: Row) bool {
        return std.mem.order(u8, x.id, y.id) == .lt;
    }
};

fn writeRows(w: *std.Io.Writer, rows: []const Row, json: bool, now: i64) !void {
    if (json) {
        try std.json.Stringify.value(rows, .{ .emit_null_optional_fields = false }, w);
        try w.writeByte('\n');
    } else {
        try w.writeAll("SOURCE\tPROVIDER\tSTATUS\tLAST SYNC\n");
        for (rows) |row| {
            try w.print("{f}\t{f}\t{f}\t", .{ std.zig.fmtString(row.alias orelse row.id), std.zig.fmtString(row.provider orelse "-"), std.zig.fmtString(row.status) });
            if (row.last_sync) |ts| {
                const minutes = @divTrunc(now -| ts, 60);
                try w.print("{d}m ago\n", .{@max(minutes, 0)});
            } else try w.writeAll("-\n");
        }
    }
}

fn formatCatalog(a: A, state: A, io: std.Io, endpoint: []const u8, sources: []const Source, principals: []const []const u8, output: Output) ![]const u8 {
    if (output != .list) {
        var tables: std.ArrayList(indexed.Table) = .empty;
        for (sources) |source| {
            // Reserve the selector across the catalog, including publications
            // that this client cannot scan as text.
            if (output == .all_tables and (std.mem.eql(u8, source.id, "all") or std.mem.eql(u8, source.alias orelse "", "all")))
                return error.ReservedSourceSelectorAll;
            if (source.legacyMedia()) continue;
            try tables.append(state, try table(source));
        }
        if (tables.items.len == 0) return error.NoConnectedSources;
        return std.json.Stringify.valueAlloc(a, .{ .version = @as(u32, 1), .endpoint = endpoint, .tables = tables.items, .principals = principals }, .{});
    }
    const rows = try state.alloc(Row, sources.len);
    const now = std.Io.Clock.real.now(io).toSeconds();
    for (sources, rows) |source, *row| {
        if (source.legacyMedia()) try validateIdentity(source) else _ = try table(source);
        const expired = std.mem.eql(u8, source.status, "searchable") and if (source.valid_until) |until| now >= until else false;
        row.* = .{ .provider = source.provider, .last_sync = source.last_sync, .id = source.id, .alias = source.alias, .status = if (expired) "expired" else source.status };
    }
    std.mem.sort(Row, rows, {}, Row.less);
    for (rows, 0..) |row, i| {
        if (i > 0 and std.mem.eql(u8, rows[i - 1].id, row.id)) return error.DuplicateSourceID;
    }
    var result: std.Io.Writer.Allocating = .init(a);
    errdefer result.deinit();
    if (output.list.max_bytes != std.math.maxInt(usize)) {
        var buffer: [4096]u8 = undefined;
        var count = std.Io.Writer.Discarding.init(&buffer);
        try writeRows(&count.writer, rows, output.list.json, now);
        if (count.fullCount() > output.list.max_bytes) return error.OutputBudgetExceeded;
        try result.ensureTotalCapacityPrecise(@intCast(count.fullCount()));
    }
    try writeRows(&result.writer, rows, output.list.json, now);
    return result.toOwnedSlice();
}

pub fn load(a: A, io: std.Io, path: []const u8) ![]const u8 {
    return loadOutput(a, io, path, .tables);
}

pub fn loadOutput(a: A, io: std.Io, path: []const u8, output: Output) ![]const u8 {
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(32 * 1024 * 1024));
    defer a.free(bytes);
    var memory: @import("antfly_regex").Budget = .{ .backing = a, .limit = 64 * 1024 * 1024 };
    var arena = std.heap.ArenaAllocator.init(memory.allocator());
    defer arena.deinit();
    const state = arena.allocator();
    const catalog = try std.json.parseFromSliceLeaky(Catalog, state, bytes, .{});
    if (catalog.version != 2 or catalog.sources.len > 1000 or catalog.principals.len > 262144) return error.InvalidSourceCatalog;
    try @import("providers.zig").validateCustom(catalog.endpoint);
    return formatCatalog(a, state, io, catalog.endpoint, catalog.sources, catalog.principals, output);
}

// A gateway can wrap the upstream error in an RFC 7807 detail and a gateway
// envelope. Expose only bounded machine identifiers in CLI diagnostics.
fn safeDiagnosticID(value: []const u8) ?[]const u8 {
    if (value.len == 0 or value.len > 128) return null;
    for (value) |byte| {
        if (!std.ascii.isAlphanumeric(byte) and byte != '_' and byte != '-' and byte != '.') return null;
    }
    return value;
}

fn catalogErrorCode(a: A, body: []const u8, depth: u8) ?[]const u8 {
    if (body.len == 0 or body.len > 16 * 1024 or depth > 2) return null;
    const envelope = std.json.parseFromSliceLeaky(struct {
        code: ?[]const u8 = null,
        @"error": ?[]const u8 = null,
        detail: ?[]const u8 = null,
        title: ?[]const u8 = null,
    }, a, body, .{ .ignore_unknown_fields = true }) catch return null;
    if (envelope.code) |code| if (safeDiagnosticID(code)) |valid| return valid;
    if (envelope.@"error") |value| {
        if (safeDiagnosticID(value)) |code| return code;
        if (catalogErrorCode(a, value, depth + 1)) |code| return code;
    }
    if (envelope.detail) |detail| if (catalogErrorCode(a, detail, depth + 1)) |code| return code;
    if (envelope.title) |title| return safeDiagnosticID(title);
    return null;
}

test "catalog diagnostics preserve wrapped backend codes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const backend = try std.json.Stringify.valueAlloc(a, .{ .code = "index_rebuilding" }, .{});
    const gateway = try std.json.Stringify.valueAlloc(a, .{ .@"error" = backend }, .{});
    const problem = try std.json.Stringify.valueAlloc(a, .{ .title = "GatewayError", .detail = gateway }, .{});
    try std.testing.expectEqualStrings("index_rebuilding", catalogErrorCode(a, problem, 0).?);
    const policy = try std.json.Stringify.valueAlloc(a, .{ .title = "source_policy_unavailable", .detail = "Unable to resolve current source policy" }, .{});
    try std.testing.expectEqualStrings("source_policy_unavailable", catalogErrorCode(a, policy, 0).?);
    try std.testing.expect(safeDiagnosticID("invalid\nidentifier") == null);
}

/// Discover ordinary catalog-table rows through the caller's data-plane identity.
/// Server authentication/RLS controls which catalog and content rows are visible.
pub fn discover(a: A, io: std.Io, endpoint: []const u8, catalog_table: []const u8, credential: ?[]const u8, principals: []const []const u8, timeout_ms: u64) ![]const u8 {
    return discoverWithSession(a, io, endpoint, catalog_table, credential, principals, timeout_ms, null);
}
pub fn discoverWithSession(a: A, io: std.Io, endpoint: []const u8, catalog_table: []const u8, credential: ?[]const u8, principals: []const []const u8, timeout_ms: u64, session: ?*@import("connection.zig").Session) ![]const u8 {
    return discoverOutput(a, io, endpoint, catalog_table, credential, principals, timeout_ms, session, .tables);
}
pub fn discoverOutput(a: A, io: std.Io, endpoint: []const u8, catalog_table: []const u8, credential: ?[]const u8, principals: []const []const u8, timeout_ms: u64, session: ?*@import("connection.zig").Session, output: Output) ![]const u8 {
    return discoverSelected(a, io, endpoint, catalog_table, credential, principals, timeout_ms, session, null, output);
}
fn discoverSelected(a: A, io: std.Io, endpoint: []const u8, catalog_table: []const u8, credential: ?[]const u8, principals: []const []const u8, timeout_ms: u64, session: ?*@import("connection.zig").Session, source_id: ?[]const u8, output: Output) ![]const u8 {
    try @import("providers.zig").validateCustom(endpoint);
    if (catalog_table.len == 0 or std.mem.eql(u8, catalog_table, ".") or std.mem.eql(u8, catalog_table, "..")) return error.InvalidSourceCatalog;
    const httpx = @import("httpx");
    var memory: @import("antfly_regex").Budget = .{ .backing = a, .limit = 64 * 1024 * 1024 };
    var arena = std.heap.ArenaAllocator.init(memory.allocator());
    defer arena.deinit();
    const state = arena.allocator();
    const escaped = try indexed.escape(state, catalog_table);
    const url = try std.fmt.allocPrint(state, "{s}/tables/{s}/query", .{ std.mem.trimEnd(u8, endpoint, "/"), escaped });
    var http = httpx.Client.init(a, io);
    defer http.deinit();
    var sources: std.ArrayList(Source) = .empty;
    var snapshot: ?[]const u8 = null;
    var previous: ?[]const u8 = null;
    var wire_bytes: usize = 0;
    var policy: ?[]const u8 = null;
    var managed_offset: ?usize = if (session != null and source_id == null and std.mem.eql(u8, catalog_table, "antfly_sources")) 0 else null;
    const query = if (source_id) |id|
        try std.json.Stringify.valueAlloc(state, .{ .doc_id = .{ .ids = [_][]const u8{id} } }, .{})
    else
        try state.dupe(u8, "{\"equals\":\"source_catalog\",\"field\":\"doc_type\"}");
    // Ordinary catalog tables need no secondary indexes. Discovery explicitly
    // admits bounded value verification; selected publication checks use the
    // primary document ID. Existing page, wire and memory bounds still apply.
    const execution: indexed.Execution = .{ .value_verification = .{
        .allow_scan = source_id == null,
        .max_documents = 10_000,
        .max_bytes = 32 * 1024 * 1024,
        .max_regex_work = 1_000_000,
    } };
    for (0..1024) |_| {
        const body = try std.json.Stringify.valueAlloc(state, .{ .query = try std.json.parseFromSliceLeaky(std.json.Value, state, query, .{}), .execution = execution, .fields = [_][]const u8{ "version", "doc_type", "source", "provider", "document_version", "published_revision" }, .limit = @as(u32, 64), .order_by = [_]struct { field: []const u8, desc: bool }{.{ .field = "_id", .desc = false }}, .remote_snapshot = snapshot, .search_after = if (previous) |id| @as(?[1][]const u8, .{id}) else null }, .{ .emit_null_optional_fields = false });
        var response = response: {
            for (0..2) |attempt| {
                const token = if (session != null and session.?.token().len != 0) session.?.token() else credential;
                const auth = if (token) |value| try std.fmt.allocPrint(state, "Bearer {s}", .{value}) else null;
                var headers: std.ArrayList([2][]const u8) = .empty;
                try headers.append(state, .{ "Content-Type", "application/json" });
                try headers.append(state, .{ "Prefer", "retained-snapshot" });
                try headers.append(state, .{ "User-Agent", "antfly-grep/" ++ @import("grep_build_options").version });
                if (auth) |value| try headers.append(state, .{ "Authorization", value });
                if (managed_offset) |offset| try headers.append(state, .{ "X-Antfly-Catalog-Page", try std.fmt.allocPrint(state, "{d}", .{offset}) });
                if (policy) |value| try headers.append(state, .{ "X-Antfly-Catalog-Access", value });
                var result = try http.post(url, .{ .borrowed_body = body, .headers = headers.items, .timeout_ms = timeout_ms, .max_response_size = 1024 * 1024, .max_retries = 0, .follow_redirects = false, .cookies_enabled = false });
                if (result.status.code == 401 and attempt == 0 and session != null and token != null) {
                    result.deinit();
                    try session.?.refresh(token.?);
                    continue;
                }
                errdefer result.deinit();
                if (session != null and result.status.code == 409) return error.DiscoveryChanged;
                if (!result.ok()) {
                    const code = catalogErrorCode(state, result.body orelse "", 0) orelse "unknown";
                    const request_id = safeDiagnosticID(result.header("x-request-id") orelse "") orelse "unknown";
                    std.debug.print("catalog query failed (HTTP {d}, code={s}, request_id={s})\n", .{ result.status.code, code, request_id });
                    return error.SourceCatalogUnavailable;
                }
                break :response result;
            }
            return error.AuthenticationRequired;
        };
        defer response.deinit();
        if (session != null and (session.?.profile.require_publication_proofs or response.header("x-antfly-subject") != null or policy != null or response.header("x-antfly-catalog-access") != null or response.header("x-antfly-catalog-next") != null)) {
            // Only initial discovery may establish a managed session. A
            // continuation or publication recheck cannot change the policy
            // used by an already selected page or concurrent content reads.
            if (policy == null and (source_id != null or previous != null)) return error.DiscoveryChanged;
            const connection = session.?;
            try connection.checkSubject(response.header("x-antfly-subject"));
            const current = response.header("x-antfly-catalog-access") orelse return error.InvalidSourcePolicy;
            if (current.len == 0 or current.len > 128) return error.InvalidSourcePolicy;
            if (policy) |expected| {
                if (!std.mem.eql(u8, expected, current)) return error.DiscoveryChanged;
            } else policy = try state.dupe(u8, current);
        }
        const bytes = response.body orelse return error.InvalidSourceCatalog;
        wire_bytes += bytes.len;
        if (wire_bytes > 32 * 1024 * 1024) return error.SourceCatalogBudgetExceeded;
        const Record = struct { provider: ?[]const u8 = null, version: u32, doc_type: []const u8, source: Source, document_version: u32, published_revision: []const u8 = "" };
        const Hit = struct { _id: []const u8, _source: Record };
        const Envelope = struct { responses: []const struct { status: u32, live_read: bool = false, remote_snapshot: ?[]const u8 = null, @"error": ?std.json.Value = null, hits: struct { hits: []const Hit } } };
        const page = try std.json.parseFromSliceLeaky(Envelope, state, bytes, .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
        if (page.responses.len != 1 or page.responses[0].status != 200 or page.responses[0].@"error" != null) return error.InvalidSourceCatalog;
        const result = page.responses[0];
        var managed = false;
        if (managed_offset) |offset| {
            if (response.header("x-antfly-catalog-next")) |cursor| {
                managed = true;
                if (!result.live_read and (result.remote_snapshot == null or result.remote_snapshot.?.len == 0)) return error.InvalidSourceCatalog;
                if (std.mem.eql(u8, cursor, "end")) {
                    managed_offset = null;
                } else {
                    const next = std.fmt.parseInt(usize, cursor, 10) catch return error.InvalidSourceCatalog;
                    if (next != offset + 64 or next >= 1000) return error.InvalidSourceCatalog;
                    managed_offset = next;
                }
            } else {
                if (offset != 0) return error.DiscoveryChanged;
                managed_offset = null;
            }
        }
        if (!managed) {
            if (result.live_read) return error.RetainedSnapshotUnavailable;
            const received = result.remote_snapshot orelse return error.InvalidSourceCatalog;
            if (received.len == 0) return error.InvalidSourceCatalog;
            if (snapshot) |pinned| {
                if (!std.mem.eql(u8, pinned, received)) return error.SourceCatalogChanged;
            } else snapshot = received;
        }
        if (result.hits.hits.len > 64) return error.InvalidSourceCatalog;
        for (result.hits.hits) |hit| {
            if (source_id) |id| if (!std.mem.eql(u8, id, hit._id)) return error.InvalidSourceCatalog;
            if (hit._source.version != 1 or (hit._source.document_version != 1 and hit._source.document_version != 2 and hit._source.document_version != 3) or !std.mem.eql(u8, hit._source.doc_type, "source_catalog") or !std.mem.eql(u8, hit._id, hit._source.source.id)) return error.InvalidSourceCatalog;
            if (previous) |id| if (std.mem.order(u8, id, hit._id) != .lt) return error.InvalidSourceCatalog;
            if (std.mem.eql(u8, hit._source.source.status, "searchable") and (hit._source.source.valid_until == null or hit._source.published_revision.len == 0)) return error.InvalidSourceCatalog;
            previous = hit._id;
            if (hit._source.document_version == 2 or hit._source.source.document_version == 2) {
                if (hit._source.document_version != 2 or !hit._source.source.legacyMedia()) return error.InvalidSourceCatalog;
                if (source_id != null) return error.UnsupportedSourceKind;
            }
            var binding = hit._source.source;
            if (binding.provider == null) binding.provider = hit._source.provider;
            binding.published_revision = hit._source.published_revision;
            try sources.append(state, binding);
            if (sources.items.len > 1000) return error.SourceCatalogBudgetExceeded;
        }
        if (if (managed) managed_offset == null else result.hits.hits.len < 64) {
            if (output == .list and output.list.doctor) {
                for (sources.items) |source| {
                    if (source.legacyMedia()) try validateIdentity(source) else _ = try table(source);
                }
                try diagnose(state, io, endpoint, sources.items, if (session != null and session.?.token().len > 0) session.?.token() else credential, timeout_ms);
                return a.dupe(u8, "");
            }
            return formatCatalog(a, state, io, endpoint, sources.items, principals, output);
        }
    }
    return error.SourceCatalogBudgetExceeded;
}

/// The content snapshot must be acquired BEFORE this fresh catalog read. Writers
/// publish syncing before touching content and a new fence after all writes are
/// visible. This ordering closes the discovery/query race without a cross-table
/// transaction. Continuations stay on the already validated content snapshot.
pub fn validatePublication(a: A, io: std.Io, options: *const @import("options.zig").Options, config: *const indexed.Config, expected: indexed.Table) !void {
    const endpoint = config.endpoint;
    // The gateway validates around snapshot acquisition on the server. Fetch requires
    // its publication response fence and pins it for all continuation requests.
    if (!options.sourced() or options.fenced()) return;
    const bytes = if (options.source_catalog) |path|
        try load(a, io, path)
    else
        try discoverSelected(a, io, endpoint, options.source_table, options.table_token, options.source_principals.items, options.timeout_ms, options.source_session, expected.source_id, .tables);
    defer a.free(bytes);
    const parsed = try std.json.parseFromSlice(indexed.Config, a, bytes, .{});
    defer parsed.deinit();
    if (!std.mem.eql(u8, endpoint, parsed.value.endpoint)) return error.SourcePublicationChanged;
    const principals = parsed.value.principals;
    if (principals.len != config.principals.len) return error.SourceAccessChanged;
    for (principals, config.principals) |actual, prior| {
        if (!std.mem.eql(u8, actual, prior)) return error.SourceAccessChanged;
    }
    var found: ?indexed.Table = null;
    for (parsed.value.tables) |candidate| {
        if (!std.mem.eql(u8, candidate.name, expected.name)) continue;
        if (found != null) return error.DuplicateSourceID;
        found = candidate;
    }
    if (found) |current| {
        if (!std.mem.eql(u8, current.status orelse "", "searchable")) return error.SourceNotSearchable;
        const now = std.Io.Clock.real.now(io).toSeconds();
        if (current.valid_until) |until| if (now >= until) return error.SourceNotSearchable;
        if (expected.valid_until) |until| if (now >= until) return error.SourceNotSearchable;
        var binding = expected;
        binding.selected_stream = null; // Request-local selection is not catalog authority.
        // Accept only an extension of an unexpired grant. Compare every other
        // field and keep the original deadline on this search's continuations.
        if (binding.published_revision != null and binding.published_revision.?.len > 0 and binding.valid_until != null and current.valid_until != null and
            current.valid_until.? > binding.valid_until.?)
        {
            binding.valid_until = current.valid_until;
        }
        const before = try std.json.Stringify.valueAlloc(a, binding, .{});
        defer a.free(before);
        const after = try std.json.Stringify.valueAlloc(a, current, .{});
        defer a.free(after);
        if (!std.mem.eql(u8, before, after)) return error.SourcePublicationChanged;
        return;
    }
    return error.SourcePublicationChanged;
}

test "media bindings cannot be interpreted as text tables" {
    const media: Source = .{
        .id = "media-source",
        .table = "files",
        .document_field = "grep",
        .filter = .null,
        .status = "searchable",
        .publication = "media",
        .document_version = 2,
    };
    try std.testing.expectError(error.UnsupportedSourceKind, table(media));
    var invalid = media;
    invalid.document_version = 1;
    try std.testing.expectError(error.UnsupportedSourceKind, table(invalid));
}

test "portable source acquisition and knowledge metadata survive strict catalog decoding" {
    const a = std.testing.allocator;
    const parsed = try std.json.parseFromSlice(Catalog, a,
        \\{"version":2,"endpoint":"http://127.0.0.1:8080/db/v1","sources":[{"id":"source","table":"docs","status":"searchable","filter":{},"acquisition_id":"current-config","knowledge":{"version":1}}]}
    , .{});
    defer parsed.deinit();
    const binding = try table(parsed.value.sources[0]);
    try std.testing.expectEqualStrings("current-config", binding.acquisition_id.?);
    try std.testing.expectEqual(@as(i64, 1), binding.knowledge.?.object.get("version").?.integer);
}

const Replay = struct { replay_applied_sequence: u64, replay_target_sequence: u64 };

fn replayStatus(a: A, http: *@import("httpx").Client, endpoint: []const u8, table_name: []const u8, credential: ?[]const u8, timeout: u64) !Replay {
    const url = try std.fmt.allocPrint(a, "{s}/tables/{s}/indexes/full_text_index_v0", .{ endpoint, try indexed.escape(a, table_name) });
    var headers: std.ArrayList([2][]const u8) = .empty;
    if (credential) |token| try headers.append(a, .{ "Authorization", try std.fmt.allocPrint(a, "Bearer {s}", .{token}) });
    var result = try http.get(url, .{ .headers = headers.items, .timeout_ms = @min(timeout, 3000), .max_response_size = 1024 * 1024, .max_retries = 0, .follow_redirects = false, .cookies_enabled = false });
    defer result.deinit();
    if (!result.ok()) return error.IndexStatusUnavailable;
    const parsed = try std.json.parseFromSlice(struct { status: Replay }, a, result.body orelse return error.IndexStatusUnavailable, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    return parsed.value.status;
}

fn diagnose(a: A, io: std.Io, endpoint: []const u8, sources: []const Source, credential: ?[]const u8, timeout: u64) !void {
    var http = @import("httpx").Client.init(a, io);
    defer http.deinit();
    const now = std.Io.Clock.real.now(io).toSeconds();
    var searchable: usize = 0;
    var probes: usize = 0;
    std.debug.print("✓ Connected to Antfly\n✓ Source catalog accessible\n", .{});
    if (credential != null) std.debug.print("✓ Authenticated catalog request succeeded\n", .{});
    for (sources) |source| {
        if (std.mem.eql(u8, source.status, "searchable") and (source.valid_until orelse 0) > now) {
            searchable += 1;
            continue;
        }
        const alias = std.zig.fmtString(source.alias orelse source.id);
        std.debug.print("✗ {f} ({f})", .{ alias, std.zig.fmtString(source.status) });
        if (probes < 8) {
            probes += 1;
            if (replayStatus(a, &http, endpoint, source.table, credential, timeout)) |s| {
                if (s.replay_applied_sequence < s.replay_target_sequence) std.debug.print("  full-text replay behind at {d}/{d}", .{ s.replay_applied_sequence, s.replay_target_sequence });
            } else |_| std.debug.print("  index status unavailable", .{});
        }
        std.debug.print("\n", .{});
    }
    std.debug.print("✓ {d} searchable sources\n", .{searchable});
    if (searchable != sources.len) return error.SourceNotSearchable;
}
