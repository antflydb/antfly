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

//! Microsoft Entra ID token acquisition for Azure Blob Storage: client secret,
//! AKS workload identity (federated token file) and managed identity (IMDS).
//! Intentionally narrow and specific to object-store authentication.

const std = @import("std");
const builtin = @import("builtin");
const platform = @import("antfly_platform");
const httpx = @import("httpx");
const google_auth = @import("antfly_google").auth;
const tokens = @import("antfly_google").tokens;
const AccessToken = tokens.AccessToken;
const TokenSlot = tokens.TokenSlot;

const Allocator = std.mem.Allocator;
pub const RequestControl = google_auth.RequestControl;

pub const default_authority_host = "https://login.microsoftonline.com";
/// Storage audience shared by public and sovereign clouds.
const storage_scope = "https://storage.azure.com/.default";
const storage_resource = "https://storage.azure.com/";
const imds_token_url = "http://169.254.169.254/metadata/identity/oauth2/token?api-version=2018-02-01&resource=";
const token_response_limit = 256 * 1024;
const refresh_margin_s = 300;

pub const Identity = union(enum) {
    client_secret: struct { tenant_id: []u8, client_id: []u8, client_secret: []u8, authority_host: []u8 },
    workload_identity: struct { tenant_id: []u8, client_id: []u8, token_file: []u8, authority_host: []u8 },
    /// Null selects the system-assigned (or only user-assigned) identity.
    managed_identity: struct { client_id: ?[]u8 = null },

    pub fn deinit(self: *Identity, alloc: Allocator) void {
        if (self.* == .client_secret) std.crypto.secureZero(u8, self.client_secret.client_secret);
        switch (self.*) {
            .client_secret => |value| inline for (@typeInfo(@TypeOf(value)).@"struct".field_names) |field| alloc.free(@field(value, field)),
            .workload_identity => |value| inline for (@typeInfo(@TypeOf(value)).@"struct".field_names) |field| alloc.free(@field(value, field)),
            .managed_identity => |value| if (value.client_id) |id| alloc.free(id),
        }
        self.* = undefined;
    }

    pub fn updateHash(self: Identity, hasher: *std.crypto.hash.sha2.Sha256) void {
        updateField(hasher, @tagName(self));
        switch (self) {
            .client_secret => |value| inline for (@typeInfo(@TypeOf(value)).@"struct".field_names) |field| updateField(hasher, @field(value, field)),
            .workload_identity => |value| inline for (@typeInfo(@TypeOf(value)).@"struct".field_names) |field| updateField(hasher, @field(value, field)),
            .managed_identity => |value| updateField(hasher, value.client_id orelse ""),
        }
    }

    fn digest(self: Identity) tokens.SharedTokens.Key {
        var hasher = std.crypto.hash.sha2.Sha256.init(.{});
        self.updateHash(&hasher);
        return hasher.finalResult();
    }

    pub fn clientSecretAlloc(alloc: Allocator, tenant_id: []const u8, client_id: []const u8, secret: []const u8, authority_host: ?[]const u8) !Identity {
        try validateTenant(tenant_id);
        const tenant = try alloc.dupe(u8, tenant_id);
        errdefer alloc.free(tenant);
        const client = try alloc.dupe(u8, client_id);
        errdefer alloc.free(client);
        const owned_secret = try alloc.dupe(u8, secret);
        errdefer alloc.free(owned_secret);
        return .{ .client_secret = .{ .tenant_id = tenant, .client_id = client, .client_secret = owned_secret, .authority_host = try authorityAlloc(alloc, authority_host) } };
    }

    pub fn workloadIdentityAlloc(alloc: Allocator, tenant_id: []const u8, client_id: []const u8, token_file: []const u8, authority_host: ?[]const u8) !Identity {
        try validateTenant(tenant_id);
        const tenant = try alloc.dupe(u8, tenant_id);
        errdefer alloc.free(tenant);
        const client = try alloc.dupe(u8, client_id);
        errdefer alloc.free(client);
        const file = try alloc.dupe(u8, token_file);
        errdefer alloc.free(file);
        return .{ .workload_identity = .{ .tenant_id = tenant, .client_id = client, .token_file = file, .authority_host = try authorityAlloc(alloc, authority_host) } };
    }

    pub fn managedIdentityAlloc(alloc: Allocator, client_id: ?[]const u8) !Identity {
        return .{ .managed_identity = .{ .client_id = if (client_id) |id| try alloc.dupe(u8, id) else null } };
    }
};

pub const updateField = tokens.updateField;

/// The tenant is interpolated into a URL path; admit GUIDs and domain names only.
fn validateTenant(value: []const u8) !void {
    if (value.len == 0 or value.len > 253) return error.InvalidAzureCredentials;
    for (value) |byte| if (!std.ascii.isAlphanumeric(byte) and byte != '-' and byte != '.') return error.InvalidAzureCredentials;
}

/// Client secrets and federated assertions are sent here, so require TLS.
fn authorityAlloc(alloc: Allocator, configured: ?[]const u8) ![]u8 {
    const value = std.mem.trimEnd(u8, configured orelse default_authority_host, "/");
    if (!std.mem.startsWith(u8, value, "https://") or value.len == "https://".len) return error.InvalidAzureCredentials;
    return alloc.dupe(u8, value);
}

pub const TokenRequest = struct {
    /// Null issues a GET with the IMDS `Metadata` header.
    form: ?[]const u8,
    url: []const u8,
};
pub const TokenResponse = struct { status: u16, body: []u8 };
pub const RequestFn = *const fn (?*anyopaque, Allocator, TokenRequest, RequestControl) anyerror!TokenResponse;

const Transport = struct {
    alloc: Allocator,
    io_impl: ?*std.Io.Threaded,
    client: httpx.Client,

    fn create(alloc: Allocator, shared_io: ?std.Io, tls: tokens.TransportPolicy) !*Transport {
        const config = try tls.forIssuer("AZURE");
        const self = try alloc.create(Transport);
        errdefer alloc.destroy(self);
        const io_impl: ?*std.Io.Threaded = if (shared_io == null) blk: {
            const owned = try alloc.create(std.Io.Threaded);
            owned.* = std.Io.Threaded.init(alloc, .{});
            break :blk owned;
        } else null;
        self.* = .{ .alloc = alloc, .io_impl = io_impl, .client = httpx.Client.initWithConfig(alloc, shared_io orelse io_impl.?.io(), config) };
        return self;
    }

    fn destroy(self: *Transport) void {
        self.client.deinit();
        if (self.io_impl) |io_impl| {
            io_impl.deinit();
            self.alloc.destroy(io_impl);
        }
        self.alloc.destroy(self);
    }

    fn request(raw: ?*anyopaque, alloc: Allocator, req: TokenRequest, control: RequestControl) !TokenResponse {
        const self: *Transport = @ptrCast(@alignCast(raw.?));
        const headers: []const [2][]const u8 = if (req.form != null)
            &.{ .{ "Accept", "application/json" }, .{ "Content-Type", "application/x-www-form-urlencoded" } }
        else
            &.{.{ "Metadata", "true" }};
        var response = try self.client.request(if (req.form != null) .POST else .GET, req.url, .{
            .follow_redirects = false,
            .headers = headers,
            .body = req.form,
            // Requesting a token has no server-side effect to duplicate.
            .replay_safe = true,
            .timeout_ms = try control.remainingTimeoutMs(),
            .max_response_size = token_response_limit,
            .cancellation = control.cancellation,
        });
        defer response.deinit();
        return .{ .status = response.status.code, .body = try response.takeBodyAlloc(alloc) };
    }
};

/// Thread-safe cache. One caller refreshes while others keep using a token that
/// is still valid; a failed proactive refresh falls back to that token.
pub const TokenSource = struct {
    alloc: Allocator,
    identity: Identity,
    transport: ?*Transport,
    request_ctx: ?*anyopaque,
    request_fn: RequestFn,
    io: ?std.Io,
    filesystem_io: ?std.Io,
    owned_filesystem_io: ?*std.Io.Threaded = null,
    /// Null when the shared table is full; `own` is used instead.
    shared: ?*TokenSlot = null,
    own: TokenSlot,

    /// Takes ownership of `identity` only on success.
    pub fn create(alloc: Allocator, identity: Identity, network_io: ?std.Io, filesystem_io: ?std.Io) !*TokenSource {
        return createWithTls(alloc, identity, network_io, filesystem_io, .{});
    }

    pub fn createWithTls(alloc: Allocator, identity: Identity, network_io: ?std.Io, filesystem_io: ?std.Io, tls: tokens.TransportPolicy) !*TokenSource {
        const self = try alloc.create(TokenSource);
        errdefer alloc.destroy(self);
        const transport = try Transport.create(alloc, network_io, tls);
        errdefer transport.destroy();
        // A caller-supplied network runtime is not a filesystem authority.
        const owned_fs: ?*std.Io.Threaded = if (filesystem_io == null and network_io != null and identity == .workload_identity) blk: {
            const owned = try alloc.create(std.Io.Threaded);
            owned.* = std.Io.Threaded.init(alloc, .{});
            break :blk owned;
        } else null;
        self.* = .{
            .alloc = alloc,
            .identity = identity,
            .transport = transport,
            .request_ctx = transport,
            .request_fn = Transport.request,
            .io = transport.client.io,
            .filesystem_io = filesystem_io orelse if (owned_fs) |owned| owned.io() else transport.client.io,
            .owned_filesystem_io = owned_fs,
            .shared = tokens.process.acquireForIssuer("azure", identity.digest(), transport.client.config),
            .own = .{ .alloc = alloc },
        };
        return self;
    }

    pub fn destroy(self: *TokenSource) void {
        const alloc = self.alloc;
        if (self.transport) |transport| transport.destroy();
        if (self.owned_filesystem_io) |owned| {
            owned.deinit();
            alloc.destroy(owned);
        }
        if (self.shared) |slot| tokens.process.release(slot);
        self.own.clear();
        self.identity.deinit(alloc);
        alloc.destroy(self);
    }

    pub fn accessTokenAlloc(self: *TokenSource, alloc: Allocator, control: RequestControl) ![]u8 {
        const slot = self.shared orelse &self.own;
        while (true) {
            try control.check();
            {
                slot.lock();
                defer slot.mutex.unlock();
                const now = nowSeconds();
                if (slot.cached) |token| {
                    if (token.expires_at_s > now + refresh_margin_s or (slot.refreshing and token.expires_at_s > now)) return alloc.dupe(u8, token.value);
                }
                if (!slot.refreshing) {
                    slot.refreshing = true;
                    break;
                }
            }
            if (self.io) |io| try io.sleep(.fromMilliseconds(1), .awake) else platform.time.yieldNow();
        }
        defer {
            slot.lock();
            slot.refreshing = false;
            slot.mutex.unlock();
        }
        var minted = self.mint(slot.alloc, control) catch |err| {
            try control.check();
            if (err == error.Cancelled or err == error.Canceled) return err;
            slot.lock();
            defer slot.mutex.unlock();
            if (slot.cached) |token| if (token.expires_at_s > nowSeconds()) return alloc.dupe(u8, token.value);
            return err;
        };
        errdefer minted.deinit(slot.alloc);
        try control.check();
        const result = try alloc.dupe(u8, minted.value);
        errdefer tokens.freeSensitive(alloc, result);
        slot.lock();
        defer slot.mutex.unlock();
        try control.check();
        slot.clear();
        slot.cached = minted;
        return result;
    }

    fn mint(self: *TokenSource, token_alloc: Allocator, control: RequestControl) !AccessToken {
        var arena_state = std.heap.ArenaAllocator.init(self.alloc);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        const request: TokenRequest = switch (self.identity) {
            .managed_identity => |value| .{
                .form = null,
                .url = if (value.client_id) |id|
                    try std.fmt.allocPrint(arena, "{s}{s}&client_id={s}", .{ imds_token_url, try httpx.uri.encode(arena, storage_resource), try httpx.uri.encode(arena, id) })
                else
                    try std.fmt.allocPrint(arena, "{s}{s}", .{ imds_token_url, try httpx.uri.encode(arena, storage_resource) }),
            },
            .client_secret => |value| blk: {
                const secret = try httpx.uri.encode(arena, value.client_secret);
                defer std.crypto.secureZero(u8, secret);
                break :blk .{
                    .url = try tokenUrlAlloc(arena, value.authority_host, value.tenant_id),
                    .form = try std.fmt.allocPrint(arena, "grant_type=client_credentials&client_id={s}&scope={s}&client_secret={s}", .{
                        try httpx.uri.encode(arena, value.client_id), try httpx.uri.encode(arena, storage_scope), secret,
                    }),
                };
            },
            .workload_identity => |value| blk: {
                // Kubernetes rotates the projected token; read it for every exchange.
                const io = self.filesystem_io orelse return error.MissingIoRuntime;
                const raw = std.Io.Dir.cwd().readFileAlloc(io, value.token_file, arena, .limited(1024 * 1024)) catch |err| switch (err) {
                    error.OutOfMemory => return err,
                    else => return error.MissingAzureFederatedToken,
                };
                defer std.crypto.secureZero(u8, raw);
                try control.check();
                const assertion = try httpx.uri.encode(arena, std.mem.trim(u8, raw, &std.ascii.whitespace));
                defer std.crypto.secureZero(u8, assertion);
                break :blk .{
                    .url = try tokenUrlAlloc(arena, value.authority_host, value.tenant_id),
                    .form = try std.fmt.allocPrint(arena, "grant_type=client_credentials&client_id={s}&scope={s}&client_assertion_type={s}&client_assertion={s}", .{
                        try httpx.uri.encode(arena, value.client_id),
                        try httpx.uri.encode(arena, storage_scope),
                        try httpx.uri.encode(arena, "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"),
                        assertion,
                    }),
                };
            },
        };
        defer if (request.form) |form| std.crypto.secureZero(u8, @constCast(form));
        const started = nowSeconds();
        const response = try self.request_fn(self.request_ctx, arena, request, control);
        defer std.crypto.secureZero(u8, response.body);
        try control.check();
        switch (response.status) {
            200 => {},
            400, 401, 403 => return error.AzureAuthenticationFailed,
            // IMDS answers 404/410 while an identity is unassigned or updating.
            404, 410, 429, 500...599 => return error.RemoteUnavailable,
            else => return error.UnexpectedHttpStatus,
        }
        return parseTokenAlloc(token_alloc, response.body, started);
    }
};

fn tokenUrlAlloc(alloc: Allocator, authority_host: []const u8, tenant_id: []const u8) ![]u8 {
    return std.fmt.allocPrint(alloc, "{s}/{s}/oauth2/v2.0/token", .{ authority_host, tenant_id });
}

/// IMDS encodes `expires_in` as a string; the v2.0 endpoint uses a number.
fn parseTokenAlloc(alloc: Allocator, body: []const u8, now_s: u64) !AccessToken {
    const Body = struct { access_token: []const u8, expires_in: std.json.Value };
    var parsed = std.json.parseFromSlice(Body, alloc, body, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidAzureTokenResponse,
    };
    defer parsed.deinit();
    const lifetime: u64 = switch (parsed.value.expires_in) {
        .integer => |value| std.math.cast(u64, value) orelse return error.InvalidAzureTokenResponse,
        .string => |value| std.fmt.parseUnsigned(u64, value, 10) catch return error.InvalidAzureTokenResponse,
        else => return error.InvalidAzureTokenResponse,
    };
    if (parsed.value.access_token.len == 0) return error.InvalidAzureTokenResponse;
    return .{ .value = try alloc.dupe(u8, parsed.value.access_token), .expires_at_s = now_s +| lifetime };
}

fn nowSeconds() u64 {
    return @intCast(@divTrunc(platform.time.realtimeNs(), std.time.ns_per_s));
}

const TestEndpoint = struct {
    calls: usize = 0,
    status: u16 = 200,
    body: []const u8 = "{\"access_token\":\"token-a\",\"expires_in\":3600}",
    url: [512]u8 = undefined,
    url_len: usize = 0,
    form: [2048]u8 = undefined,
    form_len: ?usize = null,

    fn request(raw: ?*anyopaque, alloc: Allocator, req: TokenRequest, _: RequestControl) !TokenResponse {
        const self: *TestEndpoint = @ptrCast(@alignCast(raw.?));
        self.calls += 1;
        @memcpy(self.url[0..req.url.len], req.url);
        self.url_len = req.url.len;
        if (req.form) |form| {
            @memcpy(self.form[0..form.len], form);
            self.form_len = form.len;
        } else self.form_len = null;
        return .{ .status = self.status, .body = try alloc.dupe(u8, self.body) };
    }

    fn source(self: *TestEndpoint, alloc: Allocator, identity: Identity) !*TokenSource {
        const result = try alloc.create(TokenSource);
        result.* = .{ .alloc = alloc, .identity = identity, .transport = null, .request_ctx = self, .request_fn = request, .io = null, .filesystem_io = std.testing.io, .own = .{ .alloc = alloc } };
        return result;
    }
};

test "azure managed identity requests the storage audience and caches the token" {
    const alloc = std.testing.allocator;
    var endpoint: TestEndpoint = .{ .body = "{\"access_token\":\"token-a\",\"expires_in\":\"86399\",\"token_type\":\"Bearer\"}" };
    const source = try endpoint.source(alloc, try Identity.managedIdentityAlloc(alloc, "client-1"));
    defer source.destroy();
    for (0..2) |_| {
        const token = try source.accessTokenAlloc(alloc, .{});
        defer alloc.free(token);
        try std.testing.expectEqualStrings("token-a", token);
    }
    try std.testing.expectEqual(@as(usize, 1), endpoint.calls);
    try std.testing.expect(endpoint.form_len == null);
    try std.testing.expectEqualStrings("http://169.254.169.254/metadata/identity/oauth2/token?api-version=2018-02-01&resource=https%3A%2F%2Fstorage.azure.com%2F&client_id=client-1", endpoint.url[0..endpoint.url_len]);
}

test "azure sources with one identity share a token beyond each source's lifetime" {
    const alloc = std.testing.allocator;
    var table: tokens.SharedTokens = .{};
    defer table.deinit();
    var endpoint: TestEndpoint = .{};
    for (0..3) |_| {
        const source = try endpoint.source(alloc, try Identity.managedIdentityAlloc(alloc, "shared"));
        source.shared = table.acquire(source.identity.digest());
        defer {
            table.release(source.shared.?);
            source.shared = null;
            source.destroy();
        }
        const token = try source.accessTokenAlloc(alloc, .{});
        defer alloc.free(token);
        try std.testing.expectEqualStrings("token-a", token);
    }
    try std.testing.expectEqual(@as(usize, 1), endpoint.calls);

    // Another identity never sees that token.
    const kept = table.acquire((Identity{ .managed_identity = .{ .client_id = @constCast("shared") } }).digest()).?;
    try std.testing.expect(kept.cached != null);
    const other = table.acquire((Identity{ .managed_identity = .{} }).digest()).?;
    try std.testing.expect(other != kept and other.cached == null);
}

test "azure workload identity rereads the rotated federated token and keeps a valid token on refresh failure" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "token", .data = "jwt-one\n" });
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, "token", alloc);
    defer alloc.free(path);
    // Inside the refresh margin, so each call proactively refreshes.
    var endpoint: TestEndpoint = .{ .body = "{\"access_token\":\"short\",\"expires_in\":120}" };
    const source = try endpoint.source(alloc, try Identity.workloadIdentityAlloc(alloc, "tenant-1", "client-1", path, "https://login.example/"));
    defer source.destroy();
    const first = try source.accessTokenAlloc(alloc, .{});
    defer alloc.free(first);
    try std.testing.expectEqualStrings("https://login.example/tenant-1/oauth2/v2.0/token", endpoint.url[0..endpoint.url_len]);
    try std.testing.expect(std.mem.endsWith(u8, endpoint.form[0..endpoint.form_len.?], "&client_assertion=jwt-one"));
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "token", .data = "jwt-two" });
    endpoint.status = 503;
    const second = try source.accessTokenAlloc(alloc, .{});
    defer alloc.free(second);
    try std.testing.expectEqualStrings("short", second);
    try std.testing.expect(std.mem.endsWith(u8, endpoint.form[0..endpoint.form_len.?], "&client_assertion=jwt-two"));
    try std.testing.expectEqual(@as(usize, 2), endpoint.calls);
}

test "azure identities reject unsafe authorities tenants and rejected credentials" {
    const alloc = std.testing.allocator;
    try std.testing.expectError(error.InvalidAzureCredentials, Identity.clientSecretAlloc(alloc, "tenant", "id", "secret", "http://login.example"));
    try std.testing.expectError(error.InvalidAzureCredentials, Identity.clientSecretAlloc(alloc, "../other", "id", "secret", null));
    var endpoint: TestEndpoint = .{ .status = 401, .body = "{}" };
    const source = try endpoint.source(alloc, try Identity.clientSecretAlloc(alloc, "tenant", "id", "s&cret", null));
    defer source.destroy();
    try std.testing.expectError(error.AzureAuthenticationFailed, source.accessTokenAlloc(alloc, .{}));
    try std.testing.expect(std.mem.endsWith(u8, endpoint.form[0..endpoint.form_len.?], "&client_secret=s%26cret"));
}
