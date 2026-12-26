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

const std = @import("std");
const credential_identity = @import("antfly_credentials");
const platform = @import("antfly_platform");
const httpx = @import("httpx");
const tokens = @import("tokens.zig");
const AccessToken = tokens.AccessToken;

const Allocator = std.mem.Allocator;
const asn1_der = std.crypto.Certificate.der;

pub const default_scope = "https://www.googleapis.com/auth/devstorage.full_control";
pub const default_token_uri = "https://oauth2.googleapis.com/token";

pub const HttpMethod = enum {
    GET,
    POST,

    fn toHttpx(self: HttpMethod) httpx.Method {
        return switch (self) {
            .GET => .GET,
            .POST => .POST,
        };
    }
};

pub const HeaderPair = [2][]const u8;

pub const TransportResponse = struct {
    status: u16,
    body: []u8,
    content_type: ?[]u8 = null,

    pub fn deinit(self: *TransportResponse, alloc: Allocator) void {
        tokens.freeSensitive(alloc, self.body);
        if (self.content_type) |value| alloc.free(value);
        self.* = undefined;
    }
};

/// One immutable budget for credential queueing, all exchanges, and the
/// authenticated request. Never store borrowed cancellation in the cache.
pub const RequestControl = struct {
    deadline_ns: ?u64 = null,
    cancellation: ?httpx.CancellationToken = null,

    pub fn fromTimeout(timeout_ms: ?u64, cancellation: ?httpx.CancellationToken) RequestControl {
        return .{
            .deadline_ns = if (timeout_ms) |ms| platform.time.monotonicNs() +| (ms *| std.time.ns_per_ms) else null,
            .cancellation = cancellation,
        };
    }

    pub fn check(self: RequestControl) !void {
        if (self.cancellation) |token| if (token.isCancelled()) return error.Cancelled;
        if (self.deadline_ns) |deadline| if (platform.time.monotonicNs() >= deadline) return error.Timeout;
    }

    pub fn checkFileRead(self: RequestControl, _: std.Io) !void {
        try self.check();
    }

    fn waitForRefresh(self: RequestControl, io: ?std.Io) !void {
        try self.check();
        if (io) |lane| try lane.sleep(.fromMilliseconds(1), .awake) else platform.time.yieldNow();
        try self.check();
    }

    pub fn remainingTimeoutMs(self: RequestControl) !?u64 {
        try self.check();
        const deadline = self.deadline_ns orelse return null;
        return @max(@as(u64, 1), std.math.divCeil(u64, deadline -| platform.time.monotonicNs(), std.time.ns_per_ms) catch 1);
    }
};

const RequestFn = *const fn (?*anyopaque, Allocator, HttpMethod, []const u8, []const HeaderPair, ?[]const u8, ?[]const u8, RequestControl) anyerror!TransportResponse;

const HttpxTransport = struct {
    alloc: Allocator,
    io_impl: ?*std.Io.Threaded,
    client: httpx.Client,

    fn init(alloc: Allocator, shared_io: ?std.Io, tls: tokens.TransportPolicy) !HttpxTransport {
        const config = try tls.forIssuer("GOOGLE");
        const io_impl: ?*std.Io.Threaded = if (shared_io == null) blk: {
            const owned = try alloc.create(std.Io.Threaded);
            owned.* = std.Io.Threaded.init(alloc, .{});
            break :blk owned;
        } else null;
        errdefer if (io_impl) |owned| {
            owned.deinit();
            alloc.destroy(owned);
        };
        return .{
            .alloc = alloc,
            .io_impl = io_impl,
            .client = httpx.Client.initWithConfig(alloc, shared_io orelse io_impl.?.io(), config),
        };
    }

    pub fn deinit(self: *HttpxTransport) void {
        self.client.deinit();
        if (self.io_impl) |io_impl| {
            io_impl.deinit();
            self.alloc.destroy(io_impl);
        }
        self.* = undefined;
    }

    fn request(
        ctx: ?*anyopaque,
        alloc: Allocator,
        method: HttpMethod,
        url: []const u8,
        headers: []const HeaderPair,
        body: ?[]const u8,
        content_type: ?[]const u8,
        control: RequestControl,
    ) !TransportResponse {
        try control.check();
        const self: *HttpxTransport = @ptrCast(@alignCast(ctx.?));

        var request_headers = std.ArrayListUnmanaged(HeaderPair).empty;
        defer request_headers.deinit(alloc);
        try request_headers.appendSlice(alloc, headers);
        if (content_type) |value| try request_headers.append(alloc, .{ "Content-Type", value });

        var response = try self.client.request(method.toHttpx(), url, .{
            .follow_redirects = false,
            .headers = request_headers.items,
            .body = body,
            .timeout_ms = try control.remainingTimeoutMs(),
            .cancellation = control.cancellation,
        });
        defer response.deinit();
        try control.check();

        const response_body = try response.takeBodyAlloc(alloc);
        errdefer tokens.freeSensitive(alloc, response_body);
        return .{
            .status = response.status.code,
            .body = response_body,
            .content_type = if (response.headers.get("Content-Type")) |value| try alloc.dupe(u8, value) else null,
        };
    }
};

test "google auth transport borrows a shared io runtime" {
    const alloc = std.testing.allocator;
    var shared = std.Io.Threaded.init(alloc, .{});
    defer shared.deinit();
    var transport = try HttpxTransport.init(alloc, shared.io(), .{});
    defer transport.deinit();
    try std.testing.expect(transport.io_impl == null);

    var fallback = try HttpxTransport.init(alloc, null, .{});
    defer fallback.deinit();
    try std.testing.expect(fallback.io_impl != null);
    try std.testing.expect(fallback.client.io.userdata == @as(?*anyopaque, @ptrCast(fallback.io_impl.?)));
}

test "google auth owns a filesystem fallback for a network-only authority" {
    const alloc = std.testing.allocator;
    var network_impl = std.Io.Threaded.init(alloc, .{});
    defer network_impl.deinit();
    const network_io = network_impl.io();

    const cfg = try metadataConfigAlloc(alloc, default_scope);
    var source = try CachedTokenSource.initWithAuthorities(alloc, cfg, network_io, null);
    defer source.deinit();
    try std.testing.expect(source.owned_httpx.?.io_impl == null);
    try std.testing.expect(source.owned_filesystem_io != null);
    try std.testing.expect(source.io.?.userdata == network_io.userdata);
    try std.testing.expect(source.filesystem_io.?.userdata != network_io.userdata);

    const compatible_cfg = try metadataConfigAlloc(alloc, default_scope);
    var compatible = try CachedTokenSource.initWithIo(alloc, compatible_cfg, network_io);
    defer compatible.deinit();
    try std.testing.expect(compatible.owned_filesystem_io == null);
    try std.testing.expect(compatible.filesystem_io.?.userdata == network_io.userdata);
}

pub const ServiceAccount = struct {
    project_id: ?[]u8 = null,
    private_key_id: ?[]u8 = null,
    private_key_pem: []u8,
    client_email: []u8,
    token_uri: []u8,

    pub fn deinit(self: *ServiceAccount, alloc: Allocator) void {
        if (self.project_id) |value| alloc.free(value);
        if (self.private_key_id) |value| alloc.free(value);
        tokens.freeSensitive(alloc, self.private_key_pem);
        alloc.free(self.client_email);
        alloc.free(self.token_uri);
        self.* = undefined;
    }
};

pub const AuthorizedUser = struct {
    client_id: []u8,
    client_secret: []u8,
    refresh_token: []u8,
    token_uri: []u8,
    quota_project_id: ?[]u8 = null,

    pub fn deinit(self: *AuthorizedUser, alloc: Allocator) void {
        alloc.free(self.client_id);
        tokens.freeSensitive(alloc, self.client_secret);
        tokens.freeSensitive(alloc, self.refresh_token);
        alloc.free(self.token_uri);
        if (self.quota_project_id) |value| alloc.free(value);
        self.* = undefined;
    }
};

pub const ExternalAccount = struct {
    audience: []u8,
    subject_token_type: []u8,
    token_url: []u8,
    subject_token_file: ?[]u8 = null,
    subject_token_url: ?[]u8 = null,
    subject_token_headers: []HeaderPair = &.{},
    subject_token_field: ?[]u8 = null,
    service_account_impersonation_url: ?[]u8 = null,
    quota_project_id: ?[]u8 = null,

    pub fn deinit(self: *ExternalAccount, alloc: Allocator) void {
        alloc.free(self.audience);
        alloc.free(self.subject_token_type);
        alloc.free(self.token_url);
        if (self.subject_token_file) |value| alloc.free(value);
        if (self.subject_token_url) |value| alloc.free(value);
        for (self.subject_token_headers) |header| {
            alloc.free(header[0]);
            alloc.free(header[1]);
        }
        if (self.subject_token_headers.len > 0) alloc.free(self.subject_token_headers);
        if (self.subject_token_field) |value| alloc.free(value);
        if (self.service_account_impersonation_url) |value| alloc.free(value);
        if (self.quota_project_id) |value| alloc.free(value);
        self.* = undefined;
    }
};

pub const MetadataCredentials = struct {
    token_url: []u8,
    project_id_url: []u8,

    pub fn deinit(self: *MetadataCredentials, alloc: Allocator) void {
        alloc.free(self.token_url);
        alloc.free(self.project_id_url);
        self.* = undefined;
    }
};

pub const Credentials = union(enum) {
    service_account: ServiceAccount,
    authorized_user: AuthorizedUser,
    external_account: ExternalAccount,
    metadata: MetadataCredentials,

    pub fn deinit(self: *Credentials, alloc: Allocator) void {
        switch (self.*) {
            inline else => |*value| value.deinit(alloc),
        }
        self.* = undefined;
    }
};

pub const Config = struct {
    credentials: Credentials,
    scope: []u8,
    issuer_tls: tokens.TransportPolicy = .{},

    pub fn deinit(self: *Config, alloc: Allocator) void {
        self.credentials.deinit(alloc);
        alloc.free(self.scope);
        self.* = undefined;
    }

    /// Digest of everything that decides which token these credentials yield.
    fn digest(self: Config) tokens.SharedTokens.Key {
        var hasher = std.crypto.hash.sha2.Sha256.init(.{});
        tokens.updateField(&hasher, @tagName(self.credentials));
        switch (self.credentials) {
            inline else => |value| inline for (@typeInfo(@TypeOf(value)).@"struct".field_names) |name| {
                const field = @field(value, name);
                switch (@TypeOf(field)) {
                    []u8 => tokens.updateField(&hasher, field),
                    ?[]u8 => {
                        hasher.update(&.{@intFromBool(field != null)});
                        tokens.updateField(&hasher, field orelse "");
                    },
                    []HeaderPair => {
                        hasher.update(std.mem.asBytes(&field.len));
                        for (field) |pair| for (pair) |part| tokens.updateField(&hasher, part);
                    },
                    else => @compileError("unhashed credential field " ++ name),
                }
            },
        }
        tokens.updateField(&hasher, self.scope);
        return hasher.finalResult();
    }

    pub fn projectId(self: Config) ?[]const u8 {
        return switch (self.credentials) {
            .service_account => |account| account.project_id,
            .authorized_user, .external_account, .metadata => null,
        };
    }
};

pub const CachedTokenSource = struct {
    alloc: Allocator,
    cfg: Config,
    request_ctx: ?*anyopaque,
    request_fn: RequestFn,
    owned_httpx: ?*HttpxTransport,
    owned_filesystem_io: ?*std.Io.Threaded,
    /// Network authority also used for cancellable refresh contention waits.
    io: ?std.Io,
    /// Filesystem authority for ADC and external-account subject-token files.
    filesystem_io: ?std.Io,
    /// Process-wide slot after `shareToken`; `own` is used without one.
    shared: ?*tokens.TokenSlot = null,
    own: tokens.TokenSlot,

    pub fn init(alloc: Allocator, cfg: Config) !CachedTokenSource {
        return try initWithAuthorities(alloc, cfg, null, null);
    }

    pub fn initWithIo(alloc: Allocator, cfg: Config, shared_io: ?std.Io) !CachedTokenSource {
        return try initWithAuthorities(alloc, cfg, shared_io, shared_io);
    }

    pub fn initWithAuthorities(
        alloc: Allocator,
        cfg: Config,
        network_io: ?std.Io,
        filesystem_io: ?std.Io,
    ) !CachedTokenSource {
        const transport = try alloc.create(HttpxTransport);
        errdefer alloc.destroy(transport);
        transport.* = try HttpxTransport.init(alloc, network_io, cfg.issuer_tls);
        errdefer transport.deinit();
        const owned_filesystem_io: ?*std.Io.Threaded = if (filesystem_io == null and network_io != null) blk: {
            const owned = try alloc.create(std.Io.Threaded);
            owned.* = std.Io.Threaded.init(alloc, .{});
            break :blk owned;
        } else null;
        return .{
            .alloc = alloc,
            .cfg = cfg,
            .request_ctx = transport,
            .request_fn = HttpxTransport.request,
            .owned_httpx = transport,
            .owned_filesystem_io = owned_filesystem_io,
            .io = transport.client.io,
            .own = .{ .alloc = alloc },
            .filesystem_io = filesystem_io orelse if (owned_filesystem_io) |owned| owned.io() else transport.client.io,
        };
    }

    pub fn initWithRequestFn(
        alloc: Allocator,
        cfg: Config,
        request_ctx: ?*anyopaque,
        request_fn: RequestFn,
    ) CachedTokenSource {
        return .{
            .alloc = alloc,
            .cfg = cfg,
            .request_ctx = request_ctx,
            .request_fn = request_fn,
            .owned_httpx = null,
            .owned_filesystem_io = null,
            .io = null,
            .filesystem_io = null,
            .own = .{ .alloc = alloc },
        };
    }

    pub fn deinit(self: *CachedTokenSource) void {
        if (self.owned_httpx) |transport| {
            transport.deinit();
            self.alloc.destroy(transport);
        }
        if (self.owned_filesystem_io) |owned| {
            owned.deinit();
            self.alloc.destroy(owned);
        }
        if (self.shared) |shared| tokens.process.release(shared);
        self.own.clear();
        self.cfg.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn authorizationValueAlloc(self: *CachedTokenSource, alloc: Allocator) ![]u8 {
        return self.authorizationValueAllocWithControl(alloc, .{});
    }

    pub fn authorizationValueAllocWithControl(self: *CachedTokenSource, alloc: Allocator, control: RequestControl) ![]u8 {
        const token = try self.accessTokenAllocWithControl(alloc, control);
        defer tokens.freeSensitive(alloc, token);
        return try std.fmt.allocPrint(alloc, "Bearer {s}", .{token});
    }

    pub fn accessTokenAlloc(self: *CachedTokenSource, alloc: Allocator) ![]u8 {
        return self.accessTokenAllocWithControl(alloc, .{});
    }

    /// Reuse the token of any other source in this process with the same
    /// credentials, scope and issuer policy. Private CA sources use their
    /// own cache. Call before the first token request.
    pub fn shareToken(self: *CachedTokenSource) void {
        self.shareTokenIn(&tokens.process);
    }

    fn shareTokenIn(self: *CachedTokenSource, table: *tokens.SharedTokens) void {
        std.debug.assert(self.shared == null and self.own.cached == null);
        self.shared = if (self.owned_httpx) |transport|
            table.acquireForIssuer("google", self.cfg.digest(), transport.client.config)
        else
            table.acquire(self.cfg.digest());
    }

    fn lockForRequest(self: *CachedTokenSource, slot: *tokens.TokenSlot, control: RequestControl) !void {
        while (!slot.mutex.tryLock()) try control.waitForRefresh(self.io);
    }

    fn finishRefresh(slot: *tokens.TokenSlot) void {
        slot.lock();
        slot.refreshing = false;
        slot.mutex.unlock();
    }

    pub fn accessTokenAllocWithControl(self: *CachedTokenSource, alloc: Allocator, control: RequestControl) ![]u8 {
        const slot = self.shared orelse &self.own;
        while (true) {
            try control.check();
            try self.lockForRequest(slot, control);
            const now = nowSeconds();
            if (slot.cached) |token| {
                if (token.expires_at_s > now + 30 or (slot.refreshing and token.expires_at_s > now)) {
                    const result = alloc.dupe(u8, token.value) catch |err| {
                        slot.mutex.unlock();
                        return err;
                    };
                    slot.mutex.unlock();
                    errdefer tokens.freeSensitive(alloc, result);
                    try control.check();
                    return result;
                }
            }
            if (slot.refreshing) {
                slot.mutex.unlock();
                try control.waitForRefresh(self.io);
                continue;
            }
            slot.refreshing = true;
            slot.mutex.unlock();
            break;
        }
        // One caller refreshes while followers can still borrow a valid token.
        defer finishRefresh(slot);
        var minted = self.mintTokenAlloc(slot.alloc, nowSeconds(), control) catch |err| {
            try control.check();
            if (err == error.Cancelled or err == error.Canceled) return err;
            slot.lock();
            const fallback: ?[]u8 = if (slot.cached) |token| blk: {
                if (token.expires_at_s <= nowSeconds()) break :blk null;
                break :blk alloc.dupe(u8, token.value) catch |allocation_error| {
                    slot.mutex.unlock();
                    return allocation_error;
                };
            } else null;
            slot.mutex.unlock();
            if (fallback) |result| {
                errdefer tokens.freeSensitive(alloc, result);
                try control.check();
                return result;
            }
            return err;
        };
        errdefer minted.deinit(slot.alloc);
        try control.check();
        // Allocate and validate the caller's copy before publishing the cache.
        const result = try alloc.dupe(u8, minted.value);
        errdefer tokens.freeSensitive(alloc, result);
        try self.lockForRequest(slot, control);
        defer slot.mutex.unlock();
        try control.check();
        if (slot.cached) |*existing| existing.deinit(slot.alloc);
        slot.cached = minted;
        return result;
    }

    fn mintTokenAlloc(self: *CachedTokenSource, alloc: Allocator, now_s: u64, control: RequestControl) !AccessToken {
        return switch (self.cfg.credentials) {
            .service_account => |account| try self.mintServiceAccountTokenAlloc(alloc, account, now_s, control),
            .authorized_user => |user| try self.mintAuthorizedUserTokenAlloc(alloc, user, now_s, control),
            .external_account => |account| try self.mintExternalAccountTokenAlloc(alloc, account, now_s, control),
            .metadata => |metadata| try self.mintMetadataTokenAlloc(alloc, metadata, now_s, control),
        };
    }

    fn mintServiceAccountTokenAlloc(self: *CachedTokenSource, alloc: Allocator, account: ServiceAccount, now_s: u64, control: RequestControl) !AccessToken {
        const assertion = try signedJwtAssertionAlloc(alloc, account, self.cfg.scope, now_s);
        defer tokens.freeSensitive(alloc, assertion);

        const grant_type = try httpx.uri.encode(alloc, "urn:ietf:params:oauth:grant-type:jwt-bearer");
        defer alloc.free(grant_type);
        const assertion_encoded = try httpx.uri.encode(alloc, assertion);
        defer tokens.freeSensitive(alloc, assertion_encoded);
        const body = try std.fmt.allocPrint(alloc, "grant_type={s}&assertion={s}", .{ grant_type, assertion_encoded });
        defer tokens.freeSensitive(alloc, body);

        const headers = [_]HeaderPair{
            .{ "Accept", "application/json" },
        };
        var response = try self.requestWithControl(
            alloc,
            .POST,
            account.token_uri,
            &headers,
            body,
            "application/x-www-form-urlencoded",
            control,
        );
        defer response.deinit(alloc);

        switch (response.status) {
            200 => {},
            else => return error.UnexpectedHttpStatus,
        }

        const parsed = try std.json.parseFromSlice(TokenResponseBody, alloc, response.body, .{});
        defer parsed.deinit();

        return .{
            .value = try alloc.dupe(u8, parsed.value.access_token),
            .expires_at_s = now_s + parsed.value.expires_in -| 30,
        };
    }

    fn mintAuthorizedUserTokenAlloc(self: *CachedTokenSource, alloc: Allocator, user: AuthorizedUser, now_s: u64, control: RequestControl) !AccessToken {
        const client_id = try httpx.uri.encode(alloc, user.client_id);
        defer alloc.free(client_id);
        const client_secret = try httpx.uri.encode(alloc, user.client_secret);
        defer tokens.freeSensitive(alloc, client_secret);
        const refresh_token = try httpx.uri.encode(alloc, user.refresh_token);
        defer tokens.freeSensitive(alloc, refresh_token);
        const body = try std.fmt.allocPrint(
            alloc,
            "grant_type=refresh_token&client_id={s}&client_secret={s}&refresh_token={s}",
            .{ client_id, client_secret, refresh_token },
        );
        defer tokens.freeSensitive(alloc, body);
        return try self.exchangeTokenRequestAlloc(alloc, user.token_uri, &.{.{ "Accept", "application/json" }}, body, now_s, control);
    }

    fn mintMetadataTokenAlloc(self: *CachedTokenSource, alloc: Allocator, metadata: MetadataCredentials, now_s: u64, control: RequestControl) !AccessToken {
        var response = try self.requestWithControl(
            alloc,
            .GET,
            metadata.token_url,
            &.{.{ "Metadata-Flavor", "Google" }},
            null,
            null,
            control,
        );
        defer response.deinit(alloc);
        if (response.status != 200) return error.UnexpectedHttpStatus;
        return try parseAccessTokenResponseAlloc(alloc, response.body, now_s);
    }

    fn mintExternalAccountTokenAlloc(self: *CachedTokenSource, alloc: Allocator, account: ExternalAccount, now_s: u64, control: RequestControl) !AccessToken {
        const subject_token = try self.externalSubjectTokenAlloc(alloc, account, control);
        defer tokens.freeSensitive(alloc, subject_token);
        const audience = try httpx.uri.encode(alloc, account.audience);
        defer alloc.free(audience);
        const subject_token_type = try httpx.uri.encode(alloc, account.subject_token_type);
        defer alloc.free(subject_token_type);
        const subject = try httpx.uri.encode(alloc, subject_token);
        defer tokens.freeSensitive(alloc, subject);
        const scope = try httpx.uri.encode(alloc, self.cfg.scope);
        defer alloc.free(scope);
        const body = try std.fmt.allocPrint(
            alloc,
            "grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Atoken-exchange&audience={s}&requested_token_type=urn%3Aietf%3Aparams%3Aoauth%3Atoken-type%3Aaccess_token&subject_token={s}&subject_token_type={s}&scope={s}",
            .{ audience, subject, subject_token_type, scope },
        );
        defer tokens.freeSensitive(alloc, body);
        var federated = try self.exchangeTokenRequestAlloc(alloc, account.token_url, &.{.{ "Accept", "application/json" }}, body, now_s, control);
        if (account.service_account_impersonation_url == null) return federated;
        defer federated.deinit(alloc);

        const authorization = try std.fmt.allocPrint(alloc, "Bearer {s}", .{federated.value});
        defer tokens.freeSensitive(alloc, authorization);
        const impersonation_body = try std.json.Stringify.valueAlloc(alloc, .{
            .scope = &.{self.cfg.scope},
            .lifetime = "3600s",
        }, .{});
        defer alloc.free(impersonation_body);
        var response = try self.requestWithControl(
            alloc,
            .POST,
            account.service_account_impersonation_url.?,
            &.{ .{ "Accept", "application/json" }, .{ "Authorization", authorization } },
            impersonation_body,
            "application/json",
            control,
        );
        defer response.deinit(alloc);
        if (response.status != 200) return error.UnexpectedHttpStatus;
        const ImpersonationResponse = struct { accessToken: []const u8 };
        const parsed = try std.json.parseFromSlice(ImpersonationResponse, alloc, response.body, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        return .{ .value = try alloc.dupe(u8, parsed.value.accessToken), .expires_at_s = now_s + 3300 };
    }

    fn exchangeTokenRequestAlloc(
        self: *CachedTokenSource,
        alloc: Allocator,
        url: []const u8,
        headers: []const HeaderPair,
        body: []const u8,
        now_s: u64,
        control: RequestControl,
    ) !AccessToken {
        var response = try self.requestWithControl(alloc, .POST, url, headers, body, "application/x-www-form-urlencoded", control);
        defer response.deinit(alloc);
        if (response.status != 200) return error.UnexpectedHttpStatus;
        return try parseAccessTokenResponseAlloc(alloc, response.body, now_s);
    }

    fn requestWithControl(self: *CachedTokenSource, alloc: Allocator, method: HttpMethod, url: []const u8, headers: []const HeaderPair, body: ?[]const u8, content_type: ?[]const u8, control: RequestControl) !TransportResponse {
        try control.check();
        var response = try self.request_fn(self.request_ctx, alloc, method, url, headers, body, content_type, control);
        errdefer response.deinit(alloc);
        try control.check();
        return response;
    }

    fn externalSubjectTokenAlloc(self: *CachedTokenSource, alloc: Allocator, account: ExternalAccount, control: RequestControl) ![]u8 {
        try control.check();
        const raw = if (account.subject_token_file) |path| blk: {
            const io = self.filesystem_io orelse return error.MissingIoRuntime;
            break :blk try credential_identity.controlled_file.readAlloc(alloc, io, path, 1024 * 1024, control);
        } else if (account.subject_token_url) |url| blk: {
            var response = try self.requestWithControl(
                alloc,
                .GET,
                url,
                account.subject_token_headers,
                null,
                null,
                control,
            );
            defer response.deinit(alloc);
            if (response.status != 200) return error.UnexpectedHttpStatus;
            break :blk try alloc.dupe(u8, response.body);
        } else return error.MissingSubjectTokenSource;
        defer tokens.freeSensitive(alloc, raw);
        try control.check();
        if (account.subject_token_field) |field| {
            var parsed = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{});
            defer parsed.deinit();
            if (parsed.value != .object) return error.InvalidSubjectToken;
            const value = parsed.value.object.get(field) orelse return error.InvalidSubjectToken;
            if (value != .string) return error.InvalidSubjectToken;
            return try alloc.dupe(u8, value.string);
        }
        return try alloc.dupe(u8, std.mem.trim(u8, raw, &std.ascii.whitespace));
    }
};

/// Runtime-owned cache for ADC token sources. A source is keyed by credential
/// identity and scope; each source already serializes refreshes and retains a
/// still-valid token when a proactive refresh transiently fails.
pub const CredentialManager = struct {
    alloc: Allocator,
    io: std.Io,
    mutex: std.Io.Mutex = .init,
    sources: std.AutoHashMapUnmanaged(
        [std.crypto.hash.sha2.Sha256.digest_length]u8,
        // A null entry reserves this key while its owner discovers credentials.
        ?*CachedTokenSource,
    ) = .empty,

    pub fn init(alloc: Allocator, io: std.Io) CredentialManager {
        return .{ .alloc = alloc, .io = io };
    }

    pub fn deinit(self: *CredentialManager) void {
        self.mutex.lockUncancelable(self.io);
        var it = self.sources.iterator();
        while (it.next()) |entry| {
            const source = entry.value_ptr.*.?;
            source.deinit();
            self.alloc.destroy(source);
        }
        self.sources.deinit(self.alloc);
        self.mutex.unlock(self.io);
        self.* = undefined;
    }

    pub fn tokenSource(
        self: *CredentialManager,
        credentials_path: ?[]const u8,
        scope: []const u8,
    ) !*CachedTokenSource {
        return self.tokenSourceWithControl(credentials_path, scope, .{});
    }

    pub fn tokenSourceWithControl(self: *CredentialManager, credentials_path: ?[]const u8, scope: []const u8, control: RequestControl) !*CachedTokenSource {
        try control.check();
        const key = credentialSourceCacheKey(credentials_path, scope);
        while (true) {
            while (!self.mutex.tryLock()) try control.waitForRefresh(self.io);
            if (self.sources.get(key)) |slot| {
                self.mutex.unlock(self.io);
                if (slot) |source| {
                    try control.check();
                    return source;
                }
                try control.waitForRefresh(self.io);
                continue;
            }
            self.sources.putNoClobber(self.alloc, key, null) catch |err| {
                self.mutex.unlock(self.io);
                return err;
            };
            self.mutex.unlock(self.io);
            break;
        }

        const source = self.loadSource(credentials_path, scope, control) catch |err| {
            self.mutex.lockUncancelable(self.io);
            const removed = self.sources.remove(key);
            std.debug.assert(removed);
            self.mutex.unlock(self.io);
            return err;
        };
        self.mutex.lockUncancelable(self.io);
        self.sources.getPtr(key).?.* = source;
        self.mutex.unlock(self.io);
        try control.check();
        return source;
    }

    fn loadSource(self: *CredentialManager, credentials_path: ?[]const u8, scope: []const u8, control: RequestControl) !*CachedTokenSource {
        try control.check();
        var cfg = (if (credentials_path) |path|
            configFromFileAllocWithIoAndControl(self.alloc, path, scope, null, control)
        else
            configFromEnvWithIoAndControlAlloc(self.alloc, scope, null, control)) catch |err| {
            try control.check();
            return switch (@as(anyerror, err)) {
                error.OutOfMemory, error.Cancelled, error.Canceled, error.Timeout => err,
                else => error.MissingGoogleCredentials,
            };
        };
        errdefer cfg.deinit(self.alloc);
        try control.check();
        const source = try self.alloc.create(CachedTokenSource);
        errdefer self.alloc.destroy(source);
        source.* = try CachedTokenSource.initWithIo(self.alloc, cfg, self.io);
        return source;
    }
};

/// Build a typed, fixed-size credential-source key. The shared identity keeps
/// ADC cache behavior aligned with Vertex execution/cache partitioning.
fn credentialSourceCacheKey(
    credentials_path: ?[]const u8,
    scope: []const u8,
) [std.crypto.hash.sha2.Sha256.digest_length]u8 {
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    credential_identity.CredentialSourceIdentity.googleAdc(credentials_path).updateHash(&hasher);
    credential_identity.updateField(&hasher, scope);
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    hasher.final(&digest);
    return digest;
}

pub fn testCredentialSourceCacheKeys() !void {
    const default_adc = credentialSourceCacheKey(null, "scope");
    const sentinel_file = credentialSourceCacheKey("<default-adc>", "scope");
    const ordinary_file = credentialSourceCacheKey("credentials.json", "scope");
    const other_scope = credentialSourceCacheKey(null, "other-scope");

    try std.testing.expect(!std.mem.eql(u8, &default_adc, &sentinel_file));
    try std.testing.expect(!std.mem.eql(u8, &default_adc, &ordinary_file));
    try std.testing.expect(!std.mem.eql(u8, &sentinel_file, &ordinary_file));
    try std.testing.expect(!std.mem.eql(u8, &default_adc, &other_scope));
}

test "google credential cache keys distinguish default ADC from every file path" {
    try testCredentialSourceCacheKeys();
}

test "google credential manager releases its mutex before invalidation" {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var manager = CredentialManager.init(std.testing.allocator, io_impl.io());
    manager.deinit();
}

test "google credential discovery elects one loader per path and scope" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "adc.json", .data =
        \\{"type":"authorized_user","client_id":"client","client_secret":"secret","refresh_token":"refresh"}
    });
    const path = try tmp.dir.realPathFileAlloc(io, "adc.json", a);
    defer a.free(path);
    var manager = CredentialManager.init(a, io);
    defer manager.deinit();

    const Gate = struct {
        checked: usize = 0,
        entered: std.Io.Event = .unset,
        release: std.Io.Event = .unset,
        fn cancel(raw: *const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.checked += 1;
            if (self.checked == 1) return false;
            self.entered.set(std.testing.io);
            self.release.waitUncancelable(std.testing.io);
            return true;
        }
    };
    var gate: Gate = .{};
    var leader = try io.concurrent(CredentialManager.tokenSourceWithControl, .{ &manager, path, default_scope, RequestControl{
        .cancellation = .{ .ptr = &gate, .is_cancelled_fn = Gate.cancel },
    } });
    defer _ = leader.cancel(io) catch {};
    defer gate.release.set(io);
    try gate.entered.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(2), .clock = .awake } });
    try std.testing.expectError(error.Timeout, manager.tokenSourceWithControl(path, default_scope, RequestControl.fromTimeout(10, null)));
    _ = try manager.tokenSource(path, "other");
    gate.release.set(io);
    try std.testing.expectError(error.Cancelled, leader.await(io));
    const retried = try manager.tokenSource(path, default_scope);
    try std.testing.expectEqual(retried, try manager.tokenSource(path, default_scope));
}

const ServiceAccountJson = struct {
    type: ?[]const u8 = null,
    project_id: ?[]const u8 = null,
    private_key_id: ?[]const u8 = null,
    private_key: []const u8,
    client_email: []const u8,
    token_uri: ?[]const u8 = null,
};

const AuthorizedUserJson = struct {
    client_id: []const u8,
    client_secret: []const u8,
    refresh_token: []const u8,
    token_uri: ?[]const u8 = null,
    quota_project_id: ?[]const u8 = null,
};

const ExternalAccountJson = struct {
    audience: []const u8,
    subject_token_type: []const u8,
    token_url: []const u8,
    service_account_impersonation_url: ?[]const u8 = null,
    quota_project_id: ?[]const u8 = null,
    credential_source: struct {
        file: ?[]const u8 = null,
        url: ?[]const u8 = null,
        headers: ?std.json.Value = null,
        format: ?struct {
            type: ?[]const u8 = null,
            subject_token_field_name: ?[]const u8 = null,
        } = null,
    },
};

const TokenResponseBody = struct {
    access_token: []const u8,
    expires_in: u64,
    token_type: ?[]const u8 = null,
};

fn parseAccessTokenResponseAlloc(alloc: Allocator, body: []const u8, now_s: u64) !AccessToken {
    const parsed = try std.json.parseFromSlice(TokenResponseBody, alloc, body, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    return .{
        .value = try alloc.dupe(u8, parsed.value.access_token),
        .expires_at_s = now_s + parsed.value.expires_in -| 30,
    };
}

pub fn configFromServiceAccountAlloc(alloc: Allocator, service_account: ServiceAccount, scope: []const u8) !Config {
    return .{
        .credentials = .{ .service_account = service_account },
        .scope = try alloc.dupe(u8, scope),
    };
}

fn configFromAuthorizedUserJsonAlloc(alloc: Allocator, raw: []const u8, scope: []const u8) !Config {
    var parsed = try std.json.parseFromSlice(AuthorizedUserJson, alloc, raw, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    const client_id = try alloc.dupe(u8, parsed.value.client_id);
    errdefer alloc.free(client_id);
    const client_secret = try alloc.dupe(u8, parsed.value.client_secret);
    errdefer tokens.freeSensitive(alloc, client_secret);
    const refresh_token = try alloc.dupe(u8, parsed.value.refresh_token);
    errdefer tokens.freeSensitive(alloc, refresh_token);
    const token_uri = try alloc.dupe(u8, parsed.value.token_uri orelse default_token_uri);
    errdefer alloc.free(token_uri);
    const quota_project_id = if (parsed.value.quota_project_id) |value| try alloc.dupe(u8, value) else null;
    errdefer if (quota_project_id) |value| alloc.free(value);
    const owned_scope = try alloc.dupe(u8, scope);
    errdefer alloc.free(owned_scope);
    return .{
        .credentials = .{ .authorized_user = .{
            .client_id = client_id,
            .client_secret = client_secret,
            .refresh_token = refresh_token,
            .token_uri = token_uri,
            .quota_project_id = quota_project_id,
        } },
        .scope = owned_scope,
    };
}

fn configFromExternalAccountJsonAlloc(alloc: Allocator, raw: []const u8, scope: []const u8) !Config {
    var parsed = try std.json.parseFromSlice(ExternalAccountJson, alloc, raw, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    const source = parsed.value.credential_source;
    if ((source.file == null) == (source.url == null)) return error.InvalidExternalAccount;
    if (source.format) |format| {
        if (format.type) |format_type| {
            if (!std.mem.eql(u8, format_type, "text") and !std.mem.eql(u8, format_type, "json")) return error.InvalidExternalAccount;
        }
    }
    const audience = try alloc.dupe(u8, parsed.value.audience);
    errdefer alloc.free(audience);
    const subject_token_type = try alloc.dupe(u8, parsed.value.subject_token_type);
    errdefer alloc.free(subject_token_type);
    const token_url = try alloc.dupe(u8, parsed.value.token_url);
    errdefer alloc.free(token_url);
    const subject_token_file = if (source.file) |value| try alloc.dupe(u8, value) else null;
    errdefer if (subject_token_file) |value| alloc.free(value);
    const subject_token_url = if (source.url) |value| try alloc.dupe(u8, value) else null;
    errdefer if (subject_token_url) |value| alloc.free(value);
    const subject_token_headers = try externalAccountHeadersAlloc(alloc, source.headers);
    errdefer freeHeaderPairs(alloc, subject_token_headers);
    const subject_token_field = if (source.format) |format| if (format.subject_token_field_name) |value| try alloc.dupe(u8, value) else null else null;
    errdefer if (subject_token_field) |value| alloc.free(value);
    const impersonation_url = if (parsed.value.service_account_impersonation_url) |value| try alloc.dupe(u8, value) else null;
    errdefer if (impersonation_url) |value| alloc.free(value);
    const quota_project_id = if (parsed.value.quota_project_id) |value| try alloc.dupe(u8, value) else null;
    errdefer if (quota_project_id) |value| alloc.free(value);
    const owned_scope = try alloc.dupe(u8, scope);
    errdefer alloc.free(owned_scope);
    return .{
        .credentials = .{ .external_account = .{
            .audience = audience,
            .subject_token_type = subject_token_type,
            .token_url = token_url,
            .subject_token_file = subject_token_file,
            .subject_token_url = subject_token_url,
            .subject_token_headers = subject_token_headers,
            .subject_token_field = subject_token_field,
            .service_account_impersonation_url = impersonation_url,
            .quota_project_id = quota_project_id,
        } },
        .scope = owned_scope,
    };
}

fn externalAccountHeadersAlloc(alloc: Allocator, maybe_value: ?std.json.Value) ![]HeaderPair {
    const value = maybe_value orelse return &.{};
    if (value != .object) return error.InvalidExternalAccount;
    if (value.object.count() == 0) return &.{};
    const headers = try alloc.alloc(HeaderPair, value.object.count());
    errdefer alloc.free(headers);
    var initialized: usize = 0;
    errdefer for (headers[0..initialized]) |header| {
        alloc.free(header[0]);
        alloc.free(header[1]);
    };
    var it = value.object.iterator();
    while (it.next()) |entry| {
        if (entry.value_ptr.* != .string) return error.InvalidExternalAccount;
        headers[initialized] = try dupeHeaderPairAlloc(alloc, entry.key_ptr.*, entry.value_ptr.string);
        initialized += 1;
    }
    return headers;
}

fn dupeHeaderPairAlloc(alloc: Allocator, name: []const u8, value: []const u8) !HeaderPair {
    const owned_name = try alloc.dupe(u8, name);
    errdefer alloc.free(owned_name);
    return .{ owned_name, try alloc.dupe(u8, value) };
}

fn freeHeaderPairs(alloc: Allocator, headers: []HeaderPair) void {
    for (headers) |header| {
        alloc.free(header[0]);
        alloc.free(header[1]);
    }
    if (headers.len > 0) alloc.free(headers);
}

fn metadataConfigAlloc(alloc: Allocator, scope: []const u8) !Config {
    const host = (try envOwned(alloc, "GCE_METADATA_HOST")) orelse try alloc.dupe(u8, "metadata.google.internal");
    defer alloc.free(host);
    const token_url = try std.fmt.allocPrint(alloc, "http://{s}/computeMetadata/v1/instance/service-accounts/default/token", .{host});
    errdefer alloc.free(token_url);
    const project_id_url = try std.fmt.allocPrint(alloc, "http://{s}/computeMetadata/v1/project/project-id", .{host});
    errdefer alloc.free(project_id_url);
    const owned_scope = try alloc.dupe(u8, scope);
    errdefer alloc.free(owned_scope);
    return .{
        .credentials = .{ .metadata = .{
            .token_url = token_url,
            .project_id_url = project_id_url,
        } },
        .scope = owned_scope,
    };
}

pub fn parseServiceAccountJsonAlloc(alloc: Allocator, raw: []const u8) !ServiceAccount {
    var parsed = try std.json.parseFromSlice(ServiceAccountJson, alloc, raw, .{});
    defer parsed.deinit();
    const project_id = if (parsed.value.project_id) |value| try alloc.dupe(u8, value) else null;
    errdefer if (project_id) |value| alloc.free(value);
    const private_key_id = if (parsed.value.private_key_id) |value| try alloc.dupe(u8, value) else null;
    errdefer if (private_key_id) |value| alloc.free(value);
    const private_key_pem = try alloc.dupe(u8, parsed.value.private_key);
    errdefer tokens.freeSensitive(alloc, private_key_pem);
    const client_email = try alloc.dupe(u8, parsed.value.client_email);
    errdefer alloc.free(client_email);
    const token_uri = try alloc.dupe(u8, parsed.value.token_uri orelse default_token_uri);
    return .{
        .project_id = project_id,
        .private_key_id = private_key_id,
        .private_key_pem = private_key_pem,
        .client_email = client_email,
        .token_uri = token_uri,
    };
}

pub fn serviceAccountFromFileAlloc(alloc: Allocator, path: []const u8) !ServiceAccount {
    return try serviceAccountFromFileAllocWithIo(alloc, path, null);
}

pub fn serviceAccountFromFileAllocWithIo(alloc: Allocator, path: []const u8, shared_io: ?std.Io) !ServiceAccount {
    var io_impl: ?std.Io.Threaded = if (shared_io == null) std.Io.Threaded.init(std.heap.page_allocator, .{}) else null;
    defer if (io_impl) |*owned| owned.deinit();
    const io = shared_io orelse io_impl.?.io();
    const raw = try std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(std.math.maxInt(usize)));
    defer alloc.free(raw);
    return try parseServiceAccountJsonAlloc(alloc, raw);
}

pub fn configFromFileAlloc(alloc: Allocator, path: []const u8, scope: []const u8) !Config {
    return try configFromFileAllocWithIo(alloc, path, scope, null);
}

pub fn configFromFileAllocWithIo(alloc: Allocator, path: []const u8, scope: []const u8, shared_io: ?std.Io) !Config {
    return configFromFileAllocWithIoAndControl(alloc, path, scope, shared_io, .{});
}

pub fn configFromFileAllocWithIoAndControl(alloc: Allocator, path: []const u8, scope: []const u8, shared_io: ?std.Io, control: RequestControl) !Config {
    try control.check();
    var io_impl: ?std.Io.Threaded = if (shared_io == null) std.Io.Threaded.init(std.heap.page_allocator, .{}) else null;
    defer if (io_impl) |*owned| owned.deinit();
    const io = shared_io orelse io_impl.?.io();
    const raw = try credential_identity.controlled_file.readAlloc(alloc, io, path, 4 * 1024 * 1024, control);
    defer alloc.free(raw);
    var cfg = try configFromJsonAlloc(alloc, raw, scope);
    errdefer cfg.deinit(alloc);
    try control.check();
    return cfg;
}

fn configFromJsonAlloc(alloc: Allocator, raw: []const u8, scope: []const u8) !Config {
    var kind = try std.json.parseFromSlice(struct { type: ?[]const u8 = null }, alloc, raw, .{ .ignore_unknown_fields = true });
    defer kind.deinit();
    if (kind.value.type) |credential_type| {
        if (std.mem.eql(u8, credential_type, "authorized_user")) return try configFromAuthorizedUserJsonAlloc(alloc, raw, scope);
        if (std.mem.eql(u8, credential_type, "external_account")) return try configFromExternalAccountJsonAlloc(alloc, raw, scope);
        if (!std.mem.eql(u8, credential_type, "service_account")) return error.UnsupportedGoogleCredentialType;
    }
    var account = try parseServiceAccountJsonAlloc(alloc, raw);
    errdefer account.deinit(alloc);
    return try configFromServiceAccountAlloc(alloc, account, scope);
}

fn defaultAdcPathAlloc(alloc: Allocator) !?[]u8 {
    if (try envOwned(alloc, "CLOUDSDK_CONFIG")) |config_dir| {
        defer alloc.free(config_dir);
        return try std.fs.path.join(alloc, &.{ config_dir, "application_default_credentials.json" });
    }
    if (try envOwned(alloc, "HOME")) |home_dir| {
        defer alloc.free(home_dir);
        return try std.fs.path.join(alloc, &.{ home_dir, ".config", "gcloud", "application_default_credentials.json" });
    }
    if (try envOwned(alloc, "APPDATA")) |app_data| {
        defer alloc.free(app_data);
        return try std.fs.path.join(alloc, &.{ app_data, "gcloud", "application_default_credentials.json" });
    }
    return null;
}

pub fn tokenSourceFromEnvAlloc(alloc: Allocator, scope: []const u8) !*CachedTokenSource {
    return try tokenSourceFromEnvWithAuthoritiesAlloc(alloc, scope, null, null);
}

pub fn tokenSourceFromEnvWithAuthoritiesAlloc(
    alloc: Allocator,
    scope: []const u8,
    network_io: ?std.Io,
    filesystem_io: ?std.Io,
) !*CachedTokenSource {
    var cfg = try configFromEnvWithIoAlloc(alloc, scope, filesystem_io);
    errdefer cfg.deinit(alloc);
    const source = try alloc.create(CachedTokenSource);
    errdefer alloc.destroy(source);
    source.* = try CachedTokenSource.initWithAuthorities(alloc, cfg, network_io, filesystem_io);
    return source;
}

pub fn configFromEnvAlloc(alloc: Allocator, scope: []const u8) !Config {
    return try configFromEnvWithIoAlloc(alloc, scope, null);
}

pub fn configFromEnvWithIoAlloc(alloc: Allocator, scope: []const u8, filesystem_io: ?std.Io) !Config {
    return configFromEnvWithIoAndControlAlloc(alloc, scope, filesystem_io, .{});
}

pub fn configFromEnvWithIoAndControlAlloc(alloc: Allocator, scope: []const u8, filesystem_io: ?std.Io, control: RequestControl) !Config {
    try control.check();
    var cfg = try configFromEnvOnce(alloc, scope, filesystem_io, control);
    errdefer cfg.deinit(alloc);
    try control.check();
    return cfg;
}

fn configFromEnvOnce(alloc: Allocator, scope: []const u8, filesystem_io: ?std.Io, control: RequestControl) !Config {
    if (try envOwned(alloc, "GOOGLE_SERVICE_ACCOUNT_JSON")) |json| {
        defer alloc.free(json);
        var account = try parseServiceAccountJsonAlloc(alloc, json);
        errdefer account.deinit(alloc);
        return try configFromServiceAccountAlloc(alloc, account, scope);
    }
    if (try envOwned(alloc, "GOOGLE_APPLICATION_CREDENTIALS")) |path| {
        defer alloc.free(path);
        return try configFromFileAllocWithIoAndControl(alloc, path, scope, filesystem_io, control);
    }
    if (try defaultAdcPathAlloc(alloc)) |path| {
        defer alloc.free(path);
        if (configFromFileAllocWithIoAndControl(alloc, path, scope, filesystem_io, control)) |cfg| {
            return cfg;
        } else |err| switch (err) {
            error.FileNotFound => {},
            else => return err,
        }
    }

    return try metadataConfigAlloc(alloc, scope);
}

pub fn projectIdFromDefaultCredentialsAlloc(alloc: Allocator) !?[]u8 {
    return projectIdFromDefaultCredentialsAllocWithControl(alloc, .{});
}

pub fn projectIdFromDefaultCredentialsAllocWithControl(alloc: Allocator, control: RequestControl) !?[]u8 {
    return projectIdFromDefaultCredentialsAllocWithIoAndControl(alloc, null, control);
}

pub fn projectIdFromDefaultCredentialsAllocWithIoAndControl(alloc: Allocator, io: ?std.Io, control: RequestControl) !?[]u8 {
    try control.check();
    if ((try envOwned(alloc, "GOOGLE_CLOUD_PROJECT")) orelse (try envOwned(alloc, "GCLOUD_PROJECT"))) |value| {
        errdefer alloc.free(value);
        try control.check();
        return value;
    }
    var cfg = configFromEnvWithIoAndControlAlloc(alloc, default_scope, io, control) catch |err| {
        try control.check();
        return switch (@as(anyerror, err)) {
            error.OutOfMemory, error.Cancelled, error.Canceled, error.Timeout => err,
            else => null,
        };
    };
    defer cfg.deinit(alloc);
    const result: ?[]u8 = switch (cfg.credentials) {
        .service_account => if (cfg.projectId()) |value| try alloc.dupe(u8, value) else null,
        .authorized_user, .external_account => null,
        .metadata => |metadata| blk: {
            var transport = try HttpxTransport.init(alloc, io, cfg.issuer_tls);
            defer transport.deinit();
            var response = HttpxTransport.request(&transport, alloc, .GET, metadata.project_id_url, &.{.{ "Metadata-Flavor", "Google" }}, null, null, control) catch |err| {
                try control.check();
                if (err == error.Cancelled or err == error.Canceled or err == error.Timeout or err == error.OutOfMemory) return err;
                break :blk null;
            };
            defer response.deinit(alloc);
            if (response.status != 200) break :blk null;
            const project = std.mem.trim(u8, response.body, &std.ascii.whitespace);
            break :blk if (project.len > 0) try alloc.dupe(u8, project) else null;
        },
    };
    errdefer if (result) |value| alloc.free(value);
    try control.check();
    return result;
}

pub fn projectIdFromFileAlloc(alloc: Allocator, path: []const u8) !?[]u8 {
    return projectIdFromFileAllocWithIoAndControl(alloc, path, null, .{});
}

pub fn projectIdFromFileAllocWithIoAndControl(alloc: Allocator, path: []const u8, io: ?std.Io, control: RequestControl) !?[]u8 {
    var cfg = try configFromFileAllocWithIoAndControl(alloc, path, default_scope, io, control);
    defer cfg.deinit(alloc);
    const result = if (cfg.projectId()) |value| try alloc.dupe(u8, value) else null;
    errdefer if (result) |value| alloc.free(value);
    try control.check();
    return result;
}

/// Compatibility alias. New code should use projectIdFromDefaultCredentialsAlloc.
pub fn serviceAccountEnvProjectIdAlloc(alloc: Allocator) !?[]u8 {
    return try projectIdFromDefaultCredentialsAlloc(alloc);
}

pub fn signedJwtAssertionAlloc(alloc: Allocator, service_account: ServiceAccount, scope: []const u8, now_s: u64) ![]u8 {
    const header_json = try std.json.Stringify.valueAlloc(alloc, .{
        .alg = "RS256",
        .typ = "JWT",
    }, .{});
    defer alloc.free(header_json);

    const claims_json = try std.json.Stringify.valueAlloc(alloc, .{
        .iss = service_account.client_email,
        .scope = scope,
        .aud = service_account.token_uri,
        .iat = now_s,
        .exp = now_s + 3600,
    }, .{});
    defer alloc.free(claims_json);

    const header_b64 = try base64UrlEncodeAlloc(alloc, header_json);
    defer alloc.free(header_b64);
    const claims_b64 = try base64UrlEncodeAlloc(alloc, claims_json);
    defer alloc.free(claims_b64);
    const signing_input = try std.fmt.allocPrint(alloc, "{s}.{s}", .{ header_b64, claims_b64 });
    defer alloc.free(signing_input);

    const signature = try rsaPkcs1v15Sha256SignAlloc(alloc, service_account.private_key_pem, signing_input);
    defer alloc.free(signature);
    const signature_b64 = try base64UrlEncodeAlloc(alloc, signature);
    defer alloc.free(signature_b64);

    return try std.fmt.allocPrint(alloc, "{s}.{s}", .{ signing_input, signature_b64 });
}

fn rsaPkcs1v15Sha256SignAlloc(alloc: Allocator, private_key_pem: []const u8, message: []const u8) ![]u8 {
    const pkcs8 = try decodePemPrivateKeyAlloc(alloc, private_key_pem);
    defer alloc.free(pkcs8);
    const parsed = try parsePkcs8PrivateKey(pkcs8);

    switch (parsed.modulus.len) {
        inline 128, 256, 384, 512 => |modulus_len| {
            var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(message, &digest, .{});

            const encoded = try emsaPkcs1v15Sha256Encode(modulus_len, digest);
            const Modulus = std.crypto.ff.Modulus(4096);
            const n = try Modulus.fromBytes(parsed.modulus, .big);
            const m = try Modulus.Fe.fromBytes(n, &encoded, .big);
            const d = try Modulus.Fe.fromBytes(n, parsed.private_exponent, .big);
            const sig = try n.powPublic(m, d);
            var out: [modulus_len]u8 = undefined;
            try sig.toBytes(&out, .big);
            return try alloc.dupe(u8, &out);
        },
        else => return error.UnsupportedKeySize,
    }
}

fn emsaPkcs1v15Sha256Encode(comptime modulus_len: usize, digest: [std.crypto.hash.sha2.Sha256.digest_length]u8) ![modulus_len]u8 {
    const digest_info_prefix = [_]u8{
        0x30, 0x31, 0x30, 0x0d, 0x06, 0x09, 0x60, 0x86,
        0x48, 0x01, 0x65, 0x03, 0x04, 0x02, 0x01, 0x05,
        0x00, 0x04, 0x20,
    };
    const t_len = digest_info_prefix.len + digest.len;
    if (modulus_len < t_len + 11) return error.MessageTooLong;

    var out: [modulus_len]u8 = undefined;
    out[0] = 0x00;
    out[1] = 0x01;
    const ps_end = modulus_len - t_len - 1;
    @memset(out[2..ps_end], 0xff);
    out[ps_end] = 0x00;
    @memcpy(out[(ps_end + 1)..][0..digest_info_prefix.len], &digest_info_prefix);
    @memcpy(out[(ps_end + 1 + digest_info_prefix.len)..], &digest);
    return out;
}

const ParsedPrivateKey = struct {
    modulus: []const u8,
    private_exponent: []const u8,
};

fn parsePkcs8PrivateKey(pkcs8: []const u8) !ParsedPrivateKey {
    const root = try asn1_der.Element.parse(pkcs8, 0);
    if (root.identifier.tag != .sequence) return error.InvalidPrivateKey;
    const version = try asn1_der.Element.parse(pkcs8, root.slice.start);
    if (version.identifier.tag != .integer) return error.InvalidPrivateKey;
    const algorithm = try asn1_der.Element.parse(pkcs8, version.slice.end);
    if (algorithm.identifier.tag != .sequence) return error.InvalidPrivateKey;
    const private_key = try asn1_der.Element.parse(pkcs8, algorithm.slice.end);
    if (private_key.identifier.tag != .octetstring) return error.InvalidPrivateKey;

    const rsa = pkcs8[private_key.slice.start..private_key.slice.end];
    const seq = try asn1_der.Element.parse(rsa, 0);
    if (seq.identifier.tag != .sequence) return error.InvalidPrivateKey;
    const rsa_version = try asn1_der.Element.parse(rsa, seq.slice.start);
    if (rsa_version.identifier.tag != .integer) return error.InvalidPrivateKey;
    const modulus_elem = try asn1_der.Element.parse(rsa, rsa_version.slice.end);
    if (modulus_elem.identifier.tag != .integer) return error.InvalidPrivateKey;
    const public_exponent_elem = try asn1_der.Element.parse(rsa, modulus_elem.slice.end);
    if (public_exponent_elem.identifier.tag != .integer) return error.InvalidPrivateKey;
    const private_exponent_elem = try asn1_der.Element.parse(rsa, public_exponent_elem.slice.end);
    if (private_exponent_elem.identifier.tag != .integer) return error.InvalidPrivateKey;

    return .{
        .modulus = trimLeadingZeroes(rsa[modulus_elem.slice.start..modulus_elem.slice.end]),
        .private_exponent = trimLeadingZeroes(rsa[private_exponent_elem.slice.start..private_exponent_elem.slice.end]),
    };
}

fn trimLeadingZeroes(bytes: []const u8) []const u8 {
    const offset = for (bytes, 0..) |byte, idx| {
        if (byte != 0) break idx;
    } else bytes.len;
    return bytes[offset..];
}

fn decodePemPrivateKeyAlloc(alloc: Allocator, pem: []const u8) ![]u8 {
    const begin_marker = "-----BEGIN PRIVATE KEY-----";
    const end_marker = "-----END PRIVATE KEY-----";
    const begin = std.mem.indexOf(u8, pem, begin_marker) orelse return error.InvalidPem;
    const end = std.mem.indexOf(u8, pem, end_marker) orelse return error.InvalidPem;
    const body = pem[(begin + begin_marker.len)..end];
    const trimmed = std.mem.trim(u8, body, &std.ascii.whitespace);
    const decoder = std.base64.standard.decoderWithIgnore("\n\r\t ");
    const out = try alloc.alloc(u8, decoder.calcSizeUpperBound(trimmed.len));
    errdefer alloc.free(out);
    const out_len = try decoder.decode(out, trimmed);
    return try alloc.realloc(out, out_len);
}

fn base64UrlEncodeAlloc(alloc: Allocator, raw: []const u8) ![]u8 {
    const encoder = std.base64.url_safe_no_pad.Encoder;
    const out = try alloc.alloc(u8, encoder.calcSize(raw.len));
    errdefer alloc.free(out);
    _ = encoder.encode(out, raw);
    return out;
}

fn envOwned(alloc: Allocator, comptime name: []const u8) !?[]u8 {
    const value = platform.env.getenv(name ++ "\x00") orelse return null;
    return try alloc.dupe(u8, value);
}

fn nowSeconds() u64 {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const now = std.Io.Timestamp.now(io_impl.io(), .real);
    return @intCast(now.toSeconds());
}

test "google auth parses service account json" {
    const alloc = std.testing.allocator;
    const json =
        \\{
        \\  "project_id": "proj-1",
        \\  "private_key_id": "kid-1",
        \\  "private_key": "-----BEGIN PRIVATE KEY-----\nABC\n-----END PRIVATE KEY-----\n",
        \\  "client_email": "svc@example.iam.gserviceaccount.com",
        \\  "token_uri": "https://oauth2.googleapis.com/token"
        \\}
    ;
    var parsed = try parseServiceAccountJsonAlloc(alloc, json);
    defer parsed.deinit(alloc);
    try std.testing.expectEqualStrings("proj-1", parsed.project_id.?);
    try std.testing.expectEqualStrings("kid-1", parsed.private_key_id.?);
    try std.testing.expectEqualStrings("svc@example.iam.gserviceaccount.com", parsed.client_email);
}

test "google auth token source exchanges and caches access token" {
    const alloc = std.testing.allocator;
    const pem =
        \\-----BEGIN PRIVATE KEY-----
        \\MIICeAIBADANBgkqhkiG9w0BAQEFAASCAmIwggJeAgEAAoGBAOXaLd9jk03zcJ95
        \\CfwKjyqHiZAaf0KC4rwRWd+TSvrqdiZUHneOXchF4FtwAJ6m+qi5KsTyazOWv4S0
        \\FRLd49XFNv8op9e8x+gnItgt4QoQ2UT+QU7qG+wyavU25+m61G2CFB8+I9wXzH3x
        \\HMfUuOWgqfy+szxUFNRf3sEfGW8DAgMBAAECgYEAmR1LG5mQggfeCU2vGgfKsRES
        \\0Tzlc2APPCruzKGo/Bb917CHjyr2TDhIKYEl2InxRj37QLEgOoB8WiFAPI41e2mZ
        \\r/sshHAB74N7OOCG6G4Jin1qsnQKgSwloBctDxtvUydD1ApmjfKQB1vENL6h4jKU
        \\VMBm/65DU/4iWJkWgBECQQD4oRPl63IemtUsRTnz+j8tEC5MsH7CNvwNj5os2ptm
        \\X3/rAge3BKYMWlN237K6yapZMHfiLj3K3fv8Kkbn7VwpAkEA7KqY97XZaLr4sI3a
        \\9EHgbB2GjzJAsnzXSfn7OXLuc812rDpK/+6mcXFSbe1OmQTbzPIOJIARcIz3fqXI
        \\uAHXSwJAOlA1RYjKVElGVELMS9/Wr3ALG+uNX2ncBiY3J+wB5Knja7AnNRK/C0io
        \\KMpgthSUgqSuiXsE/S7BaixUQxNVuQJBAJC8hHB5tkxmjFDtcEqRPz7fj7tjcE24
        \\K7ICP7ISp+IKddk+jT+YJBKcy1yPFNJgNkxQfHW2HPRIQdQib26ZMaECQQCcW21U
        \\jsnUTXZp0WrOnzoqkJtQmmey1Bb9ZxBym/IoaQdDefgbdlyeFQTz2tWKDwqAlEsl
        \\8peeQ6Fmi8Vuw9qK
        \\-----END PRIVATE KEY-----
    ;
    const service_account = ServiceAccount{
        .project_id = try alloc.dupe(u8, "proj-1"),
        .private_key_id = null,
        .private_key_pem = try alloc.dupe(u8, pem),
        .client_email = try alloc.dupe(u8, "svc@example.iam.gserviceaccount.com"),
        .token_uri = try alloc.dupe(u8, "https://oauth2.googleapis.com/token"),
    };
    const cfg = try configFromServiceAccountAlloc(alloc, service_account, default_scope);

    const State = struct {
        calls: usize = 0,
        fail: bool = false,

        fn request(
            ptr: ?*anyopaque,
            request_alloc: Allocator,
            method: HttpMethod,
            url: []const u8,
            headers: []const HeaderPair,
            body: ?[]const u8,
            content_type: ?[]const u8,
            _: RequestControl,
        ) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.calls += 1;
            if (self.fail) return error.TokenEndpointUnavailable;
            try std.testing.expectEqual(HttpMethod.POST, method);
            try std.testing.expectEqualStrings("https://oauth2.googleapis.com/token", url);
            try std.testing.expectEqualStrings("application/x-www-form-urlencoded", content_type.?);
            try expectHeader(headers, "Accept", "application/json");
            try std.testing.expect(std.mem.indexOf(u8, body.?, "grant_type=") != null);
            try std.testing.expect(std.mem.indexOf(u8, body.?, "assertion=") != null);
            return .{
                .status = 200,
                .body = try request_alloc.dupe(u8, "{\"access_token\":\"token-123\",\"expires_in\":3600,\"token_type\":\"Bearer\"}"),
                .content_type = try request_alloc.dupe(u8, "application/json"),
            };
        }
    };

    var state = State{};
    var source = CachedTokenSource.initWithRequestFn(alloc, cfg, &state, State.request);
    defer source.deinit();
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    source.io = io_impl.io();

    const Job = struct {
        source: *CachedTokenSource,
        alloc: Allocator,
        value: ?[]u8 = null,
        err: ?anyerror = null,

        fn run(job: *@This()) std.Io.Cancelable!void {
            job.value = job.source.authorizationValueAlloc(job.alloc) catch |err| {
                job.err = err;
                return;
            };
        }
    };
    var jobs: [8]Job = undefined;
    var group: std.Io.Group = .init;
    for (&jobs) |*job| {
        job.* = .{ .source = &source, .alloc = alloc };
        try group.concurrent(io_impl.io(), Job.run, .{job});
    }
    try group.await(io_impl.io());
    for (&jobs) |*job| {
        if (job.err) |err| return err;
        const value = job.value.?;
        defer alloc.free(value);
        try std.testing.expectEqualStrings("Bearer token-123", value);
    }
    try std.testing.expectEqual(@as(usize, 1), state.calls);

    source.own.cached.?.expires_at_s = nowSeconds() + 10;
    state.fail = true;
    const fallback = try source.authorizationValueAlloc(alloc);
    defer alloc.free(fallback);
    try std.testing.expectEqualStrings("Bearer token-123", fallback);
    try std.testing.expectEqual(@as(usize, 2), state.calls);

    source.own.cached.?.expires_at_s = 0;
    try std.testing.expectError(error.TokenEndpointUnavailable, source.authorizationValueAlloc(alloc));
    try std.testing.expectEqual(@as(usize, 3), state.calls);
}

test "google auth metadata credentials mint and cache a token" {
    const alloc = std.testing.allocator;
    const cfg = Config{
        .credentials = .{ .metadata = .{
            .token_url = try alloc.dupe(u8, "http://metadata.test/token"),
            .project_id_url = try alloc.dupe(u8, "http://metadata.test/project"),
        } },
        .scope = try alloc.dupe(u8, default_scope),
    };
    const State = struct {
        calls: usize = 0,
        fn request(
            ptr: ?*anyopaque,
            request_alloc: Allocator,
            method: HttpMethod,
            url: []const u8,
            headers: []const HeaderPair,
            body: ?[]const u8,
            content_type: ?[]const u8,
            _: RequestControl,
        ) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.calls += 1;
            try std.testing.expectEqual(HttpMethod.GET, method);
            try std.testing.expectEqualStrings("http://metadata.test/token", url);
            try expectHeader(headers, "Metadata-Flavor", "Google");
            try std.testing.expect(body == null);
            try std.testing.expect(content_type == null);
            return .{
                .status = 200,
                .body = try request_alloc.dupe(u8, "{\"access_token\":\"metadata-token\",\"expires_in\":3600,\"token_type\":\"Bearer\"}"),
            };
        }
    };
    var state = State{};
    var source = CachedTokenSource.initWithRequestFn(alloc, cfg, &state, State.request);
    defer source.deinit();
    const first = try source.authorizationValueAlloc(alloc);
    defer alloc.free(first);
    const second = try source.authorizationValueAlloc(alloc);
    defer alloc.free(second);
    try std.testing.expectEqualStrings("Bearer metadata-token", first);
    try std.testing.expectEqualStrings(first, second);
    try std.testing.expectEqual(@as(usize, 1), state.calls);
}

test "google auth authorized user credentials refresh and cache a token" {
    const alloc = std.testing.allocator;
    const cfg = try configFromJsonAlloc(
        alloc,
        "{\"type\":\"authorized_user\",\"client_id\":\"client\",\"client_secret\":\"secret\",\"refresh_token\":\"refresh\",\"token_uri\":\"https://oauth.test/token\"}",
        default_scope,
    );
    const State = struct {
        calls: usize = 0,
        fn request(
            ptr: ?*anyopaque,
            request_alloc: Allocator,
            method: HttpMethod,
            url: []const u8,
            _: []const HeaderPair,
            body: ?[]const u8,
            content_type: ?[]const u8,
            _: RequestControl,
        ) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.calls += 1;
            try std.testing.expectEqual(HttpMethod.POST, method);
            try std.testing.expectEqualStrings("https://oauth.test/token", url);
            try std.testing.expectEqualStrings("application/x-www-form-urlencoded", content_type.?);
            try std.testing.expect(std.mem.indexOf(u8, body.?, "grant_type=refresh_token") != null);
            try std.testing.expect(std.mem.indexOf(u8, body.?, "refresh_token=refresh") != null);
            return .{
                .status = 200,
                .body = try request_alloc.dupe(u8, "{\"access_token\":\"user-token\",\"expires_in\":3600}"),
            };
        }
    };
    var state = State{};
    var source = CachedTokenSource.initWithRequestFn(alloc, cfg, &state, State.request);
    defer source.deinit();
    const first = try source.accessTokenAlloc(alloc);
    defer alloc.free(first);
    const second = try source.accessTokenAlloc(alloc);
    defer alloc.free(second);
    try std.testing.expectEqualStrings("user-token", first);
    try std.testing.expectEqualStrings(first, second);
    try std.testing.expectEqual(@as(usize, 1), state.calls);
}

test "google auth external account credentials honor subject token headers" {
    const alloc = std.testing.allocator;
    const cfg = try configFromJsonAlloc(
        alloc,
        "{\"type\":\"external_account\",\"audience\":\"//iam.googleapis.com/pool/provider\",\"subject_token_type\":\"urn:ietf:params:oauth:token-type:jwt\",\"token_url\":\"https://sts.test/token\",\"credential_source\":{\"url\":\"https://identity.test/token\",\"headers\":{\"Metadata-Flavor\":\"Google\"},\"format\":{\"type\":\"json\",\"subject_token_field_name\":\"token\"}}}",
        default_scope,
    );
    const State = struct {
        calls: usize = 0,
        fn request(
            ptr: ?*anyopaque,
            request_alloc: Allocator,
            method: HttpMethod,
            url: []const u8,
            headers: []const HeaderPair,
            body: ?[]const u8,
            content_type: ?[]const u8,
            _: RequestControl,
        ) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.calls += 1;
            if (self.calls == 1) {
                try std.testing.expectEqual(HttpMethod.GET, method);
                try std.testing.expectEqualStrings("https://identity.test/token", url);
                try expectHeader(headers, "Metadata-Flavor", "Google");
                return .{ .status = 200, .body = try request_alloc.dupe(u8, "{\"token\":\"subject-jwt\"}") };
            }
            try std.testing.expectEqual(HttpMethod.POST, method);
            try std.testing.expectEqualStrings("https://sts.test/token", url);
            try std.testing.expectEqualStrings("application/x-www-form-urlencoded", content_type.?);
            try std.testing.expect(std.mem.indexOf(u8, body.?, "subject_token=subject-jwt") != null);
            return .{ .status = 200, .body = try request_alloc.dupe(u8, "{\"access_token\":\"federated-token\",\"expires_in\":3600}") };
        }
    };
    var state = State{};
    var source = CachedTokenSource.initWithRequestFn(alloc, cfg, &state, State.request);
    defer source.deinit();
    const token = try source.accessTokenAlloc(alloc);
    defer alloc.free(token);
    try std.testing.expectEqualStrings("federated-token", token);
    try std.testing.expectEqual(@as(usize, 2), state.calls);
}

fn expectHeader(headers: []const HeaderPair, name: []const u8, value: []const u8) !void {
    for (headers) |header| {
        if (std.ascii.eqlIgnoreCase(header[0], name)) {
            try std.testing.expectEqualStrings(value, header[1]);
            return;
        }
    }
    return error.MissingHeader;
}

test "google auth cancellation interrupts refresh queueing without touching its owner" {
    const alloc = std.testing.allocator;
    const cfg = try configFromJsonAlloc(alloc, "{\"type\":\"authorized_user\",\"client_id\":\"client\",\"client_secret\":\"secret\",\"refresh_token\":\"refresh\"}", default_scope);
    var source = try CachedTokenSource.initWithIo(alloc, cfg, std.testing.io);
    defer source.deinit();
    try std.testing.expect(source.own.mutex.tryLock());
    defer source.own.mutex.unlock();
    const Probe = struct {
        checks: std.atomic.Value(usize) = .init(0),
        fn cancelled(raw: *const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            return self.checks.fetchAdd(1, .monotonic) >= 3;
        }
    };
    var probe = Probe{};
    try std.testing.expectError(error.Cancelled, source.accessTokenAllocWithControl(alloc, .{
        .cancellation = .{ .ptr = &probe, .is_cancelled_fn = Probe.cancelled },
    }));
    try std.testing.expect(!source.own.mutex.tryLock());
    try std.testing.expectError(error.Timeout, source.accessTokenAllocWithControl(alloc, RequestControl.fromTimeout(2, null)));
    try std.testing.expect(!source.own.mutex.tryLock());
    try std.testing.expect(source.own.cached == null);

    var manager = CredentialManager.init(alloc, std.testing.io);
    defer manager.deinit();
    try std.testing.expect(manager.mutex.tryLock());
    defer manager.mutex.unlock(std.testing.io);
    try std.testing.expectError(error.Timeout, manager.tokenSourceWithControl("unused.json", default_scope, RequestControl.fromTimeout(2, null)));
    try std.testing.expect(!manager.mutex.tryLock());
}

test "google auth federation preserves one budget and never masks cancellation with cached tokens" {
    const alloc = std.testing.allocator;
    const cfg = try configFromJsonAlloc(alloc, "{\"type\":\"external_account\",\"audience\":\"pool\",\"subject_token_type\":\"jwt\",\"token_url\":\"https://sts.test/token\",\"service_account_impersonation_url\":\"https://iam.test/token\",\"credential_source\":{\"url\":\"https://identity.test/token\"}}", default_scope);
    const Probe = struct {
        cancelled: std.atomic.Value(bool) = .init(false),
        calls: usize = 0,
        cancel_at: usize = 0,
        deadline_ns: ?u64 = null,
        fn request(raw: ?*anyopaque, a: Allocator, _: HttpMethod, _: []const u8, _: []const HeaderPair, _: ?[]const u8, _: ?[]const u8, control: RequestControl) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            try std.testing.expectEqual(self.deadline_ns, control.deadline_ns);
            try std.testing.expect(control.cancellation.?.ptr == @as(*const anyopaque, &self.cancelled));
            if (self.calls == self.cancel_at) self.cancelled.store(true, .release);
            return .{ .status = 200, .body = try a.dupe(u8, switch (self.calls) {
                1 => "subject",
                2 => "{\"access_token\":\"federated\",\"expires_in\":3600}",
                3 => "{\"accessToken\":\"impersonated\"}",
                else => return error.UnexpectedExchange,
            }) };
        }
    };
    var probe = Probe{};
    var source = CachedTokenSource.initWithRequestFn(alloc, cfg, &probe, Probe.request);
    defer source.deinit();
    source.own.cached = .{ .value = try alloc.dupe(u8, "still-valid"), .expires_at_s = nowSeconds() + 10 };
    const control = RequestControl.fromTimeout(10_000, httpx.CancellationToken.fromAtomic(&probe.cancelled));
    probe.deadline_ns = control.deadline_ns;
    // Cancellation at each exchange must stop the chain, free its response,
    // retain the previous cache entry, and release the refresh lock.
    for (1..4) |stage| {
        probe.calls = 0;
        probe.cancel_at = stage;
        probe.cancelled.store(false, .release);
        try std.testing.expectError(error.Cancelled, source.accessTokenAllocWithControl(alloc, control));
        try std.testing.expectEqual(stage, probe.calls);
        try std.testing.expectEqualStrings("still-valid", source.own.cached.?.value);
        try std.testing.expect(source.own.mutex.tryLock());
        source.own.mutex.unlock();
    }
    probe.calls = 0;
    probe.cancel_at = 0;
    probe.cancelled.store(false, .release);
    const token = try source.accessTokenAllocWithControl(alloc, control);
    defer alloc.free(token);
    try std.testing.expectEqualStrings("impersonated", token);
    try std.testing.expectEqual(@as(usize, 3), probe.calls);
}

test "google auth cache publishes tokens only after caller allocation succeeds" {
    const Probe = struct {
        fn request(_: ?*anyopaque, alloc: Allocator, _: HttpMethod, _: []const u8, _: []const HeaderPair, _: ?[]const u8, _: ?[]const u8, _: RequestControl) !TransportResponse {
            return .{ .status = 200, .body = try alloc.dupe(u8, "{\"access_token\":\"refreshed\",\"expires_in\":3600}") };
        }
        fn run(alloc: Allocator) !void {
            var source = CachedTokenSource.initWithRequestFn(alloc, .{
                .scope = &.{},
                .credentials = .{ .metadata = .{ .token_url = &.{}, .project_id_url = &.{} } },
            }, null, request);
            defer source.deinit();
            const token = try source.accessTokenAllocWithControl(alloc, .{});
            defer alloc.free(token);
            try std.testing.expectEqualStrings("refreshed", source.own.cached.?.value);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Probe.run, .{});
}

test "google auth remaining budget includes previous exchanges" {
    const control = RequestControl.fromTimeout(10_000, null);
    const before = (try control.remainingTimeoutMs()).?;
    try std.testing.io.sleep(std.Io.Duration.fromMilliseconds(10), .awake);
    const after = (try control.remainingTimeoutMs()).?;
    try std.testing.expect(after < before);
    try std.testing.expectError(error.Timeout, projectIdFromDefaultCredentialsAllocWithControl(std.testing.allocator, .{ .deadline_ns = 0 }));
}

test "google auth refresh followers use valid tokens and await expired ones" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const cfg = Config{
        .credentials = .{ .metadata = .{
            .token_url = try alloc.dupe(u8, "http://metadata.test/token"),
            .project_id_url = try alloc.dupe(u8, "http://metadata.test/project"),
        } },
        .scope = try alloc.dupe(u8, default_scope),
    };
    const Gate = struct {
        entered: std.Io.Event = .unset,
        release: std.Io.Event = .unset,
        calls: std.atomic.Value(usize) = .init(0),
        fn request(raw: ?*anyopaque, a: Allocator, _: HttpMethod, _: []const u8, _: []const HeaderPair, _: ?[]const u8, _: ?[]const u8, _: RequestControl) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            _ = self.calls.fetchAdd(1, .monotonic);
            self.entered.set(std.testing.io);
            try self.release.wait(std.testing.io);
            return .{ .status = 200, .body = try a.dupe(u8, "{\"access_token\":\"fresh\",\"expires_in\":3600}") };
        }
    };
    var gate: Gate = .{};
    var source = CachedTokenSource.initWithRequestFn(alloc, cfg, &gate, Gate.request);
    defer source.deinit();
    source.io = io;
    source.own.cached = .{ .value = try alloc.dupe(u8, "previous"), .expires_at_s = nowSeconds() + 20 };
    var owner = try io.concurrent(CachedTokenSource.accessTokenAlloc, .{ &source, alloc });
    defer if (owner.cancel(io)) |token| alloc.free(token) else |_| {};
    try gate.entered.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(3), .clock = .awake } });
    const previous = try source.accessTokenAllocWithControl(alloc, RequestControl.fromTimeout(1000, null));
    defer alloc.free(previous);
    try std.testing.expectEqualStrings("previous", previous);
    source.own.lock();
    source.own.cached.?.expires_at_s = 0;
    source.own.mutex.unlock();
    try std.testing.expectError(error.Timeout, source.accessTokenAllocWithControl(alloc, RequestControl.fromTimeout(5, null)));
    var follower = try io.concurrent(CachedTokenSource.accessTokenAlloc, .{ &source, alloc });
    defer if (follower.cancel(io)) |token| alloc.free(token) else |_| {};
    gate.release.set(io);
    try std.testing.expectEqualStrings("fresh", try follower.await(io));
    try std.testing.expectEqualStrings("fresh", try owner.await(io));
    try std.testing.expectEqual(@as(usize, 1), gate.calls.load(.monotonic));
}

test "google credential file discovery checks the request after local parsing" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(io, .{ .sub_path = "adc", .data =
        \\{"type":"authorized_user","client_id":"client","client_secret":"secret","refresh_token":"refresh"}
    });
    const path = try dir.dir.realPathFileAlloc(io, "adc", a);
    defer a.free(path);
    const Gate = struct {
        calls: usize = 0,
        refuse_at: usize = std.math.maxInt(usize),
        fn probe(raw: *const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.calls += 1;
            return self.calls >= self.refuse_at;
        }
    };
    var gate: Gate = .{};
    const control: RequestControl = .{ .cancellation = .{ .ptr = &gate, .is_cancelled_fn = Gate.probe } };
    var parsed = try configFromFileAllocWithIoAndControl(a, path, default_scope, io, control);
    parsed.deinit(a);
    gate.refuse_at = gate.calls;
    gate.calls = 0;
    try std.testing.expectError(error.Cancelled, configFromFileAllocWithIoAndControl(a, path, default_scope, io, control));
    try std.testing.expectError(error.Timeout, projectIdFromFileAllocWithIoAndControl(a, path, io, .{ .deadline_ns = 0 }));
}

test "sources with the same credentials and scope share one token" {
    const alloc = std.testing.allocator;
    const Endpoint = struct {
        calls: usize = 0,
        fn request(raw: ?*anyopaque, a: Allocator, _: HttpMethod, _: []const u8, _: []const HeaderPair, _: ?[]const u8, _: ?[]const u8, _: RequestControl) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            return .{ .status = 200, .body = try std.fmt.allocPrint(a, "{{\"access_token\":\"token-{d}\",\"expires_in\":3600}}", .{self.calls}) };
        }
        fn config(refresh_token: []const u8, scope: []const u8) !Config {
            return .{
                .credentials = .{ .authorized_user = .{
                    .client_id = try alloc.dupe(u8, "client"),
                    .client_secret = try alloc.dupe(u8, "secret"),
                    .refresh_token = try alloc.dupe(u8, refresh_token),
                    .token_uri = try alloc.dupe(u8, "https://oauth2.example/token"),
                } },
                .scope = try alloc.dupe(u8, scope),
            };
        }
    };
    var table: tokens.SharedTokens = .{};
    defer table.deinit();
    var endpoint: Endpoint = .{};
    const cases = [_]struct { refresh: []const u8, scope: []const u8, token: []const u8 }{
        .{ .refresh = "one", .scope = "read", .token = "token-1" },
        .{ .refresh = "one", .scope = "read", .token = "token-1" },
        .{ .refresh = "one", .scope = "write", .token = "token-2" },
        .{ .refresh = "two", .scope = "read", .token = "token-3" },
        .{ .refresh = "one", .scope = "read", .token = "token-1" },
    };
    for (cases) |case| {
        var source = CachedTokenSource.initWithRequestFn(alloc, try Endpoint.config(case.refresh, case.scope), &endpoint, Endpoint.request);
        source.shareTokenIn(&table);
        defer {
            table.release(source.shared.?);
            source.shared = null;
            source.deinit();
        }
        const token = try source.accessTokenAlloc(alloc);
        defer alloc.free(token);
        try std.testing.expectEqualStrings(case.token, token);
    }
    try std.testing.expectEqual(@as(usize, 3), endpoint.calls);
}

test "google token sources enforce strict TLS before using metadata and isolate the shared cache" {
    const alloc = std.testing.allocator;
    var normal = try CachedTokenSource.initWithIo(alloc, try metadataConfigAlloc(alloc, default_scope), std.testing.io);
    defer normal.deinit();
    var strict_cfg = try metadataConfigAlloc(alloc, default_scope);
    strict_cfg.issuer_tls = .{ .minimum = .require_mlkem1024_mldsa87 };
    var strict = try CachedTokenSource.initWithIo(alloc, strict_cfg, std.testing.io);
    defer strict.deinit();
    try std.testing.expectEqual(httpx.tls.KeyExchangePolicy.require_mlkem1024_mldsa87, strict.owned_httpx.?.client.config.tls_key_exchange);
    var table: tokens.SharedTokens = .{};
    defer table.deinit();
    normal.shareTokenIn(&table);
    strict.shareTokenIn(&table);
    defer {
        if (normal.shared) |slot| table.release(slot);
        if (strict.shared) |slot| table.release(slot);
        normal.shared = null;
        strict.shared = null;
    }
    if (!normal.owned_httpx.?.client.config.tls_key_exchange.requiresTls()) {
        try std.testing.expect(normal.shared != strict.shared);
    }
    try std.testing.expectError(error.TlsKeyExchangePolicyMismatch, strict.accessTokenAlloc(alloc));
}
