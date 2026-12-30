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
const httpx = @import("httpx");
const Azure = @import("azure.zig");
const Gcs = @import("gcs.zig");
const google = @import("antfly_google");

const Event = struct {
    handshake: ?httpx.tls.HandshakeInfo = null,

    fn record(ptr: *anyopaque, _: []const u8, info: httpx.tls.HandshakeInfo) void {
        const event: *@This() = @ptrCast(@alignCast(ptr));
        event.handshake = info;
    }
};

fn fixtureAuth(comptime azure: bool, endpoint: []const u8, ca: []const u8) !(if (azure) Azure.Auth else Gcs.Auth) {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const variable = if (azure) "ANTFLY_AZURE_AUTH_TLS_KEY_EXCHANGE" else "ANTFLY_GOOGLE_AUTH_TLS_KEY_EXCHANGE";
    const minimum = @import("antfly_platform").env.getenvSlice(variable) orelse "";
    const policy: google.tokens.TransportPolicy = .{
        .ca_file = ca,
        .minimum = if (std.mem.eql(u8, minimum, "require_mlkem1024_mldsa87")) .hybrid_on_tls else .require_mlkem1024_mldsa87,
    };
    if (azure) {
        var identity = try Azure.auth.Identity.clientSecretAlloc(alloc, "tenant", "client", "fixture", endpoint);
        const source = Azure.auth.TokenSource.createWithTls(alloc, identity, io, io, policy) catch |err| {
            identity.deinit(alloc);
            return err;
        };
        errdefer source.destroy();
        try std.testing.expect(source.shared == null);
        return .{ .token_source = source };
    }
    const source = try alloc.create(google.CachedTokenSource);
    errdefer alloc.destroy(source);
    // Both providers take ownership only after validating transport policy.
    // An invalid inherited policy must leave no fixture credentials behind.
    var config = try googleFixtureConfig(alloc, endpoint, policy);
    source.* = google.CachedTokenSource.initWithIo(alloc, config, io) catch |err| {
        config.deinit(alloc);
        return err;
    };
    errdefer source.deinit();
    source.shareToken();
    try std.testing.expect(source.shared == null);
    return .{ .google_token_source = source };
}

fn googleFixtureConfig(alloc: std.mem.Allocator, endpoint: []const u8, policy: google.tokens.TransportPolicy) !google.Config {
    const client = try alloc.dupe(u8, "client");
    errdefer alloc.free(client);
    const secret = try alloc.dupe(u8, "fixture");
    errdefer google.tokens.freeSensitive(alloc, secret);
    const refresh = try alloc.dupe(u8, "refresh");
    errdefer google.tokens.freeSensitive(alloc, refresh);
    const uri = try std.fmt.allocPrint(alloc, "{s}/token", .{endpoint});
    errdefer alloc.free(uri);
    return .{
        .issuer_tls = policy,
        .credentials = .{ .authorized_user = .{
            .client_id = client,
            .client_secret = secret,
            .refresh_token = refresh,
            .token_uri = uri,
        } },
        .scope = try alloc.dupe(u8, google.default_scope),
    };
}

test "object store TLS fixture releases partially prepared issuer credentials" {
    const Check = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var config = try googleFixtureConfig(alloc, "https://localhost", .{});
            defer config.deinit(alloc);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

fn checkAuthorization(info: httpx.testing_mod.RequestInfo) !void {
    const expected = if (std.mem.startsWith(u8, info.path, "/storage/") or std.mem.startsWith(u8, info.path, "/upload/")) "Bearer google-fixture" else "Bearer azure-fixture";
    try std.testing.expectEqualStrings(expected, info.header("Authorization") orelse return error.TestUnexpectedResult);
}

fn checkPublication(info: httpx.testing_mod.RequestInfo) !void {
    try checkAuthorization(info);
    try std.testing.expectEqualStrings("archive-bytes", info.body);
    if (info.method == .PUT) {
        try std.testing.expectEqualStrings("*", info.header("If-None-Match") orelse return error.TestUnexpectedResult);
        try std.testing.expectEqualStrings("BlockBlob", info.header("x-ms-blob-type") orelse return error.TestUnexpectedResult);
    } else {
        try std.testing.expectEqualStrings("uploadType=media&name=archive&ifGenerationMatch=0", info.query);
    }
}

fn serveRequests(server: *httpx.testing_mod.TestServer, count: usize) !void {
    for (0..count) |_| try server.handleOne();
}

test "GCS and Azure Blob publish and read through a strict hybrid TLS proxy" {
    const proxy = @import("antfly_platform").env.getenvSlice("ANTFLY_S3_TEST_TLS_PROXY") orelse return error.SkipZigTest;
    try httpx.testing_mod.exerciseStrictTlsProxy(proxy, &.{
        .{ .method = .POST, .path = "/token", .respond = .{ .body = "{\"access_token\":\"google-fixture\",\"expires_in\":3600}" } },
        .{ .method = .POST, .path = "/tenant/oauth2/v2.0/token", .respond = .{ .body = "{\"access_token\":\"azure-fixture\",\"expires_in\":3600}" } },
        .{ .method = .POST, .path = "/upload/storage/v1/b/bucket/o", .assert_request = checkPublication, .respond = .{ .body = "{\"bucket\":\"bucket\",\"name\":\"archive\",\"generation\":\"7\",\"size\":\"13\"}" } },
        .{ .method = .PUT, .path = "/bucket/archive", .assert_request = checkPublication, .respond = .{ .status = 201, .headers = &.{.{ .name = "x-ms-version-id", .value = "azure-version" }} } },
        .{ .path = "/storage/v1/b/bucket/o/archive", .assert_request = checkAuthorization, .respond = .{ .body = "gcs" } },
        .{ .path = "/bucket/archive", .assert_request = checkAuthorization, .respond = .{ .body = "azure" } },
    }, checkStorage);
}

fn checkStorage(server: *httpx.testing_mod.TestServer, endpoint: []const u8, ca: []const u8, reject: bool) !void {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    inline for (.{ false, true }) |azure| {
        var auth = try fixtureAuth(azure, endpoint, ca);
        defer auth.deinit(alloc);
        if (reject) {
            // Check the issuer and object endpoint independently. A
            // failed token request would otherwise mask the object test.
            const issued = if (azure) auth.token_source.accessTokenAlloc(alloc, .{}) else auth.google_token_source.accessTokenAlloc(alloc);
            if (issued) |unexpected| {
                alloc.free(unexpected);
                return error.TestUnexpectedResult;
            } else |err| switch (err) {
                error.TlsAlert, error.TlsAuthenticationPolicyMismatch => {},
                else => return err,
            }
            auth.deinit(alloc);
            auth = .none;
        }
        var event = Event{};
        // With the strict environment setting, exercise policy inheritance
        // from a default caller as well as explicit application policy.
        const variable = if (azure) "ANTFLY_AZURE_BLOB_TLS_KEY_EXCHANGE" else "ANTFLY_GCS_TLS_KEY_EXCHANGE";
        const minimum = @import("antfly_platform").env.getenvSlice(variable) orelse "";
        const inherited = std.mem.eql(u8, minimum, "require_mlkem1024_mldsa87");
        const config: httpx.ClientConfig = .{
            .tls_handshake_observer = .{ .context = &event, .record = Event.record },
            .tls_key_exchange = if (inherited) .hybrid_on_tls else .require_mlkem1024_mldsa87,
            .tls_ca_file = ca,
            .retry_policy = .{ .max_retries = 0 },
            .timeouts = .{ .request_ms = 5000 },
        };
        var provider = if (azure) try Azure.Client.init(alloc, .{
            .account = try alloc.dupe(u8, "account"),
            .endpoint = try alloc.dupe(u8, endpoint),
            .auth = auth,
            .http_client_config = config,
            .io = io,
        }) else try Gcs.JsonApiClient.init(alloc, .{
            .endpoint = try std.fmt.allocPrint(alloc, "{s}/storage/v1", .{endpoint}),
            .upload_endpoint = try std.fmt.allocPrint(alloc, "{s}/upload/storage/v1", .{endpoint}),
            .auth = auth,
            .http_client_config = config,
            .io = io,
        });
        auth = .none; // The client now owns the source.
        var client = provider.client();
        defer client.deinit();
        try std.testing.expectEqual(httpx.tls.KeyExchangePolicy.require_mlkem1024_mldsa87, provider.owned_httpx.?.client.config.tls_key_exchange);
        var serving = try io.concurrent(serveRequests, .{ server, @as(usize, if (reject) 1 else 3) });
        defer _ = serving.cancel(io) catch {};
        const publication = client.putObject("bucket", "archive", "archive-bytes", .{ .if_none_match = true });
        if (publication) |value| {
            var receipt = value;
            defer receipt.deinit(alloc);
            try std.testing.expect(!reject);
            try std.testing.expectEqualStrings(if (azure) "azure-version" else "7", receipt.version_id orelse return error.TestUnexpectedResult);
        } else |err| {
            if (!reject or (err != error.TlsAlert and err != error.TlsAuthenticationPolicyMismatch)) return err;
            try std.testing.expect(event.handshake == null);
        }
        const result = client.getObject("bucket", "archive", .{ .skip_metadata_probe = true });
        if (reject) {
            if (result) |unexpected| {
                var response = unexpected;
                defer response.deinit(alloc);
                return error.TestUnexpectedResult;
            } else |err| switch (err) {
                error.TlsAlert, error.TlsAuthenticationPolicyMismatch => {},
                else => return err,
            }
            try std.testing.expect(event.handshake == null);
        } else {
            var response = try result;
            defer response.deinit(alloc);
            try std.testing.expectEqualStrings(if (azure) "azure" else "gcs", response.body);
            const info = event.handshake orelse return error.TestUnexpectedResult;
            try std.testing.expectEqualStrings("SecP384r1MLKEM1024", info.groupName());
            try serving.await(io);
        }
    }
}
