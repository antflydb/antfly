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
        const identity = try Azure.auth.Identity.clientSecretAlloc(alloc, "tenant", "client", "fixture", endpoint);
        const source = try Azure.auth.TokenSource.createWithTls(alloc, identity, io, io, policy);
        errdefer source.destroy();
        try std.testing.expect(source.shared == null);
        return .{ .token_source = source };
    }
    const source = try alloc.create(google.CachedTokenSource);
    errdefer alloc.destroy(source);
    source.* = try google.CachedTokenSource.initWithIo(alloc, .{
        .issuer_tls = policy,
        .credentials = .{ .authorized_user = .{
            .client_id = try alloc.dupe(u8, "client"),
            .client_secret = try alloc.dupe(u8, "fixture"),
            .refresh_token = try alloc.dupe(u8, "refresh"),
            .token_uri = try std.fmt.allocPrint(alloc, "{s}/token", .{endpoint}),
        } },
        .scope = try alloc.dupe(u8, google.default_scope),
    }, io);
    errdefer source.deinit();
    source.shareToken();
    try std.testing.expect(source.shared == null);
    return .{ .google_token_source = source };
}

fn checkAuthorization(info: httpx.testing_mod.RequestInfo) !void {
    const expected = if (std.mem.startsWith(u8, info.path, "/storage/")) "Bearer google-fixture" else "Bearer azure-fixture";
    try std.testing.expectEqualStrings(expected, info.header("Authorization") orelse return error.TestUnexpectedResult);
}

fn serveRequests(server: *httpx.testing_mod.TestServer, count: usize) !void {
    for (0..count) |_| try server.handleOne();
}

test "GCS and Azure Blob read through a strict hybrid TLS proxy" {
    const proxy = @import("antfly_platform").env.getenvSlice("ANTFLY_S3_TEST_TLS_PROXY") orelse return error.SkipZigTest;
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const identity = try std.process.run(alloc, io, .{
        .argv = &.{ proxy, "--generate-test-identity", "identity" },
        .cwd = .{ .dir = tmp.dir },
    });
    defer alloc.free(identity.stdout);
    defer alloc.free(identity.stderr);
    if (identity.term != .exited or identity.term.exited != 0) return error.CertificateGenerationFailed;
    const ca = try tmp.dir.realPathFileAlloc(io, "identity/ca.pem", alloc);
    defer alloc.free(ca);

    const controls = [_]struct { flag: ?[]const u8 = null, classical_auth: bool = false }{
        .{}, .{ .flag = "--classical" }, .{ .flag = "--mlkem768" }, .{ .classical_auth = true },
    };
    for (controls) |control| {
        var server = try httpx.testing_mod.TestServer.start(alloc, io, &.{
            .{ .method = .POST, .path = "/token", .respond = .{ .body = "{\"access_token\":\"google-fixture\",\"expires_in\":3600}" } },
            .{ .method = .POST, .path = "/tenant/oauth2/v2.0/token", .respond = .{ .body = "{\"access_token\":\"azure-fixture\",\"expires_in\":3600}" } },
            .{ .path = "/storage/v1/b/bucket/o/archive", .assert_request = checkAuthorization, .respond = .{ .body = "gcs" } },
            .{ .path = "/bucket/archive", .assert_request = checkAuthorization, .respond = .{ .body = "azure" } },
        });
        defer server.deinit();
        const args = [_][]const u8{
            proxy,
            "--upstream",
            server.baseUrl(),
            "--cert",
            if (control.classical_auth) "identity/classical-cert.pem" else "identity/cert.pem",
            "--key",
            if (control.classical_auth) "identity/classical-key.pem" else "identity/key.pem",
            control.flag orelse "",
        };
        var child = try std.process.spawn(io, .{
            .argv = args[0..if (control.flag == null) args.len - 1 else args.len],
            .cwd = .{ .dir = tmp.dir },
            .stdin = .ignore,
            .stdout = .pipe,
            .stderr = .ignore,
        });
        defer child.kill(io);
        var buffer: [128]u8 = undefined;
        var reader = child.stdout.?.readerStreaming(io, &buffer);
        const endpoint = (try reader.interface.takeDelimiter('\n')) orelse return error.TestServerExited;
        try std.testing.expect(std.mem.startsWith(u8, endpoint, "https://localhost:"));

        inline for (.{ false, true }) |azure| {
            var auth = try fixtureAuth(azure, endpoint, ca);
            defer auth.deinit(alloc);
            const reject = control.flag != null or control.classical_auth;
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
            var serving = try io.concurrent(serveRequests, .{ &server, @as(usize, if (reject) 1 else 2) });
            defer _ = serving.cancel(io) catch {};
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
}
