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

//! Admission for the hosted catalog listener. This is distinct from user
//! authorization in the API kernel and from proof at mutation time. A
//! worker-bound request must reach a ready owner or a handler that can
//! route it. Consistent reads still use the operation's own read barrier.
const std = @import("std");
const httpx = @import("httpx");
const routes = @import("../api/http_routes.zig");
const kernel = @import("../api/kernel_bridge.zig");
const authority = @import("authority.zig");
const common = @import("antfly_local_sources").common_http_http_common;

const auth = @import("../api/internal_service_auth.zig");

pub const ServiceAuth = struct {
    primary: auth.Config,
    verification_secret: ?[]const u8 = null,
    setting_authority_secret: ?[]const u8 = null,
    setting_authority_issuer: ?[]const u8 = null,

    /// A standalone admin listener has no public catalog or API workers.
    pub fn privateListener(self: *ServiceAuth) httpx.Middleware {
        return httpx.Middleware.bind("catalog-authority", self, struct {
            fn handle(credentials: *ServiceAuth, ctx: *httpx.Context, next: *httpx.Next) anyerror!httpx.Response {
                const uri = ctx.request.uri;
                if (classify(ctx.request.method, uri.path, uri.query orelse "").needsCredential(false)) {
                    if (try credentials.rejection(ctx)) |denied| return denied;
                }
                return next.call(ctx);
            }
        }.handle);
    }

    fn rejection(self: ServiceAuth, ctx: *httpx.Context) !?httpx.Response {
        const path = ctx.request.uri.path;
        var token: ?[]const u8 = null;
        for (ctx.request.headers.iterator()) |header| {
            if (!std.ascii.eqlIgnoreCase(header.name, auth.header_name)) continue;
            if (token != null) return try ctx.status(403).text("authenticated service required");
            token = header.value;
        }
        const bytes = token orelse {
            // Older data clients did not sign this GET. Preserve their
            // unsupported-route response so they can use the legacy adapter.
            if (ctx.request.method == .GET and std.mem.eql(u8, path, @import("http_routes.zig").Routes.routing_snapshot))
                return try ctx.status(404).text("routing snapshot unavailable");
            return try ctx.status(403).text("authenticated service required");
        };
        // Use the listener's wall clock, just as the signing executor uses
        // its transport clock. The simulated listener never uses host time.
        const now: i64 = @intCast(@divFloor(std.Io.Clock.real.now(ctx.io).nanoseconds, std.time.ns_per_s));
        auth.verifyToken(ctx.allocator, bytes, self.primary, now) catch {
            const secondary = self.verification_secret orelse return try ctx.status(403).text("authenticated service required");
            var config = self.primary;
            config.secret = secondary;
            auth.verifyToken(ctx.allocator, bytes, config, now) catch return try ctx.status(403).text("authenticated service required");
        };
        return null;
    }
};

pub const Worker = enum { restore, rewrite, transaction_status, privacy, agent };
pub const Route = union(enum) {
    probe,
    internal,
    application,
    worker: Worker,

    // Access and scheduling are independent. A control-only mount has no
    // public handlers, and a worker assignment cannot authorize an RPC.
    fn needsCredential(self: Route, hosted: bool) bool {
        return switch (self) {
            .probe => false,
            .internal => true,
            .application => !hosted,
            .worker => |worker| switch (worker) {
                .privacy => true,
                .restore, .rewrite, .transaction_status, .agent => !hosted,
            },
        };
    }
};

pub fn classify(method: httpx.Method, path: []const u8, query: []const u8) Route {
    if (method == .GET and (std.mem.eql(u8, path, "/healthz") or std.mem.eql(u8, path, "/readyz"))) return .probe;
    if (routes.isPrivacyControlPath(path)) return .{ .worker = .privacy };
    if (routes.isPublicRestorePath(path)) return .{ .worker = .restore };
    if (method == .GET and routes.isTransactionStatusPath(path)) return .{ .worker = .transaction_status };
    if (routes.isAgentCatalogPath(path)) return .{ .worker = .agent };
    if (routes.isRestoreWorkerPath(path)) return .{ .worker = .rewrite };
    if ((method == .PUT or method == .PATCH) and routes.isPublicTableSchemaPath(path) and
        (@import("../api/relational_rewrite_admission.zig").requested(query) catch false))
        return .{ .worker = .rewrite };
    return if (kernel.isMetadataApiPath(path)) .application else .internal;
}

pub const Handling = enum {
    // The API kernel owns forwarding and validates scope at the destination.
    routed,
    local,
    unavailable,
};

fn unavailable(ctx: *httpx.Context, worker: Worker) !httpx.Response {
    // The privacy coordinator can retry a mutation only with positive
    // non-admission evidence. Never put this marker on a handler failure.
    if (worker == .privacy)
        try ctx.setHeader(common.metadata_mutation_not_admitted_header, common.metadata_mutation_not_admitted_value);
    try ctx.setHeader("Retry-After", "1");
    try ctx.setHeader(common.metadata_not_leader_header, common.metadata_not_leader_value);
    return ctx.status(503).json(.{ .@"error" = "metadata worker unavailable" });
}

/// The host either installs the kernel's credential verifier before
/// this middleware or supplies the listener's verifier for the same routes.
pub fn middleware(instance: anytype, comptime verifier: enum { kernel, listener }) httpx.Middleware {
    const Bound = struct {
        fn handle(host: @TypeOf(instance), ctx: *httpx.Context, next: *httpx.Next) anyerror!httpx.Response {
            const route = classify(ctx.request.method, ctx.request.uri.path, ctx.request.uri.query orelse "");
            if (comptime verifier == .listener) {
                const hosted = host.hasPublicCatalog();
                if (route.needsCredential(hosted)) {
                    if (try host.service_auth.rejection(ctx)) |denied| return denied;
                }
                if (!hosted) return next.call(ctx);
            }
            const worker = switch (route) {
                .worker => |value| value,
                .probe, .application, .internal => return next.call(ctx),
            };
            const result = host.admitWorker(worker) catch |err| {
                const failure = host.readError(err);
                if (!authority.isRetryableLeadershipPreparationError(failure)) return failure;
                return unavailable(ctx, worker);
            };
            if (result == .unavailable) return unavailable(ctx, worker);
            return next.call(ctx) catch |err| {
                if (worker != .restore or !authority.retryRestoreRead(ctx.request.method == .GET, host.readError(err))) return err;
                try ctx.setHeader("Retry-After", "1");
                return ctx.status(503).json(.{ .@"error" = "metadata authority unavailable" });
            };
        }
    };
    return httpx.Middleware.bind("catalog-authority", instance, Bound.handle);
}

test "catalog admission authenticates internal work before evaluating assignments" {
    const expect = std.testing.expect;
    const policy = classify(.PUT, "/internal/v1/tables/documents/privacy", "");
    const scan = classify(.POST, "/internal/v1/tables/documents/privacy/scans", "");
    const restore = classify(.GET, "/db/v1/restore/jobs/1", "");
    const public = classify(.GET, "/db/v1/tables/documents", "");
    const readiness = classify(.GET, "/readyz", "");
    for ([_]bool{ true, false }) |hosted| {
        try expect(policy.needsCredential(hosted));
        try expect(scan.needsCredential(hosted));
        try expect(!readiness.needsCredential(hosted));
        try expect(restore.needsCredential(hosted) == !hosted);
        try expect(public.needsCredential(hosted) == !hosted);
    }
}

test "catalog admission separates worker scopes from ordinary metadata requests" {
    const expect = std.testing.expect;
    try expect(classify(.GET, "/healthz", "") == .probe);
    try expect(classify(.GET, "/internal/v1/restore-progress", "") == .internal);
    try expect(classify(.POST, "/db/v1/tables/docs", "") == .application);
    try expect(classify(.POST, "/db/v1/sql", "") == .application);
    try expect(classify(.POST, "/db/v1/sql/prepared/abc/execute", "") == .application);
    try expect(classify(.POST, "/db/v1/sql/operations/status", "").worker == .rewrite);
    try expect(classify(.PUT, "/internal/v1/tables/docs/privacy", "").worker == .privacy);
    try expect(classify(.POST, "/internal/v1/tables/docs/privacy/scans", "").worker == .privacy);
    try expect(classify(.GET, "/db/v1/tables/docs/privacy", "") == .application);
    try expect(classify(.GET, "/db/v1/restore/jobs/1", "").worker == .restore);
    try expect(classify(.GET, "/db/v1/transactions/17/status", "").worker == .transaction_status);
    try expect(classify(.POST, "/db/v1/transactions/17/commit", "") == .application);
    try expect(classify(.PUT, "/db/v1/tables/docs/schema", "rewrite=false") == .application);
    try expect(classify(.PATCH, "/db/v1/tables/docs/schema", "rewrite=true").worker == .rewrite);
    try expect(classify(.GET, "/db/v1/agents/research/jobs", "").worker == .agent);
}
