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

pub const Worker = enum { restore, rewrite, transaction_status, privacy, agent };
pub const Route = union(enum) {
    probe,
    internal,
    application,
    worker: Worker,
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

pub fn handle(host: anytype, ctx: *httpx.Context, next: *httpx.Next) anyerror!httpx.Response {
    const route = classify(ctx.request.method, ctx.request.uri.path, ctx.request.uri.query orelse "");
    switch (route) {
        .probe => return next.call(ctx),
        .internal => return host.internalRequest(ctx, next),
        .application => return if (host.hasPublicCatalog()) next.call(ctx) else host.internalRequest(ctx, next),
        .worker => |worker| {
            if (!host.hasPublicCatalog()) return host.internalRequest(ctx, next);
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
        },
    }
}

test "catalog admission separates worker scopes from ordinary metadata requests" {
    const expect = std.testing.expect;
    try expect(classify(.GET, "/healthz", "") == .probe);
    try expect(classify(.GET, "/internal/v1/restore-progress", "") == .internal);
    try expect(classify(.POST, "/db/v1/tables/docs", "") == .application);
    try expect(classify(.GET, "/db/v1/restore/jobs/1", "").worker == .restore);
    try expect(classify(.GET, "/db/v1/transactions/17/status", "").worker == .transaction_status);
    try expect(classify(.POST, "/db/v1/transactions/17/commit", "") == .application);
    try expect(classify(.PUT, "/db/v1/tables/docs/schema", "rewrite=false") == .application);
    try expect(classify(.PATCH, "/db/v1/tables/docs/schema", "rewrite=true").worker == .rewrite);
    try expect(classify(.GET, "/db/v1/agents/research/jobs", "").worker == .agent);
}
