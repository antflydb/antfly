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

//! Lightweight, family-specific view of the embedded inference provider.
//!
//! Storage runtimes keep this borrowed descriptor without importing the full
//! inference provider graph. The executor restores the typed callback before
//! crossing the checked native boundary.

const runtime_callback_abi = @import("../runtime_callback_abi.zig");
const execution_context = @import("antfly_inference_execution_context");
const httpx = @import("httpx");
const std = @import("std");

const chunker = @import("inference_chunker");
const Config = @import("types.zig").Config;
pub const ChunkInputFn = *const fn (*anyopaque, std.mem.Allocator, []const u8, chunker.Input, Config) anyerror![]chunker.Chunk;
pub const ChunkInputWithContextFn = *const fn (*anyopaque, std.mem.Allocator, []const u8, chunker.Input, Config, execution_context.RequestContext) anyerror![]chunker.Chunk;
pub const ChunkPageWithContextFn = *const fn (*anyopaque, std.mem.Allocator, []const u8, chunker.Input, Config, execution_context.RequestContext) anyerror!chunker.types.ChunkPage;
pub const CallbackBoundary = runtime_callback_abi.Boundary(struct {
    chunk_page_with_context: ?ChunkPageWithContextFn = null,
    chunk_input: ?ChunkInputFn = null,
    chunk_input_with_context: ?ChunkInputWithContextFn = null,
});

pub const DispatchAccounting = struct {
    ptr: *anyopaque,
    begin: *const fn (*anyopaque) anyerror!u64,
    finish: *const fn (*anyopaque, u64) void,
};

pub const Provider = struct {
    ptr: ?*anyopaque = null,
    boundary_dispatch: ?runtime_callback_abi.CallbackDispatch = null,
    chunk_input_callback: ?*const anyopaque = null,
    chunk_input_with_context_callback: ?*const anyopaque = null,
    chunk_page_with_context_callback: ?*const anyopaque = null,
    execution: execution_context.Context = .{},
    dispatch_accounting: ?DispatchAccounting = null,
    legacy_linked_admission: enum { allow, defer_to_worker, require_control } = .allow,
    owned_allocator: ?std.mem.Allocator = null,
    owned_default_endpoint: ?[]u8 = null,
    owned_route_bases: ?[]u8 = null,
    owned_source_table: ?[]u8 = null,
    owned_default_credential_reference: ?[]u8 = null,
    owned_http_client: ?*httpx.Client = null,

    /// Called only when this route would invoke a linked input callback.
    pub fn admitLinkedInput(self: Provider) !void {
        if (self.chunk_input_with_context_callback != null) return;
        return switch (self.legacy_linked_admission) {
            .allow => {},
            .defer_to_worker => error.EnrichmentRetryInProgress,
            .require_control => error.UncancellableInferenceProvider,
        };
    }

    /// Create the persistent form stored by an enrichment runtime. The
    /// execution context otherwise borrows its strings for one invocation;
    /// durable providers must copy request/catalog-owned routing values.
    pub fn ownExecutionStrings(self: Provider, alloc: std.mem.Allocator) !Provider {
        var owned = self;
        owned.dispatch_accounting = null;
        // A second durable copy must never alias or free the first copy's
        // ownership bookkeeping. Only the execution slices are treated as
        // borrowed inputs to this construction.
        owned.owned_allocator = null;
        owned.owned_default_endpoint = null;
        owned.owned_route_bases = null;
        owned.owned_source_table = null;
        owned.owned_default_credential_reference = null;
        // Transports are never implicitly copied: ownership and the borrowed
        // execution pointer must remain paired. The durable constructor may
        // attach a fresh lifetime client after this value owns its strings.
        owned.owned_http_client = null;
        if (self.owned_http_client != null) owned.execution.http_client = null;
        owned.owned_allocator = alloc;
        errdefer owned.deinit();
        if (self.execution.equivalent_route) |route| {
            const bases = try std.mem.concat(alloc, u8, &.{ route.logical, route.transport });
            owned.owned_route_bases = bases;
            owned.execution.equivalent_route = .{ .logical = bases[0..route.logical.len], .transport = bases[route.logical.len..] };
        }
        if (self.execution.default_endpoint) |endpoint| {
            owned.owned_default_endpoint = try alloc.dupe(u8, endpoint);
            owned.execution.default_endpoint = owned.owned_default_endpoint;
        }
        if (self.execution.routing.source_table.len > 0) {
            owned.owned_source_table = try alloc.dupe(u8, self.execution.routing.source_table);
            owned.execution.routing.source_table = owned.owned_source_table.?;
        }
        // Only the unresolved reference is retained; each request resolves it.
        if (self.execution.default_credential) |credential| {
            owned.owned_default_credential_reference = try alloc.dupe(u8, credential.reference);
            owned.execution.default_credential.?.reference = owned.owned_default_credential_reference.?;
        }
        return owned;
    }

    /// Attach one durable, lazily connecting pool for remote chunk calls.
    /// The client object is created now, while DNS/TLS connections remain lazy
    /// inside httpx and survive across requests once established.
    pub fn attachOwnedHttpClient(self: *Provider, io: std.Io) !void {
        if (self.owned_http_client != null or self.execution.http_client != null)
            return error.ChunkProviderHttpClientAlreadyAttached;
        const alloc = self.owned_allocator orelse return error.ChunkProviderMustOwnExecution;
        const client = try alloc.create(httpx.Client);
        errdefer alloc.destroy(client);
        client.* = httpx.Client.initWithConfig(std.heap.smp_allocator, io, .{
            .keep_alive = true,
            .cookies_enabled = false,
            .equivalent_route = self.execution.equivalent_route,
        });
        self.owned_http_client = client;
        self.execution.http_client = client;
    }

    pub fn deinit(self: *Provider) void {
        const alloc = self.owned_allocator orelse {
            self.* = undefined;
            return;
        };
        if (self.owned_http_client) |client| {
            client.deinit();
            alloc.destroy(client);
        }
        if (self.owned_default_endpoint) |value| alloc.free(value);
        if (self.owned_route_bases) |value| alloc.free(value);
        if (self.owned_source_table) |value| alloc.free(value);
        if (self.owned_default_credential_reference) |value| alloc.free(value);
        self.* = undefined;
    }
};

test "durable chunk provider owns execution routing strings" {
    var endpoint = [_]u8{ 'h', 't', 't', 'p' };
    var table = [_]u8{ 'd', 'o', 'c', 's' };
    var provider = try (Provider{ .execution = .{
        .default_endpoint = &endpoint,
        .routing = .{ .source_table = &table },
    } }).ownExecutionStrings(std.testing.allocator);
    defer provider.deinit();

    endpoint[0] = 'x';
    table[0] = 'x';
    try std.testing.expectEqualStrings("http", provider.execution.default_endpoint.?);
    try std.testing.expectEqualStrings("docs", provider.execution.routing.source_table);

    var copy = try provider.ownExecutionStrings(std.testing.allocator);
    defer copy.deinit();
    try std.testing.expect(copy.execution.default_endpoint.?.ptr != provider.execution.default_endpoint.?.ptr);
    try std.testing.expect(copy.execution.routing.source_table.ptr != provider.execution.routing.source_table.ptr);
}

test "durable chunk provider owns one thread-safe HTTP pool" {
    const binding = try httpx.EquivalentRoute.init("https://public.test/ai/v1", "https://private.test/ai/v1");
    var provider = try (Provider{ .execution = .{ .equivalent_route = binding } }).ownExecutionStrings(std.testing.allocator);
    defer provider.deinit();
    try provider.attachOwnedHttpClient(std.Io.Threaded.global_single_threaded.io());
    try std.testing.expect(provider.execution.http_client == provider.owned_http_client);
    try std.testing.expect(provider.owned_http_client.?.allocator.vtable == std.heap.smp_allocator.vtable);
    try std.testing.expect(!provider.owned_http_client.?.config.cookies_enabled);
    try std.testing.expectEqualStrings(binding.transport, provider.owned_http_client.?.config.equivalent_route.?.transport);

    // Copying durable routing data must not duplicate or alias transport
    // ownership. Its caller may explicitly attach a new lifetime client.
    var copy = try provider.ownExecutionStrings(std.testing.allocator);
    defer copy.deinit();
    try std.testing.expect(copy.execution.http_client == null);
    try std.testing.expect(copy.owned_http_client == null);
    try std.testing.expect(copy.execution.equivalent_route.?.logical.ptr != provider.execution.equivalent_route.?.logical.ptr);
}
