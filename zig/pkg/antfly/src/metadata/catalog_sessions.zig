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

//! Keep the erased store and durable session registry at stable addresses
//! for the lifetime of a metadata API issuer, across ownership changes.
const std = @import("std");
const Adapter = @import("transaction_session_store.zig");

pub const Owned = struct {
    adapter: @import("transaction_session_store.zig").Store,
    store: @import("antfly_local_sources").storage_backend_erased.Store,
    durable: @import("../api/transactions.zig").DurableSessionStore,

    pub fn create(alloc: std.mem.Allocator, group: u64, host: Adapter.Host) !*@This() {
        const self = try alloc.create(@This());
        self.adapter = .{ .host = host, .group = group };
        self.store = self.adapter.runtime(alloc);
        self.durable = @import("../api/transactions.zig").DurableSessionStore.initRuntime(alloc, &self.store);
        const Store = Adapter.Store;
        self.durable.routing_access = .{ .ptr = &self.adapter, .vtable = &.{ .read = Store.readControlled, .write = Store.writeControlled } };
        return self;
    }
    pub fn destroy(self: *@This(), alloc: std.mem.Allocator) void {
        self.store.deinit();
        alloc.destroy(self);
    }

    pub fn attach(self: *@This(), cfg: *@import("../api/http_server.zig").ApiHttpServerConfig) void {
        cfg.session_store = &self.durable;
        cfg.session_store_scope = .cluster_shared;
        if (cfg.session_owner_lease_ttl_ns == null) cfg.session_owner_lease_ttl_ns = 15 * std.time.ns_per_s;
    }
};
