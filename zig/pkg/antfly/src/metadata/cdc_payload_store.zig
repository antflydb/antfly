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

//! Bind a shared durable payload store for metadata-owned CDC delivery.
const std = @import("std");
const retention = @import("../api/source_payload_retention.zig");
const FsStore = @import("../serverless/artifacts/fs_store.zig").FsStore;

pub const Binding = struct {
    store: ?retention.Store = null,
    files: ?*FsStore = null,

    pub fn open(
        a: std.mem.Allocator,
        config: @import("../api/http_server.zig").ApiHttpServerConfig,
        override: ?retention.Store,
    ) !Binding {
        if (override) |store| return .{ .store = store };
        for ([_]?retention.Store{ config.pgwire_spool_store, config.document_artifact_store }) |candidate| {
            if (candidate) |store| if (retention.supportsRetention(store)) return .{ .store = store };
        }
        const node = config.node_config orelse return .{};
        const wire = node.pgwire orelse return .{};
        const spool = wire.replication_spool orelse return .{};
        const files = try a.create(FsStore);
        errdefer a.destroy(files);
        files.* = try FsStore.initExisting(a, spool.directory);
        errdefer files.deinit();
        return .{
            .store = try files.sharedSpoolArtifactStore(spool.namespace, .{}),
            .files = files,
        };
    }

    pub fn deinit(self: *Binding, a: std.mem.Allocator) void {
        if (self.files) |files| {
            files.deinit();
            a.destroy(files);
        }
        self.* = .{};
    }
};
