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
        config: @import("antfly_source_root").antfly_sources.http_server.ApiHttpServerConfig,
        override: ?retention.Store,
    ) !Binding {
        const wire = config.pgwire orelse if (config.node_config) |node| node.pgwire else null;
        const configured = if (wire) |pgwire| pgwire.replication_spool else null;
        const spool = configured orelse {
            if (override) |store| return .{ .store = store };
            for ([_]?retention.Store{ config.pgwire_spool_store, config.document_artifact_store }) |candidate| {
                if (candidate) |store| if (retention.supportsRetention(store)) return .{ .store = store };
            }
            return .{};
        };
        if (override != null or config.pgwire_spool_store != null) return error.PgSpoolStorageUnsupported;
        const files = try a.create(FsStore);
        errdefer a.destroy(files);
        files.* = try FsStore.openReplicationSpool(a, spool.directory, spool.keyring_path);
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
