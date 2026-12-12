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
const url_path = @import("../../common/http/url_path.zig");

pub const Routes = struct {
    pub const quepaxa_peer = @import("../../quepaxa/router.zig").peer_route;
    pub const raft_batch = "/raft/v1/batch";
    pub const snapshot_upload = "/raft/v1/snapshot/upload";
    pub const snapshot_fetch = "/raft/v1/snapshot/fetch";
    pub const snapshot_upload_v2 = "/raft/v2/snapshot/upload";
    pub const snapshot_fetch_v2 = "/raft/v2/snapshot/fetch";
    pub const health = "/raft/v1/health";
    pub const capabilities = "/internal/v1/capabilities";

    pub const join = url_path.join;
    pub const joinInto = url_path.joinInto;

    fn appendSuffix(alloc: std.mem.Allocator, prefix: []const u8, suffix: []const u8) ![]u8 {
        const out = try alloc.alloc(u8, prefix.len + 1 + suffix.len);
        errdefer alloc.free(out);
        @memcpy(out[0..prefix.len], prefix);
        out[prefix.len] = '/';
        @memcpy(out[prefix.len + 1 ..], suffix);
        return out;
    }

    pub fn snapshotUploadPath(alloc: std.mem.Allocator, snapshot_id: []const u8) ![]u8 {
        return try appendSuffix(alloc, snapshot_upload, snapshot_id);
    }

    pub fn snapshotFetchPath(alloc: std.mem.Allocator, snapshot_id: []const u8) ![]u8 {
        return try appendSuffix(alloc, snapshot_fetch, snapshot_id);
    }

    pub fn snapshotUploadPathV2(alloc: std.mem.Allocator, snapshot_id: []const u8) ![]u8 {
        return try appendSuffix(alloc, snapshot_upload_v2, snapshot_id);
    }

    pub fn snapshotFetchPathV2(alloc: std.mem.Allocator, snapshot_id: []const u8) ![]u8 {
        return try appendSuffix(alloc, snapshot_fetch_v2, snapshot_id);
    }

    pub fn matchSnapshotUpload(path: []const u8) ?[]const u8 {
        if (!std.mem.startsWith(u8, path, snapshot_upload)) return null;
        const suffix = path[snapshot_upload.len..];
        if (suffix.len < 2 or suffix[0] != '/') return null;
        return suffix[1..];
    }

    pub fn matchSnapshotFetch(path: []const u8) ?[]const u8 {
        if (!std.mem.startsWith(u8, path, snapshot_fetch)) return null;
        const suffix = path[snapshot_fetch.len..];
        if (suffix.len < 2 or suffix[0] != '/') return null;
        return suffix[1..];
    }

    pub fn matchSnapshotUploadV2(path: []const u8) ?[]const u8 {
        if (!std.mem.startsWith(u8, path, snapshot_upload_v2)) return null;
        const suffix = path[snapshot_upload_v2.len..];
        if (suffix.len < 2 or suffix[0] != '/') return null;
        return suffix[1..];
    }

    pub fn matchSnapshotFetchV2(path: []const u8) ?[]const u8 {
        if (!std.mem.startsWith(u8, path, snapshot_fetch_v2)) return null;
        const suffix = path[snapshot_fetch_v2.len..];
        if (suffix.len < 2 or suffix[0] != '/') return null;
        return suffix[1..];
    }
};

test "transport routes compile" {
    try std.testing.expect(Routes.raft_batch.len > 0);
}

test "transport routes join and parse snapshot paths" {
    const upload = try Routes.snapshotUploadPath(std.testing.allocator, "snap-1");
    defer std.testing.allocator.free(upload);
    try std.testing.expectEqualStrings("/raft/v1/snapshot/upload/snap-1", upload);
    try std.testing.expectEqualStrings("snap-1", Routes.matchSnapshotUpload(upload).?);

    const fetch = try Routes.snapshotFetchPath(std.testing.allocator, "snap-2");
    defer std.testing.allocator.free(fetch);
    try std.testing.expectEqualStrings("snap-2", Routes.matchSnapshotFetch(fetch).?);

    const upload_v2 = try Routes.snapshotUploadPathV2(std.testing.allocator, "snap-3");
    defer std.testing.allocator.free(upload_v2);
    try std.testing.expectEqualStrings("/raft/v2/snapshot/upload/snap-3", upload_v2);
    try std.testing.expectEqualStrings("snap-3", Routes.matchSnapshotUploadV2(upload_v2).?);

    const fetch_v2 = try Routes.snapshotFetchPathV2(std.testing.allocator, "snap-4");
    defer std.testing.allocator.free(fetch_v2);
    try std.testing.expectEqualStrings("snap-4", Routes.matchSnapshotFetchV2(fetch_v2).?);
}
