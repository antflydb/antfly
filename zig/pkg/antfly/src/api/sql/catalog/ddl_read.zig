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

//! Transient failures of DDL status and receipt reads. These errors
//! never establish that an earlier mutation was rejected.
const server_mod = @import("../../http_server.zig");
const operation = @import("antfly_local_sources").api_operation;

pub fn retryable(err: anyerror) bool {
    return switch (err) {
        error.PreparedGenerationChanged,
        error.TopologyChanged,
        => true,
        else => unavailable(err),
    };
}

/// Retry only failures that leave the caller's captured generation intact.
pub fn unavailable(err: anyerror) bool {
    return switch (err) {
        error.ReadUnavailable,
        error.StorageReadTemporarilyUnavailable,
        error.StorageKernelOwnerUnavailable,
        error.NotLeader,
        error.GroupLeaderUnavailable,
        error.LeaderUnavailable,
        error.UnknownGroup,
        error.ReadIndexTimeout,
        error.MetadataSnapshotUnavailable,
        error.CatalogRoutingSnapshotTimeout,
        => true,
        else => false,
    };
}

pub const pause_ms = 20;

pub fn pause(server: *server_mod.ApiHttpServer, context: operation.RequestContext) !void {
    try context.ensureActive();
    if (context.fanout_io orelse context.deadline_io) |borrow| {
        var receiver = try borrow.receive();
        return receiver.io().sleep(.fromMilliseconds(pause_ms), .awake);
    }
    const io = server.sharedApiIo() orelse return error.ConstraintActivationPending;
    try io.sleep(.fromMilliseconds(pause_ms), .awake);
}
