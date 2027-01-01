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

//! Shared read availability classification without importing execution owners.
const std = @import("std");

/// A disconnect can move an observation to another replica. It says
/// nothing about whether a mutation was delivered. Local admission,
/// cancellation and application responses do not implicate the endpoint.
pub fn isReadEndpointFailure(err: anyerror) bool {
    return switch (err) {
        error.ConnectionRefused,
        error.ConnectionFailed,
        error.ConnectionReset,
        error.ConnectionResetByPeer,
        error.ConnectionAborted,
        error.ConnectionClosed,
        error.HttpConnectionClosing,
        error.EndOfStream,
        error.UpstreamResponseTruncated,
        error.BrokenPipe,
        error.HostUnreachable,
        error.NetworkUnreachable,
        => true,
        else => false,
    };
}

/// Classify failed reads before crossing a compiled boundary. Preserve
/// protocol errors and avoid presenting unavailable data as an empty read.
pub fn normalizeDistributedReadTransportError(err: anyerror) anyerror {
    if (isReadEndpointFailure(err)) return error.StorageReadTemporarilyUnavailable;
    return switch (err) {
        // Local request/watchdog admission is also an availability outcome.
        // No read result exists; never turn saturation into a missing row or
        // retry it here outside the caller's request budget.
        error.ConcurrencyUnavailable,
        error.ResourceTemporarilyUnavailable,
        error.RemoteUnavailable,
        error.AddressUnavailable,
        error.ConnectionTimeout,
        error.ConnectionTimedOut,
        error.NotConnected,
        error.NetworkDown,
        error.DnsResolutionFailed,
        error.TemporaryNameServerFailure,
        error.NameServerFailure,
        error.RecvFailed,
        error.SendFailed,
        => error.StorageReadTemporarilyUnavailable,
        else => err,
    };
}

pub fn normalizeDistributedQueryOperationalError(err: anyerror) anyerror {
    return switch (normalizeDistributedReadTransportError(err)) {
        error.StorageReadTemporarilyUnavailable,
        // A topology retry that loses its race twice is an availability
        // outcome, not an internal server failure. The coordinator still
        // owns all intermediate results and the caller can safely retry the
        // complete request against a fresh plan.
        error.TopologyChanged,
        error.UnknownGroup,
        error.NotLeader,
        error.GroupLeaderUnavailable,
        error.LeaderUnavailable,
        error.ReadIndexTimeout,
        error.ReadUnavailable,
        => error.DistributedQueryUnavailable,
        else => err,
    };
}

test "truncated upstream reads are unavailable while invalid responses remain errors" {
    for ([_]anyerror{ error.HttpConnectionClosing, error.EndOfStream, error.UpstreamResponseTruncated }) |err| {
        try std.testing.expect(isReadEndpointFailure(err));
        try std.testing.expectEqual(error.StorageReadTemporarilyUnavailable, normalizeDistributedReadTransportError(err));
        try std.testing.expectEqual(error.DistributedQueryUnavailable, normalizeDistributedQueryOperationalError(err));
    }
    try std.testing.expectEqual(error.InvalidResponse, normalizeDistributedReadTransportError(error.InvalidResponse));
}

test "peer routing only penalizes endpoint transport failures" {
    try std.testing.expect(isReadEndpointFailure(error.ConnectionRefused));
    try std.testing.expect(isReadEndpointFailure(error.ConnectionResetByPeer));
    for ([_]anyerror{
        error.ConcurrencyUnavailable,
        error.StorageReadTemporarilyUnavailable,
        error.ReadIndexTimeout,
        error.Canceled,
        error.Timeout,
        error.InvalidResponse,
    }) |err| {
        try std.testing.expect(!isReadEndpointFailure(err));
    }
}
