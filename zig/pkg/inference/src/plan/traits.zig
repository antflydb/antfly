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

//! What the plan executor may assume about `ComputeBackend` entries, by
//! name. Everything else about an entry comes from its signature.

const std = @import("std");

/// Entries whose only effect is the tensor they return. A pure node whose
/// result is freed unread is not run. Anything not listed always runs.
const pure = [_][]const u8{
    "linear",       "linearNoBias", "linearRelu",       "linearGelu",     "linearQuickGelu", "linearSilu",
    "conv1d",       "conv2d",       "add",              "relu",           "gelu",            "geluExact",
    "geluNew",      "quickGelu",    "sigmoid",          "concat",         "concatRows2D",    "sliceRows2D",
    "reshape2D",    "zeroTensor",   "fromFloat32Shape", "fromInt32Shape", "layerNorm",       "rmsNorm",
    "addLayerNorm",
};

pub fn isPure(comptime name: []const u8) bool {
    for (pure) |entry| if (std.mem.eql(u8, entry, name)) return true;
    return false;
}

/// Entries whose effect is a write into an operand (a long-lived cache), with
/// no result. The plan defers them like any node, keeps them in recording
/// order, and never drops one as dead.
pub fn writesOperand(comptime name: []const u8) bool {
    for ([_][]const u8{ "cacheWrite", "kvCacheWrite", "residentStage" }) |entry| if (std.mem.eql(u8, entry, name)) return true;
    return false;
}

/// Entries that answer from the backend's fixed properties. They take no
/// tensors, depend on no pending work, and so never end a segment.
pub fn isQuery(comptime name: []const u8) bool {
    for ([_][]const u8{ "backendKind", "backendTraits" }) |entry| if (std.mem.eql(u8, entry, name)) return true;
    return false;
}

/// Entries that only copy a tensor's contents to the host. Reading a shared
/// weight this way does not depend on pending work, because weights are
/// immutable, so it does not end the segment.
pub fn isReadback(comptime name: []const u8) bool {
    for ([_][]const u8{"toFloat32"}) |entry| if (std.mem.eql(u8, entry, name)) return true;
    return false;
}

/// Entries that keep a caller's slice past the call. They run immediately,
/// with the caller's memory, instead of being deferred with a copy.
/// Optional entries whose answer depends on the operands' state, not their
/// shapes: `ensureDeviceResident` declines a tensor that already is
/// resident and copies one that is not. Their answers are never predicted
/// from earlier calls with other operands.
pub fn answersByState(comptime name: []const u8) bool {
    for ([_][]const u8{"ensureDeviceResident"}) |entry| if (std.mem.eql(u8, entry, name)) return true;
    return false;
}

pub fn borrowsOperands(comptime name: []const u8) bool {
    for ([_][]const u8{ "Borrowed", "ReadOnly", "Mapped", "Alias", "View" }) |marker| {
        if (std.mem.indexOf(u8, name, marker) != null) return true;
    }
    return false;
}

/// `first` feeding only `second` runs as `fused` when the backend has that
/// entry and it accepts the operands (a null result declines). `fused`
/// takes the operands of `first`, then those of `second` after its input
/// tensor; the wrapper checks this at comptime. This is where
/// a backend-specific fusion goes instead of a backend check in
/// architecture code: the backend opts in by implementing `fused`.
pub const FusionRule = struct { first: []const u8, second: []const u8, fused: []const u8 };

pub const fusion_rules = [_]FusionRule{
    .{ .first = "linear", .second = "relu", .fused = "linearRelu" },
    .{ .first = "linear", .second = "gelu", .fused = "linearGelu" },
    .{ .first = "linear", .second = "quickGelu", .fused = "linearQuickGelu" },
    .{ .first = "linear", .second = "silu", .fused = "linearSilu" },
    .{ .first = "add", .second = "layerNorm", .fused = "addLayerNorm" },
};
