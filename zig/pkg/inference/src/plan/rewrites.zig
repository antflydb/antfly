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

//! Per-backend rewrite rules (`compute.Rewrite`): where a backend's fused
//! path goes instead of a backend check in architecture code. The model
//! writes plain operators; the rules a backend registers here replace a
//! matching chain with its fused entry when the plan flushes a segment.

const std = @import("std");
const ops = @import("../ops/ops.zig");
const compute = @import("compute.zig");

const Rewrite = compute.Rewrite;

/// The rewrites a plan over `backend` applies.
pub fn forBackend(backend: *const ops.ComputeBackend) []const Rewrite {
    return switch (backend.kind()) {
        else => &.{},
    };
}
