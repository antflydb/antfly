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

//! Process-wide thread sizing constraints shared by partitioned runtime units.

/// Every independently generated Zig unit contributes its own signal-stack
/// TLS reservation. The production executable currently links five units and
/// therefore has roughly 1.25 MiB of static TLS on glibc. `pthread_create`
/// rejects requested stacks that cannot accommodate that process-wide TLS
/// layout, even when the worker itself needs very little stack space.
///
/// Keep explicitly bounded infrastructure threads above that floor with room
/// for libc bookkeeping and ordinary call frames. Larger workload-specific
/// defaults (for example HTTP request workers) remain unchanged.
pub const minimum_partitioned_stack_size: usize = 4 * 1024 * 1024;

/// Registration, partition recovery and SQL DDL can nest catalog apply and
/// schema projection. Debug frames exceed 16 MiB on Linux and macOS. The HTTP
/// handler and the durable worker that executes its SQL job need this budget.
pub const catalog_stack_size: usize = if (@import("builtin").mode == .debug)
    32 * 1024 * 1024
else
    @import("std").Thread.SpawnConfig.default_stack_size;

test "partitioned thread stack floor covers current linked-unit TLS" {
    const std = @import("std");
    try std.testing.expect(minimum_partitioned_stack_size >= 2 * 1024 * 1024);
}
