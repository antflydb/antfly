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

//! CPU quant projection source owners: each renders one Zig region of
//! src/ops/native_compute.zig (prepared-weight row loops, worker schedules,
//! integer and panel dots, grouped projections, activation pipelines). They
//! are formatted with zig fmt, so the tile generator renders them at run time.

pub const emitter = @import("quant_cpu/emitter.zig");
pub const source = @import("quant_cpu/source.zig");
const projection = @import("quant_cpu/projection.zig");
const schedule = @import("quant_cpu/schedule.zig");
const grouped = @import("quant_cpu/grouped.zig");
const k_projection = @import("quant_cpu/k_projection.zig");
const q8 = @import("quant_cpu/q8.zig");
const legacy = @import("quant_cpu/legacy.zig");
const panel_dot = @import("quant_cpu/panel_dot.zig");
const q8_dot = @import("quant_cpu/q8_dot.zig");
const activation_pipeline = @import("quant_cpu/activation_pipeline.zig");

/// Every owner type, in region order. Each has `begin`, `end` (marker
/// lines with their indentation) and `render(allocator) ![]u8`.
pub const owners = projection.owners ++
    .{ projection.Q6ProjectionOwner, projection.Q8KProjectionOwner } ++
    projection.q4_triple_owners ++ schedule.owners ++
    grouped.owners ++ k_projection.owners ++ q8.owners ++ legacy.owners ++ panel_dot.owners ++ q8_dot.owners ++ activation_pipeline.owners;

test {
    _ = projection;
    _ = schedule;
    _ = grouped;
    _ = k_projection;
    _ = q8;
    _ = legacy;
    _ = panel_dot;
    _ = q8_dot;
    _ = activation_pipeline;
    _ = source;
}
