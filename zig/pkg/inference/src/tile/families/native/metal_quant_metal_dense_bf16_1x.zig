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

//! Qualified native program instances and specialization exports.

const program = @import("../../native_program.zig");
const metal_phases = @import("metal_phases.zig");

pub const source_0 = program.metal(program.render(metal_phases.dense_row, .{
    .scalar_name = "antfly_apply_linear_bf16_1x",
    .reduce_name = "antfly_apply_linear_bf16_1x_reduce",
    .specialization = "",
    .weight_type = "ushort",
}));
