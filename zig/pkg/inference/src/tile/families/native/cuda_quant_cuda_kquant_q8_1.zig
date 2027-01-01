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

//! Q4_K/Q6_K weights against q8_1 activations (`lib/tile`
//! `kquant_q8_1_gemv`): single-row projections and the routed experts.

const kquant = @import("antfly_tile").kquant_q8_1_gemv;

pub const entries = [_]kquant.Gemv{
    .{ .name = "antfly_q4_k_q8_1_gemv", .format = .q4_k },
    .{ .name = "antfly_q6_k_q8_1_gemv", .format = .q6_k },
    .{ .name = "antfly_q4_k_q8_1_routed_gemv", .format = .q4_k, .routed = true },
    .{ .name = "antfly_q6_k_q8_1_routed_gemv", .format = .q6_k, .routed = true },
};

pub const source_0 = kquant.renderFamily(&entries);
