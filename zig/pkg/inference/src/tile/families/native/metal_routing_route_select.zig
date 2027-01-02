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

//! Expert route selection and the per-token route reduction (`lib/tile`
//! `route_select`).

const program = @import("../../native_program.zig");
const route_select = @import("antfly_tile").route_select;

pub const source_0 = program.metal(route_select.renderFamily(&route_select.family_selects, route_select.family_reduce, .metal));
