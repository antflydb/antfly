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

pub const benchmark_device_io = @import("antfly_local_sources").storage_benchmark_device_io;
pub const hbc = @import("antfly_local_sources").storage_hbc_adapter;
pub const lsm_backend = @import("antfly_local_sources").storage_lsm_backend_mod;
pub const platform_time = @import("antfly_platform").time;
pub const vectorindex = @import("antfly_vectorindex");
pub const proto = @import("antfly_vector").proto;
pub const quantizer = @import("antfly_vector").quantizer;
pub const vector = @import("antfly_vector").vector;

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};

pub const memory_budget = @import("antfly_local_sources").sql_memory_budget;
