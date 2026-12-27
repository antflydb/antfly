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

// SPDX-License-Identifier: Apache-2.0

/// Identifies one assignment even when a different engine or restored group
/// repeats a node ID and term. The destination compares every field.
pub const Token = extern struct {
    group: u64,
    node: u64,
    generation: u64,
    incarnation: [32]u8,
    engine: Engine,

    pub const Engine = enum(u64) { raft = 1, quepaxa = 2, _ };
};
