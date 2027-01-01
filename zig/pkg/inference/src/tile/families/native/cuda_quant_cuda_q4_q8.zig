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

//! The Q4_0 x q8_1 column helpers, rendered from the shared description.

const q4_q8 = @import("antfly_tile").q4_q8_projection;

pub const source_0 = q4_q8.cuda_store_columns;
pub const source_1 = q4_q8.cuda_columns_partial;
pub const source_2 = q4_q8.cuda_pair_impl ++ "\n" ++ q4_q8.cuda_rows_prefetch;
