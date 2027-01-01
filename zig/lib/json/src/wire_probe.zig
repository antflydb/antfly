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

// The wire benchmark imports this module separately so it can reuse an index
// across iterations without exposing parser internals in the public API.
pub const index = @import("simd_stage1.zig").buildStructuralIndexAlloc;
pub const decode = @import("simd_typed.zig").parseFromSliceLeaky;
pub const records = @import("mod.zig");
pub const RawValue = records.RawValue;
pub const RawObject = records.RawObject;
pub const flat = @import("simd_typed.zig").record.flat;
pub const metadata = @import("simd_typed.zig").record.metadata;
pub const openApi = records.openApi;
