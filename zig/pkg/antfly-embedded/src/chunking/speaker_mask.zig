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

//! Preserve the existing eight-bit speaker field on stored phrases.
//! Provider and seed IDs above seven use optional, JSON-safe 32-bit words.
//! The in-memory union is a fixed-size bit set and never owns allocations.
pub const Extra = [8]u32;

pub fn extra(mask: u256) ?Extra {
    if (mask <= 255) return null;
    var words: Extra = undefined;
    inline for (0..8) |i| words[i] = @truncate(mask >> (8 + i * 32));
    return words;
}

pub fn bits(low: u8, words: ?Extra) u256 {
    var result: u256 = low;
    if (words) |high| {
        inline for (0..8) |i| result |= @as(u256, high[i]) << (8 + i * 32);
    }
    return result;
}
