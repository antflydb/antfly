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

const std = @import("std");
const platform = @import("antfly_platform");

fn cachedEnvBool(comptime name: [*:0]const u8) bool {
    // Keep each flag's hot-path cache distinct. Referencing the comptime name
    // in the nested type prevents Zig from deduplicating the cache across
    // instantiations.
    const Cache = struct {
        const key = name;
        var value: ?bool = null;
    };
    if (Cache.value) |value| return value;
    const value = platform.env.getenvBool(Cache.key);
    Cache.value = value;
    return value;
}

pub fn fastPathForValues(enable: bool, disable: bool) bool {
    return enable and !disable;
}

pub fn featureForValues(
    umbrella: bool,
    enable: bool,
    disable: bool,
) bool {
    return (umbrella or enable) and !disable;
}

// The standalone Metal CLI scopes this to one admitted synchronous request.
pub threadlocal var resident_decode_request: bool = false;

/// For one model: `resident` is that model's `gpt.Config.resident_experts`,
/// set by the loader; there is no process-wide switch.
pub fn fastPathFor(resident: bool) bool {
    return fastPathForValues(
        resident_decode_request or resident or cachedEnvBool("ANTFLY_METAL_ENABLE_A4B_HIGH_MEMORY_FAST_PATH"),
        cachedEnvBool("ANTFLY_METAL_DISABLE_A4B_HIGH_MEMORY_FAST_PATH"),
    );
}

/// A named property of the resident expert schedule: on for the model with
/// every expert resident, unless `ANTFLY_A4B_SCHEDULE_OFF` (a comma-separated
/// list, read once) names it. The Metal C runtime reads the same list.
pub fn featureFor(resident: bool, comptime property: []const u8) bool {
    return fastPathFor(resident) and !scheduleOff(property);
}

pub fn scheduleOff(comptime property: []const u8) bool {
    const slot = scheduleOffSlot(property);
    if (slot.*) |value| return value;
    const value = listNames(platform.env.getenv("ANTFLY_A4B_SCHEDULE_OFF") orelse "", property);
    slot.* = value;
    return value;
}

/// One cached answer per property. The container must name the property: a
/// type that captures nothing is the same type in every instantiation, and
/// its variable would hand the first property's answer to all the others.
fn scheduleOffSlot(comptime property: []const u8) *?bool {
    const Cache = struct {
        const name = property;
        var value: ?bool = null;
    };
    return &Cache.value;
}

test "each schedule property caches its own answer" {
    const first = scheduleOffSlot("test_property_one");
    const second = scheduleOffSlot("test_property_two");
    try std.testing.expect(first != second);
    try std.testing.expect(first == scheduleOffSlot("test_property_one"));
    first.* = true;
    try std.testing.expect(second.* == null);
    first.* = null;
}

fn listNames(list: []const u8, property: []const u8) bool {
    var it = std.mem.splitScalar(u8, list, ',');
    while (it.next()) |name| if (std.mem.eql(u8, std.mem.trim(u8, name, " "), property)) return true;
    return false;
}

test "schedule-off list matches whole property names" {
    try std.testing.expect(listNames("fused_gate_up,shared_ffn_fusion", "shared_ffn_fusion"));
    try std.testing.expect(!listNames("fused_gate_up_x", "fused_gate_up"));
    try std.testing.expect(!listNames("", "fused_gate_up"));
}

test "A4B high-memory feature flags preserve disable precedence" {
    try std.testing.expect(fastPathForValues(true, false));
    try std.testing.expect(!fastPathForValues(true, true));
    try std.testing.expect(featureForValues(true, false, false));
    try std.testing.expect(featureForValues(false, true, false));
    try std.testing.expect(!featureForValues(true, true, true));
}
