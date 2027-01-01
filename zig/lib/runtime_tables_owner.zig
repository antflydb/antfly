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

const Table = @import("runtime_tables.zig").Table;
const regex = @import("regex/src/unicode_data.zig");
const nfc = @import("tokenizer/src/unicode_nfc_data.zig");

// Each 4 KiB index covers one- and two-byte UTF-8 scalars. Store row + 1
// so zero means an identity mapping.
fn shortIndex(comptime rows: anytype) [0x800]u16 {
    @setEvalBranchQuota(5000);
    var index: [0x800]u16 = @splat(0);
    for (rows, 0..) |entry, row| {
        if (entry.cp >= index.len) break;
        index[entry.cp] = @intCast(row + 1);
    }
    return index;
}

comptime {
    Table.categories.provide(&@import("regex/src/unicode.zig").categories);
    Table.properties.provide(&regex.properties);
    Table.folds.provide(&regex.folds);
    Table.reverse_folds.provide(&regex.reverse_folds);
    Table.combining.provide(&nfc.combining);
    Table.decompositions.provide(&nfc.decompositions);
    Table.compositions.provide(&nfc.compositions);
    Table.lowercase_index.provide(&shortIndex(&nfc.lowercase));
    Table.decomposition_index.provide(&shortIndex(&nfc.decompositions));
    Table.lowercase.provide(&nfc.lowercase);
    @export(&@import("audio/src/aac.zig").spectral_tables, .{ .name = "antfly_aac_spectral_v1", .visibility = .hidden });
}
