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

//! The receiver's physical range expands at acceptance. Its original range
//! remains the only ordinary write range until the copy has finalized.
const local = @import("antfly_local_sources");
const types = local.storage_db_types;
const merge = local.storage_db_merge_state;

pub fn receivingRange(receiver: ?merge.State) ?types.ByteRange {
    const state = receiver orelse return null;
    return switch (state.phase) {
        .accepting, .rolling_back => state.receiver_base_range,
        .none, .finalized, .rolled_back => null,
    };
}

pub fn requireRows(receiver: merge.State, incoming: types.BatchRequest) !void {
    switch (receiver.phase) {
        .rolled_back => return,
        .finalized => if (receiver.cutover_qualified) return,
        .accepting, .rolling_back => {},
        .none => return error.TopologyChanged,
    }
    var rows = incoming;
    // Explicit "none" is the same write guarantee as an omitted requirement.
    if (rows.commit_requires == .none) rows.commit_requires = null;
    if (!rows.hasOnlyOrdinaryDocumentEffects()) return error.TopologyChanged;
    const base = receivingRange(receiver) orelse return;
    for (rows.writes) |row| try requireKey(base, row.key);
    for (rows.transforms) |row| try requireKey(base, row.key);
    for (rows.deletes) |key| try requireKey(base, key);
}

pub fn requireKey(base: types.ByteRange, key: []const u8) !void {
    if (!base.contains(key)) return error.KeyOutOfRange;
}
