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

//! Terminal query shape errors shared by ordinary and retained owner RPCs.
//! Never infer these from an unacknowledged route or an arbitrary HTTP body.
const std = @import("std");

const reasons = [_]anyerror{
    error.UnsupportedHierarchyGrouping,
    error.ValueSearchLimitExceeded,
    error.ValueSearchRequiresScan,
};

pub fn contains(err: anyerror) bool {
    for (reasons) |reason| if (err == reason) return true;
    return false;
}

pub fn decode(body: []const u8) ?anyerror {
    for (reasons) |reason| if (std.mem.eql(u8, body, @errorName(reason))) return reason;
    return null;
}
