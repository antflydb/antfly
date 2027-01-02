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

//! Private synchronous ABI for an admitted backup. All strings, snapshot
//! pins, errors, and leases stay with the caller. No pointer survives run.
pub const Preparation = enum(u8) { ready, advanced, waiting, retry_freeze, failed, _ };
pub const Receipt = enum(u8) { durable, missing, uncertain, failed, _ };
pub const Publication = enum(u8) { committed, refused, unknown, _ };
pub const Outcome = enum(u8) {
    committed,
    partial,
    retained,
    failed,
    unknown,
};

pub const Request = extern struct {
    ptr: *anyopaque,
    tables: usize,
    // The adapter verifies the lease before every slice and export. Wait
    // caps the requested delay by the remaining cancellable request budget.
    prepare: ?*const fn (*anyopaque) callconv(.c) Preparation,
    wait: *const fn (*anyopaque, u32) callconv(.c) bool,
    snapshot: *const fn (*anyopaque, usize) callconv(.c) Receipt,
    publish: *const fn (*anyopaque) callconv(.c) Publication,
};

pub const Run = *const fn (*const Request) callconv(.c) Outcome;
pub const symbol = "antfly_backup_export_v1";
pub const run = @extern(Run, .{ .name = symbol, .visibility = .hidden });
