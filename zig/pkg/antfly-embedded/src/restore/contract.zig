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

//! Private ABI for a single synchronous work slice. The caller owns every
//! handle, error, buffer and deadline. No callback or pointer escapes run().

pub const Phase = enum(u8) {
    importing,
    validating,
    cutover,
    activating,
    published,
    canceling,
    canceled,
    preparing_sources,
    _,
};

pub const Attempt = enum(u8) { active, cancelled, fenced, failed, _ };
pub const Action = enum(u8) {
    begin_cancel,
    rewrite,
    import_window,
    publish_window,
    owner,
    advance_catalog,
    finish_cancel,
    acknowledge_parents,
    resolve_published,
    resolve_canceled,
    checkpoint,
};

/// An adapter must retain the original error locally for failed/unknown.
/// An unknown commit requires a fresh authoritative read on reentry.
pub const Reply = enum(u8) {
    ok,
    pending_pass,
    advanced,
    drained,
    unavailable,
    published_request,
    failed,
    unknown,
    _,
};
pub const Outcome = enum(u8) {
    published,
    canceled,
    rejected,
    fenced,
    yield,
    wait,
    validation_pending,
    generation_changed,
    failed,
    unknown,
    invalid,
};

pub const Cursor = extern struct {
    revision: u64,
    owner: usize,
    phase: Phase,
};

pub const Request = extern struct {
    ptr: *anyopaque,
    /// Callbacks never throw across the boundary. Attempt checks the deadline,
    /// cancellation and the durable worker lease before each owner operation.
    now: *const fn (*anyopaque) callconv(.c) u64,
    attempt: *const fn (*anyopaque) callconv(.c) Attempt,
    /// On success return the observed catalog revision and phase. Only a
    /// verified prefix of a window may advance owner.
    execute: *const fn (*anyopaque, Action, *Cursor) callconv(.c) Reply,
    initial: Cursor,
    failed: bool,
    rewrite: bool,
    population: bool,
    import_window: bool,
};

pub const Run = *const fn (*const Request) callconv(.c) Outcome;
pub const symbol = "antfly_restore_slice_v1";
pub const run = @extern(Run, .{ .name = symbol, .visibility = .hidden });
