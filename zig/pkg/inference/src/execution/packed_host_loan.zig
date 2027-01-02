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

//! Packed-CPU packet sizing and the Metal Reader PAGE credit that funds it.
const std = @import("std");
const Session = @import("../backends/session.zig").Session;
const memory = @import("../runtime/tier/memory.zig");
const Implementation = @import("kernel_route.zig").Implementation;

/// Each admitted PAGE can contribute one independently live packet row.
pub const PagePlan = struct {
    rows: usize,
    vocab: usize,
    bytes: usize,

    pub fn init(rows: usize, vocab: usize) !PagePlan {
        return .{ .rows = rows, .vocab = vocab, .bytes = try @import("../graph/packed_head_rows.zig").hostPacketBytes(1, rows, 1, vocab) };
    }
};

/// The PAGE's acquisition remains live through synchronous publication and
/// drain. Page retirement must reacquire the same decoder execution lock.
pub const PageCredit = struct {
    plan: PagePlan,
    lease: *const memory.AdmissionLease,
    state: *const anyopaque,
    request: u64,
    gate: *std.atomic.Mutex,
    model: *const Session.ModelLifetime,
    implementation: Implementation,

    pub fn covers(self: PageCredit, controller: *memory.AdmissionController, model: *const Session.ModelLifetime, implementation: Implementation, state: *const anyopaque, request: u64, gate: ?*std.atomic.Mutex, rows: usize, vocab: usize) bool {
        return self.gate == gate and rows != 0 and rows <= self.plan.rows and vocab == self.plan.vocab and self.model == model and
            self.state == state and self.request == request and self.lease.controller == controller and
            self.lease.amounts.host_scratch_bytes >= self.plan.bytes and
            implementation.context == self.implementation.context and implementation.table == self.implementation.table and
            implementation.policy_epoch == self.implementation.policy_epoch;
    }
};

test "Metal packed PAGE credit validates controller owner device state gate row and output lifetime" {
    var controller: memory.AdmissionController = .{};
    var foreign_controller: memory.AdmissionController = .{};
    const plan = try PagePlan.init(4029, 248320);
    if (@sizeOf(usize) == 8) try std.testing.expectEqual(@as(usize, 2_069_872), plan.bytes);
    var lease = try controller.tryAcquire(.gpu, .{}, .{ .host_scratch_bytes = plan.bytes }, false);
    defer lease.release();
    var state: u8 = 1;
    var other_state: u8 = 2;
    var model: Session.ModelLifetime = undefined;
    var foreign_model: Session.ModelLifetime = undefined;
    var gate: std.atomic.Mutex = .unlocked;
    var foreign_gate: std.atomic.Mutex = .unlocked;
    const implementation: Implementation = .{ .context = &state, .table = &TestSession.table };
    const credit: PageCredit = .{ .plan = plan, .lease = &lease, .state = &state, .request = 7, .gate = &gate, .model = &model, .implementation = implementation };
    try std.testing.expect(credit.covers(&controller, &model, implementation, &state, 7, &gate, 4029, 248320));
    try std.testing.expect(!credit.covers(&foreign_controller, &model, implementation, &state, 7, &gate, 1, 248320));
    try std.testing.expect(!credit.covers(&controller, &foreign_model, implementation, &state, 7, &gate, 1, 248320));
    try std.testing.expect(!credit.covers(&controller, &model, .{ .context = &other_state, .table = &TestSession.table }, &state, 7, &gate, 1, 248320));
    try std.testing.expect(!credit.covers(&controller, &model, implementation, &other_state, 7, &gate, 1, 248320));
    try std.testing.expect(!credit.covers(&controller, &model, implementation, &state, 8, &gate, 1, 248320));
    try std.testing.expect(!credit.covers(&controller, &model, implementation, &state, 7, &foreign_gate, 1, 248320));
    try std.testing.expect(!credit.covers(&controller, &model, implementation, &state, 7, &gate, 4030, 248320));
    try std.testing.expect(!credit.covers(&controller, &model, implementation, &state, 7, &gate, 1, 128));
    // A mixed submission can use one full prefix and distinct short decode
    // pages. Each row owns its own fallback even when only a subset asks for
    // host logits or a non-final prefix returns no head output.
    const sizing = @import("../graph/packed_head_rows.zig");
    const decode = try PagePlan.init(1, 248320);
    for ([_]usize{ 0, 1, 2, 64 }) |host_rows| {
        const actual = try sizing.hostPacketBytes(64, 4029 + 63, host_rows, 248320);
        try std.testing.expect(actual <= plan.bytes + 63 * decode.bytes);
    }
    try std.testing.expect((try sizing.hostPacketBytes(1, 4029, 0, 248320)) < plan.bytes);
    try lease.retain(.{ .host_scratch_bytes = plan.bytes - 1 });
    try std.testing.expect(!credit.covers(&controller, &model, implementation, &state, 7, &gate, 1, 248320));
}

const TestSession = struct {
    fn run(_: *anyopaque, _: []const @import("../backends/tensor.zig").Tensor, _: std.mem.Allocator) anyerror![]@import("../backends/tensor.zig").Tensor {
        return error.UnexpectedNumericalDispatch;
    }
    fn info(_: *anyopaque) []const @import("../backends/tensor.zig").TensorInfo {
        return &.{};
    }
    fn backend(_: *anyopaque) @import("../backends/backends.zig").BackendType {
        return .metal;
    }
    fn close(_: *anyopaque) void {}
    const table: Session.VTable = .{ .run = run, .inputInfo = info, .outputInfo = info, .backend = backend, .close = close };
};
