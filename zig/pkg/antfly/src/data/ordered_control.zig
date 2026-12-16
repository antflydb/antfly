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

//! Commands ordered with document writes on the same shard.
const std = @import("std");
const local = @import("antfly_local_sources");
const admission = @import("../api/completion_owner_admission.zig");
const routing = @import("../api/table_catalog.zig");
const metadata = @import("../metadata/api.zig");
const Descriptor = @import("../storage/kernel_owner_descriptor.zig").Descriptor;
const history_entry = @import("history_control_entry.zig");
const plan_entry = @import("source_plan_entry.zig");
const scope_entry = @import("source_scope_entry.zig");
const retirement_entry = @import("source_retirement_entry.zig");
const closure_entry = @import("source_producer_closure_entry.zig");
const terminal_entry = @import("source_legacy_terminal_entry.zig");

pub const Command = union(enum) {
    history: local.api_local_table_writes.table_write_source.history_consumer.Command,
    source_plan: @import("source_plan_http_wire.zig").ControlRequest,
    source_scope: local.storage_source_scope_control.Command,
    source_retirement: local.storage_source_scope_retirement.Command,
    producer_closure: local.storage_transaction_completion.RoutedOwner,
    legacy_terminal: local.storage_source_legacy_terminal_ordered.policy.LegacyTerminalCommand,

    pub fn requiredProtocol(self: Command) u16 {
        return switch (self) {
            .history => |command| history_entry.requiredProtocol(command),
            .source_plan => plan_entry.required_protocol_version,
            .source_scope => |command| scope_entry.requiredProtocol(command),
            .source_retirement => retirement_entry.required_protocol_version,
            .producer_closure => closure_entry.required_protocol_version,
            .legacy_terminal => terminal_entry.required_protocol_version,
        };
    }

    pub fn requireOwner(self: Command, a: std.mem.Allocator, catalog: routing.CatalogSource, table: []const u8, fence: metadata.CatalogRouteFence, descriptor: Descriptor, context: local.api_operation.RequestContext) !void {
        const expected = switch (self) {
            .history => return,
            .source_plan => |command| try command.routedOwner(fence.topology_epoch),
            .source_scope => |command| command.intent.owner,
            .source_retirement => |command| blk: {
                var owner = command.intent.owner;
                owner.topology_epoch = fence.topology_epoch;
                break :blk owner;
            },
            .producer_closure => |owner| owner,
            .legacy_terminal => |command| command.owner,
        };
        try admission.require(a, catalog, table, fence, descriptor, expected, context);
    }

    pub fn encode(self: Command, a: std.mem.Allocator, table: []const u8, descriptor: Descriptor, activated: u16) ![]u8 {
        const required = self.requiredProtocol();
        return switch (self) {
            .history => |command| history_entry.encode(a, .{
                .table = table,
                .protocol = required,
                .storage_owner = descriptor,
                .history_control = .{ .command = command },
            }, activated),
            .source_plan => |command| plan_entry.encode(a, .{
                .table = table,
                .protocol = required,
                .storage_owner = descriptor,
                .source_owner = command.source_owner,
                .source_plan = command.command,
            }, activated),
            .source_scope => |command| scope_entry.encode(a, .{
                .table = table,
                .protocol = required,
                .storage_owner = descriptor,
                .source_owner = command.intent.owner,
                .source_scope_control = command,
            }, activated),
            .source_retirement => |command| retirement_entry.encode(a, .{
                .table = table,
                .protocol = required,
                .storage_owner = descriptor,
                .source_owner = command.intent.owner,
                .source_retirement = command,
            }, activated),
            .producer_closure => |owner| closure_entry.encode(a, .{
                .table = table,
                .protocol = required,
                .storage_owner = descriptor,
                .source_owner = owner,
                .source_producer_closure = true,
            }, activated),
            .legacy_terminal => |command| terminal_entry.encode(a, .{
                .table = table,
                .protocol = required,
                .storage_owner = descriptor,
                .source_owner = command.owner,
                .source_legacy_terminal = command,
            }, activated),
        };
    }
};
