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
const local = @import("antfly_local_sources");
const scalar = local.sql_scalar;

test "SQL privileges tenant policy analysis preserves symbolic authority before binding" {
    const a = std.testing.allocator;
    var ddl = try local.sql_compiler.compile(a, "CREATE POLICY tenant_boundary ON documents AS RESTRICTIVE FOR ALL TO PUBLIC USING (tenant_id = auth_attribute('tenant_id')) WITH CHECK (tenant_id = auth_attribute('tenant_id'))", .{});
    defer ddl.deinit();
    const columns = [_]scalar.Column{.{ .name = "tenant_id", .type = .string, .nullable = false }};
    var view: local.sql_setting_catalog.View = .{
        .arena = .init(a),
        .scope = .{ .database = "main", .principal = "reader" },
        .epoch = 1,
        .definitions = &.{},
        .values = &.{},
        .by_id = .empty,
        .by_name = .empty,
    };
    defer view.deinit();
    const policy = ddl.statement.policy_ddl;
    for ([_]@TypeOf(policy.using.?){ policy.using.?, policy.with_check.? }) |expression| {
        var unbound = try scalar.bindExpected(a, expression, &columns, &.{}, .boolean, .{});
        defer unbound.deinit();
        const row = [_]scalar.Datum{.json(.{ .string = "alpha" })};
        try std.testing.expectError(error.SettingCatalogUnavailable, unbound.evaluate(a, &row, &.{}, .{}));
        var program = try scalar.bindExpectedWithSettings(a, expression, &columns, &.{}, .boolean, .{}, &view);
        defer program.deinit();
        try view.pinPolicyTenant(null);
        try std.testing.expectError(error.RowPolicyAuthenticationRequired, program.evaluate(a, &row, &.{}, .{}));
        try view.pinPolicyTenant("alpha");
        try std.testing.expect((try program.evaluate(a, &row, &.{}, .{})).value.bool);
        try view.pinPolicyTenant("beta");
        try std.testing.expect(!(try program.evaluate(a, &row, &.{}, .{})).value.bool);
    }
}
