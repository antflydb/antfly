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

//! Checked policy hooks. See `zig/POLICY_HOOKS.md`.
//!
//! Mechanisms own state and invariants; policies are small, pure, checked
//! programs that read a snapshot and return a bounded decision.
pub const lang = @import("lang.zig");
pub const checker = @import("checker.zig");
pub const runtime = @import("runtime.zig");
pub const hooks = @import("hooks.zig");
pub const registry = @import("registry.zig");
pub const observer = @import("observer.zig");

pub const Value = lang.Value;
pub const Schema = lang.Schema;
pub const Program = lang.Program;
pub const Diagnostic = lang.Diagnostic;
pub const Hook = runtime.Hook;
pub const Decision = runtime.Decision;
pub const Typed = runtime.Typed;
pub const Registry = registry.Registry;

test {
    _ = lang;
    _ = checker;
    _ = runtime;
    _ = hooks;
    _ = registry;
    _ = observer;
    _ = @import("rcu.zig");
    _ = @import("stripe.zig");
    _ = @import("property_tests.zig");
}
