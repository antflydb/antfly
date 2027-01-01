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

// A custom test runner is @import("root") for the compiled tests. Expose
// the same opt-in trace as the server while retaining the standard runner.
const runner = @import("test_runner.zig");
pub const statement_terminal_trace = true;
pub const std_options = runner.std_options;
pub const debug = runner.debug;
pub const main = runner.main;
