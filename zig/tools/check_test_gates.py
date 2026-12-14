#!/usr/bin/env python3
# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Fail when a declared CI test gate is no longer run by any workflow.

`zig/build_support/antfly/test_gate_coverage.zig` treats every selection that
its `ci_gates` (and the aggregate it builds) run as covered by CI. That is only
true while a workflow, script or Makefile target still invokes each of them.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
GATES = ROOT / "zig/build_support/antfly/test_gate_coverage.zig"
SOURCES = [
    *sorted((ROOT / ".github/workflows").glob("*.yml")),
    *sorted((ROOT / "scripts/ci").glob("*.sh")),
    ROOT / "Makefile",
    ROOT / "zig/Makefile",
]


def declared_gates(text: str) -> list[str]:
    block = re.search(r"pub const ci_gates = \[_\]\[\]const u8\{(.*?)\};", text, re.S)
    if block is None:
        raise SystemExit(f"{GATES}: ci_gates not found")
    gates = re.findall(r'"([^"]+)"', block.group(1))
    aggregate = re.search(r'pub const aggregate_name = "([^"]+)";', text)
    if aggregate is None:
        raise SystemExit(f"{GATES}: aggregate_name not found")
    return [*gates, aggregate.group(1)]


def invoked(gate: str, corpus: str) -> bool:
    # A step name is a whole token: `unit-test` must not match `zig-unit-test`
    # only through a Makefile target that forwards to a different step.
    return (
        re.search(rf"(?<![A-Za-z0-9_-]){re.escape(gate)}(?![A-Za-z0-9_-])", corpus)
        is not None
    )


def main() -> int:
    gates = declared_gates(GATES.read_text())
    corpus = "\n".join(path.read_text() for path in SOURCES if path.exists())
    missing = [gate for gate in gates if not invoked(gate, corpus)]
    for gate in missing:
        print(
            f"CI gate '{gate}' is declared in {GATES.relative_to(ROOT)} but no workflow runs it",
            file=sys.stderr,
        )
    if not missing:
        print(f"Test gates: all {len(gates)} declared gates are run by CI")
    return 1 if missing else 0


if __name__ == "__main__":
    sys.exit(main())
