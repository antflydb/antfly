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

"""Check required tests in one pass over one or more Zig component builds.

The statement ladder also runs this file before its Python environment
is installed. Keep it independent of the recovery and SDK dependencies.
"""

import re
import sys
from pathlib import Path

_HEADER = re.compile(r"^[1-9][0-9]*/[1-9][0-9]* ")
_SUMMARY = re.compile(r"Build Summary: ([1-9][0-9]*)/([1-9][0-9]*) steps succeeded")
_COUNTS = re.compile(
    r"[0-9]+ passed; [0-9]+ skipped; ([0-9]+) failed; ([0-9]+) leaked\."
)
_FAILED = re.compile(
    r"^error: (?:[1-9][0-9]* compilation error|process exited|the following build command failed)"
)


def require_passes(lines, names, *, observe=None):
    """Return exact, completed declarations, including tests with warnings."""
    required = tuple(names)
    expected = set(required)
    if not expected or "" in expected or len(required) != len(expected):
        raise ValueError("empty or repeated Zig test requirement")
    missing = expected.copy()
    current = None
    pending = False
    for line in lines:
        line = line.rstrip("\r\n")
        # The runner can print "failed command" after a passing test
        # with stderr. Use the actual outcomes and the enclosing build.
        if line.startswith("Build Summary:"):
            summary = _SUMMARY.fullmatch(line)
            if not summary or summary[1] != summary[2] or current is not None:
                raise ValueError("unsuccessful encryption component build")
            pending = False
            continue
        counts = _COUNTS.fullmatch(line)
        if (counts and (counts[1] != "0" or counts[2] != "0")) or _FAILED.match(line):
            raise ValueError("failed encryption component")
        if header := _HEADER.match(line):
            if current is not None:
                raise ValueError(f"missing engine test outcome {current}")
            pending = True
            # The prefix is the module path. A filter, a suffix of a
            # longer test name or diagnostic text cannot select a test.
            prefix, marker, line = line[header.end() :].partition("...")
            module, test, name = ("." + prefix).partition(".test.")
            if not marker or not test or " " in module or name not in expected:
                continue
            current = name
        if current is not None:
            if observe is not None:
                observe(current, line)
            if line == "OK":
                missing.discard(current)
                current = None
            elif line.startswith(("FAIL", "SKIP")) or re.search(
                r"\.\.\.(FAIL|SKIP)", line
            ):
                raise ValueError(f"required engine regression did not pass {current}")
    if pending:
        raise ValueError("missing successful encryption component build summary")
    if missing:
        raise ValueError(f"missing engine evidence {sorted(missing)}")
    return sorted(expected)


if __name__ == "__main__":
    try:
        with Path(sys.argv[1]).open(errors="replace") as log:
            require_passes(log, (line.rstrip("\r\n") for line in sys.stdin))
    except ValueError as exc:
        raise SystemExit(f"{sys.argv[1]}: {exc}") from exc
