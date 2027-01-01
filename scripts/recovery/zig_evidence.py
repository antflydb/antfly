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

_HEADER = re.compile(r"^(?P<index>[1-9][0-9]*)/(?P<total>[1-9][0-9]*) ")
# Zig also reports the aggregate for tests counted by Maker. Custom runners
# emit their own records, so this total need not include every named test.
_SUMMARY = re.compile(
    r"Build Summary: (?P<ok>[1-9][0-9]*)/(?P<steps>[1-9][0-9]*) steps succeeded"
    r"(?:; (?P<passed>0|[1-9][0-9]{0,19})/(?P<tests>[1-9][0-9]{0,19}) tests passed"
    r"(?: \((?P<skipped>[1-9][0-9]{0,19}) skipped\))?)?"
)
_COUNTS = re.compile(
    r"(?P<passed>[0-9]+) passed; (?P<skipped>[0-9]+) skipped; "
    r"(?P<failed>[0-9]+) failed; (?P<leaked>[0-9]+) leaked\."
)
_FAILED = re.compile(
    r"^error: (?:[1-9][0-9]* compilation error|process exited|the following build command failed)"
)


def require_passes(lines, names, *, observe=None, exact_suite=()):
    """Return completed declarations and optionally require one intact runner.

    Shared tests may execute under multiple targets. An exact suite instead
    owns one invocation per containing build, including its outcome counts.
    """
    required = tuple(names)
    expected = set(required)
    if not expected or "" in expected or len(required) != len(expected):
        raise ValueError("empty or repeated Zig test requirement")
    suite = frozenset(exact_suite)
    if not suite <= expected:
        raise ValueError("unknown Zig suite test")
    started = set()
    completed = False
    owner = None
    missing = expected.copy()
    current = None
    pending = False
    for line in lines:
        line = line.rstrip("\r\n")
        # The runner can print "failed command" after a passing test
        # with stderr. Use the actual outcomes and the enclosing build.
        if line.startswith("Build Summary:"):
            summary = _SUMMARY.fullmatch(line)
            if (
                not summary
                or summary["ok"] != summary["steps"]
                or current is not None
                or (
                    summary["tests"] is not None
                    and int(summary["passed"]) + int(summary["skipped"] or 0)
                    != int(summary["tests"])
                )
            ):
                raise ValueError("unsuccessful encryption component build")
            if started:
                raise ValueError("missing engine evidence for complete Zig suite")
            completed = False
            pending = False
            continue
        counts = _COUNTS.fullmatch(line)
        if (
            counts and (counts["failed"] != "0" or counts["leaked"] != "0")
        ) or _FAILED.match(line):
            raise ValueError("failed encryption component")
        if counts and started:
            if (
                current is not None
                or started != suite
                or counts["passed"] != str(len(suite))
                or counts["skipped"] != "0"
            ):
                raise ValueError("missing engine evidence for complete Zig suite")
            started.clear()
            completed = True
        if header := _HEADER.match(line):
            if current is not None:
                raise ValueError(f"missing engine test outcome {current}")
            pending = True
            # The prefix is the module path. A filter, a suffix of a
            # longer test name or diagnostic text cannot select a test.
            prefix, marker, line = line[header.end() :].partition("...")
            module, test, name = ("." + prefix).partition(".test.")
            if not marker or not test or " " in module:
                name = None
            elif name.startswith("test."):
                # A module named test.zig ends in .test.test.<declaration>.
                # Resolve only this adjacent marker. A later ".test." inside
                # a real declaration cannot turn a suffix into another result.
                nested = name.removeprefix("test.")
                if nested in expected:
                    if name in expected:
                        raise ValueError(f"ambiguous Zig test name {name}")
                    module += ".test"
                    name = nested
            if started or name in suite:
                if completed or name in started:
                    raise ValueError("duplicate engine evidence for Zig suite")
                if (
                    name not in suite
                    or header["index"] != str(len(started) + 1)
                    or header["total"] != str(len(suite))
                    or (started and module != owner)
                ):
                    raise ValueError("missing engine evidence for contiguous Zig suite")
                started.add(name)
                owner = module
            if name not in expected:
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
