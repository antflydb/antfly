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
import shlex
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
GATES = ROOT / "zig/build_support/antfly/test_gate_coverage.zig"


def declared_gates(text: str) -> list[str]:
    block = re.search(
        r"pub const ci_gates = \[_\]\[\]const u8\{(.*?)\};", text, re.DOTALL
    )
    if block is None:
        raise SystemExit(f"{GATES}: ci_gates not found")
    gates = re.findall(r'"([^"]+)"', block.group(1))
    aggregate = re.search(r'pub const aggregate_name = "([^"]+)";', text)
    if aggregate is None:
        raise SystemExit(f"{GATES}: aggregate_name not found")
    return [*gates, aggregate.group(1)]


def commands(script: str):
    """Read literal shell commands, including continued lines and pipelines.

    Yields each command with the operator that follows it and the next
    command, so callers can tell when a failure is suppressed.
    """
    for line in script.replace("\\\n", " ").splitlines():
        # Redirections such as `2>&1` and `&>log` are not control operators.
        line = re.sub(r"\d*>&\d+", " ", line).replace("&>", ">")
        lexer = shlex.shlex(line, posix=True, punctuation_chars=";|&")
        lexer.whitespace_split = True
        try:
            tokens = list(lexer)
        except ValueError:
            continue  # continuation inside a quoted string
        segments = []
        command = []
        for token in [*tokens, ";"]:
            if token in {";", "|", "||", "&&", "&"}:
                if command:
                    segments.append((command, token))
                command = []
            else:
                command.append(token)
        # A `|| fallback` or trailing `&` applies to the whole pipeline, not
        # just its last command: `zig build x | tee log || true` suppresses
        # the build's failure too. Report each command with the operator that
        # ends its pipeline and the command after that operator.
        for index, (words, _) in enumerate(segments):
            end = index
            while segments[end][1] == "|" and end + 1 < len(segments):
                end += 1
            operator = segments[end][1]
            following = segments[end + 1][0] if end + 1 < len(segments) else []
            yield words, operator, following


def failure_suppressed(operator: str, following: list[str]) -> bool:
    """Whether `cmd || fallback` (or a backgrounded `cmd &`) hides a failure."""
    if operator == "&":
        return True
    if operator != "||":
        return False
    # `|| exit 1` and `|| false` still fail the step.
    if following[:1] == ["false"]:
        return False
    if following[:1] == ["exit"] and following[1:2] and following[1] != "0":
        return False
    return True


# Build-runner options that print information and exit without running steps.
NON_EXECUTING_BUILD_OPTIONS = {
    "-h",
    "--help",
    "-l",
    "--list-steps",
    "--version",
    "--fetch",
}


def build_targets(script: str):
    for words, operator, following in commands(script):
        if words[0] in {"echo", "printf"}:
            continue
        if failure_suppressed(operator, following):
            continue
        for index, word in enumerate(words):
            if word == "zig" and words[index + 1 : index + 2] == ["build"]:
                start = index + 2
            elif (
                word.endswith("/run_bounded_zig_build.py") and "build" in words[index:]
            ):
                start = words.index("build", index) + 1
            else:
                continue
            # A filtered compilation (e.g. the external lake qualification)
            # cannot vouch for the default compile and runtime selections.
            # Any build option ending in test-filter (-Dtest-filter,
            # -Dvideo-test-filter, ...) narrows the compiled selection.
            if any(
                arg.startswith("-D") and re.match(r"-D[a-z0-9-]*test-filter=", arg)
                for arg in words[start:]
            ):
                break
            args = words[start:]
            separator = args.index("--") if "--" in args else len(args)
            if any(arg in NON_EXECUTING_BUILD_OPTIONS for arg in args[:separator]):
                break
            # Test runners accept passthrough filters after `--`. A run that
            # narrows its selection there cannot vouch for the whole step.
            if narrows_runtime_selection(args[separator + 1 :]):
                break
            for arg in args[:separator]:
                if re.fullmatch(r"[a-z][a-z0-9-]*", arg):
                    yield arg
            break


def narrows_runtime_selection(runtime_args: list[str]) -> bool:
    """Whether test-runner arguments select, skip or merely list tests."""
    for arg in runtime_args:
        # --list-tests prints the selection and --validate-selection checks
        # it; both exit without running a test.
        if (
            "filter" in arg
            or arg.startswith("--list")
            or arg == "--validate-selection"
            or not arg.startswith("-")
        ):
            return True
    return False


def statically_disabled(condition) -> bool:
    """Whether an `if:` can never run, as a YAML boolean or an expression."""
    if condition is False:
        return True
    if not isinstance(condition, str):
        return False
    text = condition.strip()
    if text.startswith("${{") and text.endswith("}}"):
        text = text[3:-2].strip()
    return text in {"false", "0", "''", '""', "null"}


def advisory(entry: dict) -> bool:
    """A job or step whose failure cannot fail the workflow."""
    return entry.get("continue-on-error") in {True, "true", "${{ true }}"}


def workflow_targets(root: Path) -> set[str]:
    runs = []
    for path in sorted((root / ".github/workflows").glob("*.y*ml")):
        for job in yaml.safe_load(path.read_text()).get("jobs", {}).values():
            if statically_disabled(job.get("if")) or advisory(job):
                continue
            for step in job.get("steps", []):
                if not isinstance(step.get("run"), str):
                    continue
                if statically_disabled(step.get("if")) or advisory(step):
                    continue
                runs.append(step["run"])

    # Follow the repo's specific CI entry points, including the selected
    # subcommand. A standalone script or an unused Make target proves nothing.
    targets = {target for run in runs for target in build_targets(run)}
    for run in runs:
        for words, operator, following in commands(run):
            # A CI script whose failure is suppressed cannot enforce a gate.
            if failure_suppressed(operator, following):
                continue
            if words[0] == "bash":
                words = words[1:]
            if not words:
                continue
            entry = words[0].removeprefix("$GITHUB_WORKSPACE/").removeprefix("./")
            if entry == "scripts/ci/zig-tla-verify.sh":
                targets.update(build_targets((root / entry).read_text()))
            elif entry == "scripts/ci/zig_vopr_qualify.sh" and words[1:] in (
                ["runtime"],
                ["audit"],
            ):
                body = (root / entry).read_text().partition(f"  {words[1]})")[2]
                targets.update(build_targets(body.partition(";;")[0]))
            elif entry == "scripts/ci/check.sh" and words[1:] == ["memory"]:
                body = (root / entry).read_text().partition("check_memory() {")[2]
                targets.update(build_targets(body.partition("\n}")[0]))
            elif entry == "scripts/ci/run-zig-unit-tests.sh":
                script = (root / entry).read_text()
                targets.update(build_targets(script))
                if any(
                    "make" in cmd
                    and "zig-unit-test" in cmd
                    and not failure_suppressed(op, nxt)
                    for cmd, op, nxt in commands(script)
                ):
                    make = (root / "zig/Makefile").read_text()
                    recipe = make.partition("\nunit-test:")[2].partition("\n\n")[0]
                    for line in recipe.splitlines():
                        targets.update(build_targets(line.rstrip("\\")))
    return targets


def main() -> int:
    gates = declared_gates(GATES.read_text())
    targets = workflow_targets(ROOT)
    missing = [gate for gate in gates if gate not in targets]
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
