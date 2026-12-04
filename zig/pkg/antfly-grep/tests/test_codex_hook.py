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

"""Exercise the opt-in hook through its JSON protocol and a real CLI."""

import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import unittest

BINARY = Path(sys.argv.pop(1)).resolve()
HOOK = Path(__file__).resolve().parents[1] / "examples/codex/local_rg.py"


@unittest.skipUnless(os.name == "posix", "POSIX shell hook")
class HookTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        (self.bin / "antfly-grep").symlink_to(BINARY)
        self.env = {
            "HOME": str(self.root),
            "PATH": os.pathsep.join([str(self.bin), os.defpath]),
            "ANTFLY_GREP_TABLE_CONFIG": str(self.root / "missing-table.json"),
            "ANTFLY_GREP_CONFIG_PATH": str(self.root / "missing-config"),
        }

    def hook(self, command, **fields):
        event = {
            "hook_event_name": "PreToolUse",
            "tool_name": "Bash",
            "tool_input": {"command": command},
            **fields,
        }
        result = subprocess.run(
            [sys.executable, str(HOOK)],
            cwd=self.root,
            env=self.env,
            input=json.dumps(event),
            text=True,
            capture_output=True,
            check=True,
        )
        response = json.loads(result.stdout)
        if not response:
            return None
        hook = response["hookSpecificOutput"]
        self.assertEqual(hook["permissionDecision"], "allow")
        return hook["updatedInput"]["command"]

    def test_shell_and_unsupported_calls_pass_through(self):
        for command in (
            "rg x | sort",
            "rg a && rg b",
            "rg 'a'; exit",
            "rg x $(pwd)",
            "rg x\ncat foo",
            'rg "$HOME"',
            "rg -e",
            "rg --source all x",
            "rg --pre cat x",
            "rg x *.py",
            "rg =rg",
            "rg -h",
            "echo rg",
            "antfly-grep --source all x",
        ):
            with self.subTest(command=command):
                self.assertIsNone(self.hook(command))
        self.assertIsNone(self.hook("rg x", tool_name="apply_patch"))
        self.env["RIPGREP_CONFIG_PATH"] = "custom"
        self.assertIsNone(self.hook("rg x"))
        del self.env["RIPGREP_CONFIG_PATH"]
        self.env["PATH"] = str(self.root)
        self.assertIsNone(self.hook("rg x"))

    def test_implicit_input_with_null_stdin_and_with_a_pipe(self):
        (self.root / "note.txt").write_text("disk needle\n")
        command = self.hook("rg -n needle")
        self.assertIsNotNone(command)
        for stdin, expected in (
            ({"stdin": subprocess.DEVNULL}, b"note.txt:1:disk needle\n"),
            ({"input": b"pipe needle\n"}, b"1:pipe needle\n"),
        ):
            result = subprocess.run(
                command,
                shell=True,
                cwd=self.root,
                env=self.env,
                capture_output=True,
                timeout=10,
                **stdin,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout, expected)

    def test_searches_current_files_preserving_argv_output_and_exit_status(self):
        file = self.root / "work in progress.txt"
        file.write_text("old line\n")
        for pattern, code, stdout in (
            ("ask", 0, b"2:ask\n"),
            ("$(echo expanded);*", 0, b"3:$(echo expanded);*\n"),
            ("absent", 1, b""),
        ):
            command = "rg -nF " + shlex.quote(pattern) + " 'work in progress.txt'"
            rewritten = self.hook(command)
            self.assertIsNotNone(rewritten)
            file.write_text("old line\nask\n$(echo expanded);*\n")
            result = subprocess.run(
                rewritten,
                shell=True,
                cwd=self.root,
                env=self.env,
                capture_output=True,
                timeout=10,
            )
            self.assertEqual(result.returncode, code, result.stderr)
            self.assertEqual(result.stdout, stdout)
        self.assertIsNotNone(self.hook("rg --files -g '*.txt'"))
        self.assertIsNotNone(self.hook("rg ask ."))


if __name__ == "__main__":
    unittest.main()
