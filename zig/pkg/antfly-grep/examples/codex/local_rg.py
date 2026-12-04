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

"""Opt-in Codex PreToolUse example for simple local rg commands on POSIX."""

import json
import os
import re
import shlex
import shutil
import sys

# Match literal shell words only. Bare expansions, operators, compound quoting,
# escaping outside single quotes, and shell-specific syntax all pass through.
WORD = re.compile(r"""(?:(?!=)[A-Za-z0-9_./:=,@%+-]+|'[^'\r\n]*'|"[^"$`\\!\r\n]*")""")
FLAGS = {
    "--files",
    "--line-number",
    "--ignore-case",
    "--fixed-strings",
    "--word-regexp",
    "--count",
    "--only-matching",
    "--files-with-matches",
    "--hidden",
    "--no-heading",
    "--no-filename",
    "--with-filename",
    "--smart-case",
    "--invert-match",
}
VALUE_FLAGS = {"-e", "--regexp", "-g", "--glob", "-t", "--type"}


def local_arguments(command):
    if not isinstance(command, str) or not command.startswith("rg "):
        return False
    # Grep reads argv after the shell has parsed it. Only inspect syntax whose
    # tokenization is unambiguous; the rewrite retains the original argument text.
    pos = 2
    arguments = []
    while pos < len(command):
        if command[pos] != " ":
            return False
        pos += 1
        if pos == len(command) or command[pos] == " ":
            continue
        word = WORD.match(command, pos)
        if not word:
            return False
        token = word.group()
        arguments.append(token[1:-1] if token[0] in ("'", '"') else token)
        pos = word.end()

    options = True
    take_value = False
    for arg in arguments:
        if take_value:
            if arg.startswith("-"):
                return False
            take_value = False
        elif options and arg == "--":
            options = False
        elif options and arg in VALUE_FLAGS:
            take_value = True
        elif options and arg.startswith("-") and arg != "-":
            if arg not in FLAGS and not re.fullmatch(r"-[niFwcolHsvS]+", arg):
                return False
    return bool(arguments) and not take_value


def response(event):
    if event.get("tool_name") != "Bash" or event.get("hook_event_name") != "PreToolUse":
        return {}
    command = event.get("tool_input", {}).get("command")
    if (
        os.name != "posix"
        or os.environ.get("RIPGREP_CONFIG_PATH")
        or not local_arguments(command)
    ):
        return {}
    binary = shutil.which("antfly-grep")
    if not binary or not os.path.isabs(binary):
        return {}
    # Pin local selection even if the execution shell has a default indexed table.
    # A leading flag also keeps patterns like "ask" from becoming CLI subcommands.
    rewritten = (
        "env -u ANTFLY_GREP_TABLE_CONFIG "
        + shlex.quote(binary)
        + " --no-config"
        + command[2:]
    )
    return {
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "permissionDecision": "allow",
            "updatedInput": {"command": rewritten},
        }
    }


if __name__ == "__main__":
    print(json.dumps(response(json.load(sys.stdin))))
