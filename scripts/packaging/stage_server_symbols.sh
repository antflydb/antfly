#!/usr/bin/env bash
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

# Preserve the exact link used for the server. A second link can have different
# addresses even when it was built from the same source and toolchain.
set -euo pipefail

target="${1:?target}"
binary="${2:?linked server}"
staged="${3:?staged server}"
symbols="${4:?symbols directory}"
strip="${5:?strip setting}"

server_map="${6:-}"

if [ -n "$server_map" ]; then
  test -s "$server_map"
  cp "$binary" "$staged"
else
  # Read the complete stream under pipefail. A global entry point alone is
  # insufficient for symbolication of internal storage functions.
  if ! llvm-nm --defined-only "$binary" | awk '$2 == "t" { found = 1 } END { exit !found }'; then
    echo "server link has no local function symbols" >&2
    exit 1
  fi

  if [ "$strip" = true ]; then
    case "$target" in
      *macos*) llvm-strip -S -x -o "$staged" "$binary" ;;
      *linux*) llvm-strip --strip-all -o "$staged" "$binary" ;;
      *) echo "unsupported server symbol target: $target" >&2; exit 2 ;;
    esac
  else
    cp "$binary" "$staged"
  fi
fi
test -x "$staged"

mkdir -p "$symbols"
case "$target" in
  *macos*)
    uuid="$(llvm-dwarfdump --uuid "$binary" | awk '/^UUID:/ {print $2}')"
    if [ -z "$uuid" ] || [ "$uuid" != "$(llvm-dwarfdump --uuid "$staged" | awk '/^UUID:/ {print $2}')" ]; then
      echo "missing or mismatched server UUID after stripping" >&2
      exit 1
    fi
    printf '%s\n' "$uuid" > "$symbols/uuid.txt"
    ;;
esac
# The shipped binary digest identifies Linux links even without a build ID.
python3 - "$staged" "$server_map" > "$symbols/antfly.sha256" <<'PY'
import hashlib
import sys
digest = hashlib.sha256()
with open(sys.argv[1], "rb") as server:
    for block in iter(lambda: server.read(1024 * 1024), b""):
        digest.update(block)
if sys.argv[2]:
    with open(sys.argv[2]) as link_map:
        storage = False
        for count, line in enumerate(link_map):
            if line.startswith("#"):
                expected = f"# sha256 {digest.hexdigest()} functions {count}"
                if line.strip() != expected or link_map.readline():
                    sys.exit("server map does not match the staged executable or function count")
                break
            start, end, name = line.rstrip().split(" ", 2)
            if int(start, 16) >= int(end, 16):
                sys.exit("invalid server map address range")
            if name.startswith((".Lstorage.", "l_storage.")):
                storage = True
        else:
            sys.exit("incomplete server map")
        if not storage:
            sys.exit("server map lacks internal storage functions")
print(digest.hexdigest(), " antfly")
PY
if [ -n "$server_map" ]; then
  cp "$server_map" "$symbols/antfly.map"
else
  cp "$binary" "$symbols/antfly"
fi
