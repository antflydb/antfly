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

set -euo pipefail

usage() {
  printf 'usage: %s [--check|--check-inputs|--write]\n' "$0"
  printf '  --check         verify artifacts match runtime inputs, then load each on this Mac (default)\n'
  printf '  --check-inputs  verify artifacts match runtime inputs only\n'
  printf '  --write         recompile every artifact with the Xcode Metal toolchain (see METAL.md)\n'
}

mode="check"
case "${1:-}" in
  ""|--check) mode="check" ;;
  --check-inputs) mode="check-inputs" ;;
  --write) mode="write" ;;
  --help|-h) usage; exit 0 ;;
  *) usage; exit 2 ;;
esac

if [ "$(uname -s)" != "Darwin" ]; then
  printf 'error: Metal artifacts require macOS\n' >&2
  exit 1
fi

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
pkg_dir="$(cd "$script_dir/.." && pwd)"
artifact_dir="$pkg_dir/src/backends/metal_artifacts"
work_dir="$pkg_dir/.zig-cache/metal-artifacts"
rm -rf "$work_dir"
mkdir -p "$work_dir/inputs"
trap 'rm -rf "$work_dir"' EXIT

# Artifacts describe the default inputs; the tool refuses ANTFLY_ overrides.
build_tool() {
  clang -O1 -fobjc-arc -w -I "$pkg_dir/src/backends" "$script_dir/metal_artifact_inputs.m" \
    -framework Foundation -framework Metal -framework MetalPerformanceShaders -framework Accelerate \
    -o "$work_dir/metal-artifact-inputs"
}

if [ "$mode" != "write" ]; then
  build_tool
  if [ "$mode" = "check-inputs" ]; then
    "$work_dir/metal-artifact-inputs" check --no-device
  else
    "$work_dir/metal-artifact-inputs" check
  fi
  exit 0
fi

if ! xcrun -sdk macosx -f metal >/dev/null 2>&1; then
  printf 'error: the Metal compiler is unavailable; install Xcode and its Metal Toolchain (METAL.md)\n' >&2
  exit 1
fi
compiler="$(xcrun -sdk macosx metal --version | head -n 1)"

# Describe inputs with a tool built without the current artifacts, so a stale
# or missing header cannot affect what is written.
mkdir -p "$artifact_dir"
rm -f "$artifact_dir"/metal_artifacts.h "$artifact_dir"/*.metallib.lzfse
build_tool
"$work_dir/metal-artifact-inputs" inputs "$work_dir/inputs" > "$work_dir/names"

while read -r name; do
  flags=()
  while IFS= read -r flag; do flags+=("$flag"); done < "$work_dir/inputs/$name.flags"
  xcrun -sdk macosx metal -w "${flags[@]}" -c "$work_dir/inputs/$name.metal" -o "$work_dir/inputs/$name.air"
  xcrun -sdk macosx metallib "$work_dir/inputs/$name.air" -o "$work_dir/inputs/$name.metallib"
done < "$work_dir/names"

"$work_dir/metal-artifact-inputs" pack "$work_dir/inputs" "$artifact_dir" "$compiler"

# Verify the new artifacts with a tool that embeds them.
build_tool
"$work_dir/metal-artifact-inputs" check
