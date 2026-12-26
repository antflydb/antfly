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

# Renders attention descriptions, generates F64-referenced inputs and runs the
# Metal kernels on this Mac's GPU. Usage: run.sh [output-dir] [zig]
# Takes ~/laptop-gpu.lock around the GPU run only (mkdir lock, as shared hosts use).
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
tree="$(cd "$here/../../../../.." && pwd)"
out="${1:-$tree/zig/pkg/inference/.zig-cache/attention_gpu_check}"
zig="${2:-zig}"
mkdir -p "$out"
export ZIG_GLOBAL_CACHE_DIR="${ZIG_GLOBAL_CACHE_DIR:-$tree/zig/pkg/inference/.zig-cache/global}"
cache="$tree/zig/pkg/inference/.zig-cache"
(cd "$out" && "$zig" run -OReleaseFast --cache-dir "$cache" --dep tests -Mroot="$here/gen.zig" -Mtests="$tree/zig/lib/tile/src/attention_tests.zig")
xcrun -sdk macosx metal -std=metal3.2 -c "$out/rendered.metal" -o "$out/rendered.air"
swiftc -O "$here/run.swift" -o "$out/run" 2>/dev/null
until mkdir "$HOME/laptop-gpu.lock" 2>/dev/null; do sleep 20; done
trap 'rmdir "$HOME/laptop-gpu.lock"' EXIT
"$out/run" "$out"
