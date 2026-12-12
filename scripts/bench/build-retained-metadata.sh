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
cd "$(dirname "$0")/../../zig"
exec zig build-exe -OReleaseFast -target "${TARGET:-native-linux-musl}" -lc \
  --dep vi --dep antfly_platform --dep bench_io -Mroot=bench/vectors/retained_metadata.zig \
  --dep antfly_hash --dep antfly_platform -Mvi=lib/vectorindex/src/mod.zig \
  -Mantfly_hash=lib/hash/src/mod.zig -Mantfly_platform=lib/platform/src/root.zig \
  -Mbench_io=pkg/antfly-embedded/src/storage/benchmark_device_io.zig "$@"
