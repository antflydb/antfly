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

prefix=${1:?supply an absolute installation directory}
root=$(git rev-parse --show-toplevel)
contract=${2:?supply the candidate compatibility manifest}
ripgrep=$(jq -er .target.ripgrep "$contract")
pcre2=$(jq -er .target.pcre2 "$contract")
mkdir -p "$prefix/src"
cd "$prefix/src"

# The upstream Linux ripgrep 16 binary bundles PCRE2 10.46. Build the
# fixture's 10.45 library and link it statically into the test oracle.
curl --fail --location --retry 3 "https://github.com/PCRE2Project/pcre2/releases/download/pcre2-$pcre2/pcre2-$pcre2.tar.gz" -o pcre2.tar.gz
echo '0e138387df7835d7403b8351e2226c1377da804e0737db0e071b48f07c9d12ee  pcre2.tar.gz' | sha256sum -c -
tar -xzf pcre2.tar.gz
cmake -S "pcre2-$pcre2" -B pcre2-build -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_INSTALL_PREFIX="$prefix" -DCMAKE_INSTALL_LIBDIR=lib -DBUILD_SHARED_LIBS=OFF \
  -DPCRE2_BUILD_TESTS=OFF -DPCRE2_BUILD_PCRE2GREP=OFF -DPCRE2_SUPPORT_JIT=ON
cmake --build pcre2-build --parallel 4
cmake --install pcre2-build

# pcre2-sys uses pkg-config when PCRE2_SYS_STATIC=0. Its built-in fallback
# is a different PCRE2 version, so check the resulting executable as well.
revision=669cb4c755db20b26c3af3d923c042ae224c7496
PKG_CONFIG_PATH="$prefix/lib/pkgconfig" PCRE2_SYS_STATIC=0 \
  CARGO_TARGET_DIR="$root/rs/target/grep-oracle" cargo install --locked \
  --git https://github.com/BurntSushi/ripgrep --rev "$revision" \
  --features pcre2 --root "$prefix" ripgrep
version=$("$prefix/bin/rg" --version)
runtime=$("$prefix/bin/rg" --pcre2-version)
echo "$version"
[[ "${version%%$'\n'*}" == "ripgrep $ripgrep (rev ${revision:0:10})" ]]
[[ "$runtime" == "PCRE2 $pcre2 is available"* ]]
