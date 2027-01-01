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
  cat >&2 <<'EOF'
usage: build_zig_release_archive.sh --version VERSION --target TARGET --archive-name NAME --out-dir DIR [--source-root DIR] [--product server|embedded] [--apple-providers auto|true|false] [--apple-bridge-dir DIR] [--metal true|false] [--system-blas true|false] [--optimize MODE] [--strip true] [--jobs N] [--memory-overrides NAME=SIZE,...]

Builds the native Antfly Zig runtime and writes a release archive whose root
contains:
  antfly and completions/ (server only)
  lib/, include/antfly.h, and share/
  README.md, LICENSE, LICENSING.md, and THIRD_PARTY_NOTICES.md
  scripts/{apache_engine_files.txt,source_license_roots.json,embedded_asset_licenses.json}
  LICENSES/Apache-2.0.txt and third-party notices
The embedded product is a library-only archive with no public executables.
EOF
}

product=server
source_root=
version=
target=
archive_name=
out_dir=
metal=false
apple_providers=auto
apple_bridge_dir=
system_blas=false
optimize=fast
strip=true
jobs=
memory_overrides=

while [ "$#" -gt 0 ]; do
  case "$1" in
    --source-root)
      source_root="${2:?missing --source-root value}"
      shift 2
      ;;
    --product)
      product="${2:?missing --product value}"
      shift 2
      ;;
    --version)
      version="${2:?missing --version value}"
      shift 2
      ;;
    --target)
      target="${2:?missing --target value}"
      shift 2
      ;;
    --archive-name)
      archive_name="${2:?missing --archive-name value}"
      shift 2
      ;;
    --out-dir)
      out_dir="${2:?missing --out-dir value}"
      shift 2
      ;;
    --apple-bridge-dir)
      apple_bridge_dir="${2:?missing --apple-bridge-dir value}"
      shift 2
      ;;
    --apple-providers)
      apple_providers="${2:?missing --apple-providers value}"
      shift 2
      ;;
    --metal)
      metal="${2:?missing --metal value}"
      shift 2
      ;;
    --system-blas)
      system_blas="${2:?missing --system-blas value}"
      shift 2
      ;;
    --optimize)
      optimize="${2:?missing --optimize value}"
      shift 2
      ;;
    --strip)
      strip="${2:?missing --strip value}"
      shift 2
      ;;
    --memory-overrides)
      memory_overrides="${2:?missing --memory-overrides value}"
      shift 2
      ;;
    --jobs)
      jobs="${2:?missing --jobs value}"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      usage
      echo "unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

case "$product" in
  server|embedded) ;;
  *) echo "invalid --product: $product (expected server or embedded)" >&2; exit 2 ;;
esac

if [ -z "$version" ] || [ -z "$target" ] || [ -z "$archive_name" ] || [ -z "$out_dir" ]; then
  usage
  exit 2
fi

if [ -n "$jobs" ] && ! [[ "$jobs" =~ ^[1-9][0-9]*$ ]]; then
  usage
  echo "--jobs must be a positive integer, got: $jobs" >&2
  exit 2
fi

case "$optimize" in
  debug|safe|fast|small) ;;
  *)
    usage
    echo "--optimize must be one of debug, safe, fast, small; got: $optimize" >&2
    exit 2
    ;;
esac

if [ "$strip" != true ]; then
  echo "Release archives require --strip true. Use zig build directly for debug binaries." >&2
  exit 2
fi

if [ "$apple_providers" = auto ]; then
  case "$target" in *macos*) apple_providers=true ;; *) apple_providers=false ;; esac
fi
case "$apple_providers" in
  true|false) ;;
  *) echo "--apple-providers must be auto, true or false" >&2; exit 2 ;;
esac
if [ "$apple_providers" = true ]; then
  case "$target" in
    *macos*) ;;
    *) echo "--apple-providers requires a macOS target" >&2; exit 2 ;;
  esac
fi

# Ubuntu installs the Mach-O linker under LLVM's versioned bindir. Resolve
# it before compiling so a missing cross-link tool fails in seconds, not hours.
case "$target" in
  *macos*)
    if [ "$(uname -s)" != Darwin ]; then
      if ! command -v ld64.lld >/dev/null 2>&1; then
        llvm_bin="$(llvm-config --bindir 2>/dev/null || true)"
        if [ -n "$llvm_bin" ] && [ -x "$llvm_bin/ld64.lld" ]; then
          export PATH="$llvm_bin:$PATH"
        fi
      fi
      if ! command -v ld64.lld >/dev/null 2>&1 || ! command -v llvm-nm >/dev/null 2>&1; then
        echo "macOS cross builds require ld64.lld and llvm-nm; install LLVM/lld and put LLVM's bin directory on PATH" >&2
        exit 2
      fi
      ld64.lld --version
    fi
    ;;
esac

# Release workflows run this script from the pinned controller checkout.
# Build code, assets and the reproducible timestamp belong to the source.
repo_root="$(cd "${source_root:-$(dirname "${BASH_SOURCE[0]}")/../..}" && pwd)"
source_date_epoch="${SOURCE_DATE_EPOCH:-$(git -C "$repo_root" show -s --format=%ct HEAD)}"
if ! [[ "$source_date_epoch" =~ ^[0-9]+$ ]]; then
  echo "SOURCE_DATE_EPOCH must be a non-negative integer, got: $source_date_epoch" >&2
  exit 2
fi
export SOURCE_DATE_EPOCH="$source_date_epoch"

work_root="${RUNNER_TEMP:-${TMPDIR:-/tmp}}/antfly-zig-release-${product}-${target}"
prefix="${work_root}/zig-out"
stage="${work_root}/stage"
# Keep project objects outside product scratch so CLI and library archive
# builds can reuse compatible compile results.
# Zig keys these objects by source, toolchain, target and compile options.
local_cache="$repo_root/.zig-cache/release"
cache_root="${ANTFLY_ZIG_CACHE_ROOT:-${RUNNER_TEMP:-${TMPDIR:-/tmp}}/zig-cache}"

if [ -z "${ANTFLY_ZIG_CACHE_ROOT:-}" ] && [ -d /mnt/cache ] && [ -w /mnt/cache ]; then
  cache_root=/mnt/cache/zig
fi

lite_library_name() {
  case "$1" in
    *macos*) echo "libantfly.dylib" ;;
    *windows*) echo "antfly.dll" ;;
    *) echo "libantfly.so" ;;
  esac
}

lite_library_archive_path() {
  case "$1" in
    *windows*) echo "./bin/$(lite_library_name "$1")" ;;
    *) echo "./lib/$(lite_library_name "$1")" ;;
  esac
}

lite_lib_name="$(lite_library_name "$target")"
lite_lib_archive_path="$(lite_library_archive_path "$target")"
lite_lib_prefix_path="$prefix/${lite_lib_archive_path#./}"

cuda=false
pjrt=false
case "$target" in
  *-linux-gnu | *-linux-gnu.*)
    # Driver and PJRT plugins use the host glibc ABI. Keep the portable musl
    # archives CPU-only and put runtime-loaded integrations in GNU archives.
    cuda=true
    pjrt=true
    ;;
esac

rm -rf "$work_root"
mkdir -p "$prefix" "$stage" "$local_cache" "$cache_root/global" "$out_dir"

zig_build_options=(
  -Dtarget="$target"
  -Doptimize="$optimize"
  -Dcpu=baseline
  -Dantfly-version="$version"
  -Dmetal="$metal"
  -Dcuda="$cuda"
  -Dpjrt="$pjrt"
  -Dsystem-blas="$system_blas"
)
zig_build_options+=(-Dapple-providers="$apple_providers")
if [ -n "$memory_overrides" ]; then
  zig_build_options+=("-Dmemory-overrides=$memory_overrides")
fi
if [ "$product" = server ]; then zig_build_options+=(-Dantfly-bin-name=antfly); fi
if [ -n "$apple_bridge_dir" ]; then
  apple_bridge_dir="$(cd "$apple_bridge_dir" && pwd -P)"
  if [ "$apple_providers" != true ]; then
    echo "--apple-bridge-dir requires enabled Apple providers" >&2
    exit 2
  fi
  bridge_arch=arm64
  case "$target" in x86_64-*) bridge_arch=x86_64 ;; esac
  python3 "$repo_root/scripts/packaging/apple_bridge.py" verify \
    --directory "$apple_bridge_dir" --architecture "$bridge_arch"
  zig_build_options+=(-Dapple-bridge-path="$apple_bridge_dir/libantfly-apple.dylib")
fi

zig_install_args=(
  --prefix "$prefix"
  --cache-dir "$local_cache"
)

run_zig_build_steps() {
  # Use the bounded runner's host/cgroup budget on every target. A fixed cap
  # left larger release runners idle by preventing independent units from
  # overlapping even when their reservations fit within 80% of container RAM.
  local -a command=(
    python3
    "$repo_root/zig/tools/run_bounded_zig_build.py"
    --zig
    zig
  )
  command+=(-- build --summary all)

  if [ "$product" = embedded ]; then
    command+=(--build-file embedded.build.zig)
  fi
  if [ -n "$jobs" ]; then
    command+=("-j$jobs")
  fi
  command+=("${zig_build_options[@]}" -Dstrip="$strip" "$@" "${zig_install_args[@]}")
  ZIG_GLOBAL_CACHE_DIR="$cache_root/global" "${command[@]}"
}

run_zig_build_steps_with_retry() {
  local label="$1"
  shift
  local first_attempt_log="$work_root/${label}-attempt-1.log"
  local retry_log="$work_root/${label}-attempt-2.log"
  local status

  set +e
  run_zig_build_steps "$@" 2>&1 | tee "$first_attempt_log"
  status=${PIPESTATUS[0]}
  set -e

  if [ "$status" -eq 0 ]; then
    return 0
  fi

  # Zig 0.16 can fail a first ARM64 release compile in LLVM's allocation path
  # even though the runner has ample available memory. This has occurred in the
  # historical Linux small build and in the current Linux and macOS
  # fast builds. A replay retains completed work in the local cache and
  # starts LLVM in a fresh process. Limit the retry to those observed production
  # combinations and allocation signatures so unrelated errors fail immediately.
  case "$target:$optimize" in
    aarch64-linux-musl:small | \
    aarch64-linux-musl:fast | \
    aarch64-macos*:fast) ;;
    *) return "$status" ;;
  esac
  if ! grep -Eq 'std::bad_alloc|LLVM ERROR: out of memory|Buffer allocation failed' "$first_attempt_log"; then
    return "$status"
  fi

  echo "::warning::Zig ARM64 release build hit a compiler allocation failure; retrying $label once with the populated local cache"
  set +e
  run_zig_build_steps "$@" 2>&1 | tee "$retry_log"
  status=${PIPESTATUS[0]}
  set -e
  return "$status"
}

# Always use the shipping link for private maps. Only an explicitly selected
# historical source checkout may predate the map option. If just one of the
# option or helper is missing, fail instead of silently changing build profiles.
server_map=
if [ "$product" = server ] && [ -n "${ANTFLY_RELEASE_SYMBOLS_DIR:-}" ]; then
  if [ -z "$source_root" ] || [ -f "$repo_root/zig/tools/server_link_map.py" ] ||
     grep -Fq '"server-link-map"' "$repo_root/zig/build.zig"; then
    server_map="$prefix/antfly.map"
  fi
fi

(
  cd "$repo_root/zig"
  if [ "$product" = embedded ]; then
    run_zig_build_steps_with_retry archive libantfly
  elif [ -n "$server_map" ]; then
    run_zig_build_steps_with_retry archive -Dserver-link-map=true antfly libantfly
  elif [ -n "${ANTFLY_RELEASE_SYMBOLS_DIR:-}" ]; then
    # Historical tag replay only. Preserve the exact binary before stripping.
    strip=false run_zig_build_steps_with_retry symbols antfly
    run_zig_build_steps_with_retry archive libantfly
  else
    run_zig_build_steps_with_retry archive antfly libantfly
  fi
)

test -f "$prefix/include/antfly.h"
if [ ! -f "$lite_lib_prefix_path" ]; then
  echo "missing Antfly C ABI library: $lite_lib_prefix_path" >&2
  exit 1
fi
if [ "$product" = server ]; then
  test -x "$prefix/bin/antfly"
  if [ -n "${ANTFLY_RELEASE_SYMBOLS_DIR:-}" ]; then
    bash "$(dirname "${BASH_SOURCE[0]}")/stage_server_symbols.sh" \
      "$target" "$prefix/bin/antfly" "$stage/antfly" "$ANTFLY_RELEASE_SYMBOLS_DIR" "$strip" "$server_map"
  else
    cp "$prefix/bin/antfly" "$stage/antfly"
  fi
fi
if [ "$apple_providers" = true ] && [ ! -f "$prefix/lib/libantfly-apple.dylib" ]; then
  echo "missing native Apple bridge: $prefix/lib/libantfly-apple.dylib" >&2
  exit 1
fi
if [ -d "$prefix/share" ]; then
  cp -R "$prefix/share" "$stage/share"
fi
python3 "$repo_root/scripts/packaging/render_libantfly_pkgconfig.py" \
  --version "$version" --out "$prefix/lib/pkgconfig/libantfly.pc"
if [ -d "$prefix/lib" ]; then
  cp -R "$prefix/lib" "$stage/lib"
fi
if [ -d "$prefix/include" ]; then
  cp -R "$prefix/include" "$stage/include"
fi
if [ "$product" = embedded ]; then
  cp "$repo_root/scripts/packaging/embedded-release-README.md" "$stage/README.md"
else
  cp "$repo_root/README.md" "$stage/README.md"
fi
cp "$repo_root/LICENSING.md" "$stage/LICENSING.md"
mkdir -p "$stage/scripts"
cp "$repo_root/scripts/apache_engine_files.txt" "$stage/scripts/apache_engine_files.txt"
cp "$repo_root/scripts/source_license_roots.json" "$stage/scripts/source_license_roots.json"
cp "$repo_root/scripts/embedded_asset_licenses.json" "$stage/scripts/embedded_asset_licenses.json"
mkdir -p "$stage/LICENSES"
cp "$repo_root/LICENSES/Apache-2.0.txt" "$stage/LICENSES/Apache-2.0.txt"
cp -R "$repo_root/LICENSES/third-party" "$stage/LICENSES/third-party"
cp "$repo_root/LICENSES/Apache-2.0.txt" "$stage/LICENSE"
cp "$repo_root/THIRD_PARTY_NOTICES.md" "$stage/THIRD_PARTY_NOTICES.md"
if [ "$product" = server ]; then
  "$repo_root/scripts/completions.sh" "$stage/completions"
fi

python3 "$repo_root/scripts/packaging/create_reproducible_tar.py" \
  --source "$stage" \
  --output "$out_dir/$archive_name" \
  --mtime "$source_date_epoch"
tar -tzf "$out_dir/$archive_name" > "$work_root/archive-contents.txt"
if [ "$product" = server ]; then
  grep -Fx "./antfly" "$work_root/archive-contents.txt" >/dev/null
fi

if [ "$product" = embedded ] && grep -Eq '^\./(antfly|antfly-lite|antfly-inference|antfly-inference-worker|antfly-inference-dev)$' "$work_root/archive-contents.txt"; then
  echo "Library archive unexpectedly contains a CLI executable" >&2
  exit 1
fi
if grep -Eq '^\./((bin/)?(grepaf|antfly-grep)(\.exe)?$|completions/(grepaf|antfly-grep)[^/]*|share/(grepaf|antfly-grep)(/|$)|share/man/man1/(grepaf|antfly-grep)\.1)' "$work_root/archive-contents.txt"; then
  echo "Grep belongs to its independent release" >&2
  exit 1
fi
grep -Fx "./include/antfly.h" "$work_root/archive-contents.txt" >/dev/null
grep -Fx "$lite_lib_archive_path" "$work_root/archive-contents.txt" >/dev/null
grep -Fx "./scripts/apache_engine_files.txt" "$work_root/archive-contents.txt" >/dev/null
grep -Fx "./THIRD_PARTY_NOTICES.md" "$work_root/archive-contents.txt" >/dev/null
if [ "$product" = server ]; then
  grep -Fx "./completions/antfly.bash" "$work_root/archive-contents.txt" >/dev/null
  grep -Fx "./completions/antfly.zsh" "$work_root/archive-contents.txt" >/dev/null
  grep -Fx "./completions/antfly.fish" "$work_root/archive-contents.txt" >/dev/null
fi
grep -Fx "./LICENSES/Apache-2.0.txt" "$work_root/archive-contents.txt" >/dev/null
if [ "$apple_providers" = true ]; then
  grep -Fx "./lib/libantfly-apple.dylib" "$work_root/archive-contents.txt" >/dev/null
fi
echo "wrote $out_dir/$archive_name"
