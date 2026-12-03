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

repo_root=$(CDPATH='' cd "$(dirname "$0")/../.." && pwd -P)
policy="$repo_root/scripts/ci/check_toolchain_policy.py"
policy_python=${ANTFLY_POLICY_PYTHON:-python3}

source "$repo_root/scripts/ci/disposable_cargo_target.sh"

section() {
  echo
  echo "==> $*"
}

check_generated_status() {
  local status
  status=$(git status --porcelain --untracked-files=all -- "$@")
  if [[ -n $status ]]; then
    echo "$status" >&2
    git diff -- "$@" >&2
    return 1
  fi
}

check_typescript() {
  section "Checking the TypeScript SDK and its consumers"
  (
    cd "$repo_root/ts"
    node scripts/run-pinned-toolchain.mjs pnpm --filter @antfly/sdk generate
    check_generated_status \
      packages/sdk/src/public-api.d.ts \
      packages/sdk/src/query.d.ts
    # Keep CPU-heavy builds separate from tests. The shared SDK runner is sized
    # for cost rather than maximum parallelism; letting Turbo run every phase at
    # once can starve browser-style user-event tests and leave timed-out input
    # work running into the next test.
    node scripts/run-pinned-toolchain.mjs pnpm exec turbo run lint typecheck build --concurrency=2
    node scripts/run-pinned-toolchain.mjs pnpm exec turbo run test --concurrency=1
    diff -qr apps/antfarm/dist ../zig/pkg/antfly/antfarm
  )
}

check_memory() {
  section "Checking native memory"
  (cd "$repo_root/zig" && zig build memory-test "-Dstrip=${ANTFLY_CI_ZIG_STRIP:-false}" --cache-dir .zig-cache)
}

check_sources() {
  # Native source integration consumes the shared E2E executable in
  # source-sdk-native. Keep this lane limited to portable Go checks.
  section "Checking portable source ingestion"
  (
    cd "$repo_root/go/pkg/sources"
    GOWORK=off go mod tidy
    git diff --exit-code -- go.mod go.sum
    GOWORK=off go vet ./...
    CGO_ENABLED=0 GOWORK=off go test -count=1 ./...
    CGO_ENABLED=1 GOWORK=off go test -race -count=1 ./...
  )
  section "Checking Grepstein source consumer"
  (
    cd "$repo_root/examples/grepstein"
    GOWORK=off GOEXPERIMENT=simd go mod tidy
    git diff --exit-code -- go.mod go.sum
    GOWORK=off GOEXPERIMENT=simd go vet ./...
    CGO_ENABLED=1 GOWORK=off GOEXPERIMENT=simd go test -race -count=1 ./...
    CGO_ENABLED=0 GOWORK=off GOEXPERIMENT=simd go build ./...
  )
}

check_sdk() {
  if [[ ${CI:-false} == true ]]; then
    with_disposable_cargo_target check_sdk_impl
  else
    check_sdk_impl
  fi
}

check_sdk_impl() {
  "$policy_python" -m unittest discover -s "$repo_root/scripts/ci" -p test_disposable_cargo_target.py
  if [[ -z ${ANTFLY_POLICY_PYTHON:-} ]]; then
    local build_python
    build_python=$(python3 "$policy" --get python-build)
    policy_python=$(uv python find "$build_python")
  fi

  section "Checking the repository toolchain policy"
  "$policy_python" "$policy"

  section "Checking the joined public OpenAPI contract"
  uv run --project "$repo_root/scripts" --locked python \
    "$repo_root/scripts/join_public_openapi.py" --compare openapi.yaml

  section "Checking shared generated identifier policy"
  uv run --project "$repo_root/scripts" --locked python \
    "$repo_root/scripts/generate_graph_identifier_policy.py" --check

  section "Checking the Python SDK"
  (
    cd "$repo_root/py/packages/sdk"
    uv run --locked python generate_client.py --check
    uv run --locked ruff check src tests
    uv run --locked pyright src tests
  )

  local python_versions
  python_versions=$("$policy_python" "$policy" --get python-supported)
  local version
  for version in $python_versions; do
    section "Testing the Python SDK on Python $version"
    (
      cd "$repo_root/py/packages/sdk"
      uv run --isolated --locked --python "$version" pytest tests
    )
    "$(uv python find "$version")" -m compileall -q \
      "$repo_root/py/packages/cli/src/antfly_cli"
  done

  section "Building the Python SDK distributions"
  (cd "$repo_root/py/packages/sdk" && uv build)

  check_typescript

  section "Checking the Go SDK"
  "$policy_python" -m unittest discover -s "$repo_root/scripts" -p test_generate_go_sdk.py
  (
    cd "$repo_root/go/pkg/sdk"
    GOWORK=off go generate ./...
    check_generated_status \
      chunking/openapi.gen.go \
      oapi/client.gen.go \
      admin/oapi/client.gen.go \
      oapi/validate.go \
      query/query.gen.go
    GOWORK=off go mod tidy
    git diff --exit-code -- go.mod go.sum
    GOWORK=off go vet ./...
    CGO_ENABLED=0 GOWORK=off go test -count=1 ./...
    CGO_ENABLED=1 GOWORK=off go test -race -count=1 ./...
  )


  section "Checking the Rust SDK"
  "$policy_python" -m unittest discover -s "$repo_root/scripts" -p test_sync_rust_sdk_spec.py
  "$policy_python" "$repo_root/scripts/sync_rust_sdk_spec.py" --check
  cargo fmt --manifest-path "$repo_root/rs/Cargo.toml" --all --check
  cargo test --locked --manifest-path "$repo_root/rs/Cargo.toml" --package antfly-sdk
  cargo package --locked --manifest-path "$repo_root/rs/Cargo.toml" --package antfly-sdk

  check_lite_bindings
  check_memory
}

# The embedded Lite bindings need a built libantfly to run their native
# tests. Here they get static checks and tests that run without the library.
# CI separately requires real native SDK tests through test-embedded-sdk-native.sh,
# reusing the E2E build installation instead of rebuilding Zig in each SDK job.
check_lite_bindings() {
  section "Checking the Go Lite binding"
  (
    # Vet compiles C declarations but does not link a native binary.
    # Give it the same install metadata as a real build, without building libantfly.
    metadata_root="$(mktemp -d)"
    trap 'rm -rf "$metadata_root"' EXIT
    python3 "$repo_root/scripts/packaging/render_libantfly_pkgconfig.py" \
      --version dev --out "$metadata_root/lib/pkgconfig/libantfly.pc"
    export PKG_CONFIG_PATH="$metadata_root/lib/pkgconfig${PKG_CONFIG_PATH:+:$PKG_CONFIG_PATH}"
    cd "$repo_root/go/pkg/embedded"
    GOWORK=off go mod tidy
    git diff --exit-code -- go.mod
    CGO_ENABLED=1 GOWORK=off go vet ./...
    CGO_ENABLED=1 GOWORK=off go vet -tags libantfly ./...
  )

  section "Checking the Python Lite binding"
  (
    cd "$repo_root/py/packages/embedded"
    uv run --locked ruff check .
    uv run --locked pyright
    ANTFLY_LIBRARY=/nonexistent uv run --locked pytest -q
    uv build
  )

  section "Checking the Rust Lite binding"
  cargo test --locked --manifest-path "$repo_root/rs/Cargo.toml" \
    --package antfly-embedded --package antfly-embedded-sys
  # The SQLx driver is optional; compile it here so its MSRV and API stay
  # covered even though its integration tests need a native libantfly.
  cargo test --locked --manifest-path "$repo_root/rs/Cargo.toml" \
    --package antfly-embedded --features sqlx
}

check_release() {
  section "Checking release packaging and scripts"
  "$repo_root/scripts/release/test.sh"
}

usage() {
  echo "usage: $0 {format|sdk|typescript|memory|sources|release|all} [format language ...]" >&2
  exit 2
}

command=${1:-}
shift || true
case "$command" in
  format)
    "$repo_root/scripts/format.sh" --check "$@"
    ;;
  sdk)
    check_sdk
    ;;
  typescript)
    check_typescript
    ;;
  memory)
    check_memory
    ;;
  sources)
    check_sources
    ;;
  release)
    check_release
    ;;
  all)
    "$repo_root/scripts/format.sh" --check
    check_sdk
    check_sources
    check_release
    ;;
  *)
    usage
    ;;
esac
