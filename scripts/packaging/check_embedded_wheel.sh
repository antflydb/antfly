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

# Run with the locked embedded test dependencies and one host-platform wheel.
set -euo pipefail
if [[ $# != 1 || ! -f "$1" || "$1" != *.whl ]]; then
    echo "usage: $0 <antfly-embedded-wheel>" >&2
    exit 2
fi
repo=$(cd "$(dirname "$0")/../.." && pwd)
python_bin=$(command -v python)
wheel_dir=$(cd "$(dirname "$1")" && pwd)
wheel="$wheel_dir/$(basename "$1")"
verify="$repo/scripts/packaging/check_embedded_wheel.py"
pin=$("$python_bin" -I "$verify" "$wheel")
site=$(mktemp -d "$wheel_dir/wheel-test.XXXXXXXX")
trap 'rm -rf -- "$site"' EXIT
uv pip install --python "$python_bin" --target "$site" --no-index --no-deps "$wheel"
"$python_bin" -I "$verify" "$wheel" --installed "$site" --pin "$pin"
unset ANTFLY_LIBRARY ANTFLY_LIB_DIR PYTHONPATH PYTEST_ADDOPTS
export ANTFLY_TEST_WHEEL_SITE="$site"
export PYTEST_DISABLE_PLUGIN_AUTOLOAD=1
cd "$repo/py/packages/embedded"
"$python_bin" -I -m pytest -q --rootdir=. --strict-markers --junitxml="$site/results.xml" \
    tests/test_released_plaintext_upgrade.py::test_released_plaintext_upgrade \
    tests/test_protected_archives.py::test_protected_archive_after_cold_open_and_nested_redaction \
    tests/test_protected_archives.py::test_managed_named_archive_requires_all_credentials_before_publication \
    tests/test_directory_graph_encryption.py \
    tests/test_directory_sparse_encryption.py::test_directory_sparse_index_restore_and_cold_search \
    tests/test_directory_vector_wal_encryption.py \
    tests/test_directory_leann_encryption.py \
    tests/test_protected_tables.py \
    tests/test_file_encryption.py::test_hosted_directory_exports_without_background_scheduler \
    tests/test_file_encryption.py::test_encrypted_owner_authenticates_each_open \
    tests/test_file_encryption.py::test_encrypted_multitable_archive_recovers_under_independent_keys \
    tests/test_file_encryption.py::test_encrypted_restore_discards_interrupted_primary_generation \
    tests/test_file_encryption.py::test_directory_keys_recover_root_and_table_primaries \
    tests/test_file_encryption.py::test_directory_relational_index_and_text_segment_at_rest
"$python_bin" -I "$verify" "$wheel" --installed "$site" --pin "$pin" --report
