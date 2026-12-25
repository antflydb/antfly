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

import tempfile
import unittest
from pathlib import Path

from check_test_gates import workflow_targets


class GateTests(unittest.TestCase):
    def test_only_reachable_build_commands_count(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            workflows = root / ".github/workflows"
            workflows.mkdir(parents=True)
            scripts = root / "scripts/ci"
            scripts.mkdir(parents=True)
            (root / "Makefile").write_text("unused:\n\tzig build unused-test\n")
            (scripts / "zig-tla-verify.sh").write_text("zig build unused-script-test")
            (scripts / "zig_vopr_qualify.sh").write_text(
                "  audit)\nzig build audit-test\n;;\n  runtime)\nzig build runtime-test\n;;"
            )
            (workflows / "test.yaml").write_text(
                """
jobs:
  test:
    steps:
      - name: zig build label-test
        run: |
          # zig build comment-test
          echo zig build message-test
          zig build filtered-test -Dtest-filter=one
          zig build video-filtered-test -Dvideo-test-filter='Apple WebM'
          zig build other-unit-test -- forwarded-test
          zig build skipped-unit-test -- --skip-test-filter sql
          zig build strict-unit-test -- --require-no-skips
          zig build listed-unit-test -- --list-tests
          zig build validated-unit-test -- --validate-selection
          zig build suppressed-test || true
          zig build tolerated-test || echo ignored
          zig build backgrounded-test &
          zig build help-test --help
          zig build steps-test -l
          zig build enforced-test || exit 1
          zig build redirected-test 2>&1 | tee build.log
          zig build piped-suppressed-test 2>&1 | tee build.log || true
          bash "$GITHUB_WORKSPACE/scripts/ci/zig_vopr_qualify.sh" audit
          bash scripts/ci/zig_vopr_qualify.sh runtime || true
      - run: >-
          python3 tools/run_bounded_zig_build.py --zig zig -- build
          aggregate-test -Dstrip=true
      - if: ${{ false }}
        run: zig build expression-disabled-test
      - continue-on-error: true
        run: zig build advisory-step-test
  advisory:
    continue-on-error: true
    steps:
      - run: zig build advisory-job-test
"""
            )
            self.assertEqual(
                workflow_targets(root),
                {
                    "aggregate-test",
                    "strict-unit-test",
                    "audit-test",
                    "enforced-test",
                    "redirected-test",
                },
            )
