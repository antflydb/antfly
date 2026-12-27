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

import unittest

from classify_validation import classify


class ClassifyValidationTests(unittest.TestCase):
    def test_grepstein_runs_portable_source_checks(self) -> None:
        for path in ("examples/grepstein/main.go", "examples/grepstein/README.md"):
            with self.subTest(path=path):
                self.assertTrue(classify([path])["sources"])

    def test_python_script_only_formats_python(self) -> None:
        scopes = classify(["scripts/example.py"])
        self.assertTrue(scopes["format_python"])
        self.assertFalse(scopes["sdk"])
        self.assertFalse(scopes["release"])

    def test_any_sdk_change_runs_the_complete_sdk_suite(self) -> None:
        for path in (
            "py/packages/sdk/src/antfly/client.py",
            "ts/packages/sdk/src/client.ts",
            "go/pkg/sdk/client.go",
            "go/pkg/identity/storage.go",
            "zig/pkg/antfly/src/api/oauth.zig",
            "zig/pkg/antfly/src/oauth_limits.zig",
            "zig/pkg/antfly/src/api/fixtures/oauth.jwks",
            "zig/pkg/antfly/src/api/fixtures/oauth.jwt",
            "zig/pkg/antfly/src/usermgr/identity_catalog.zig",
            "zig/pkg/antfly/src/usermgr/identity_state.zig",
            "zig/pkg/antfly/src/identity_test.zig",
            "zig/pkg/antfly/src/usermgr/identity_credentials.zig",
            "zig/pkg/antfly/src/api/identity_store.zig",
            "docs/design/enterprise-identity.openapi.yaml",
            "scripts/ci/check_identity_contract.py",
            "rs/crates/sdk/src/lib.rs",
            "openapi.yaml",
        ):
            with self.subTest(path=path):
                self.assertTrue(classify([path])["sdk"])

    def test_sdk_scratch_owner_changes_run_the_sdk_suite(self) -> None:
        for path in (
            "scripts/ci/disposable_cargo_target.sh",
            "scripts/ci/test_disposable_cargo_target.py",
        ):
            with self.subTest(path=path):
                self.assertTrue(classify([path])["sdk"])

    def test_lite_binding_changes_run_the_sdk_suite(self) -> None:
        for path in (
            "go/pkg/embedded/lite_cgo.go",
            "py/packages/embedded/src/antfly_embedded/_database.py",
            "rs/crates/embedded/src/lib.rs",
            "rs/crates/embedded-sys/src/lib.rs",
            "zig/pkg/antfly-embedded/capi-conformance/cases/open_modes.json",
        ):
            with self.subTest(path=path):
                self.assertTrue(classify([path])["sdk"])

    def test_openapi_tool_environment_runs_the_sdk_suite(self) -> None:
        for path in ("scripts/pyproject.toml", "scripts/uv.lock"):
            with self.subTest(path=path):
                scopes = classify([path])
                self.assertTrue(scopes["sdk"])

    def test_typescript_changes_check_consumers_and_antfarm(self) -> None:
        for path in (
            "ts/packages/sdk/src/client.ts",
            "ts/packages/components/src/QueryBox.tsx",
            "ts/apps/antfarm/src/api.ts",
            "openapi.yaml",
            "zig/pkg/antfly/antfarm/index.html",
        ):
            with self.subTest(path=path):
                scopes = classify([path])
                self.assertTrue(scopes["typescript"])
                self.assertTrue(scopes["antfarm_e2e"])

    def test_non_typescript_sdk_change_does_not_require_browser_e2e(self) -> None:
        scopes = classify(["go/pkg/sdk/client.go"])
        self.assertTrue(scopes["sdk"])
        self.assertFalse(scopes["antfarm_e2e"])

    def test_formatter_infrastructure_checks_every_language(self) -> None:
        for path in ("scripts/format.sh", "ruff.toml"):
            with self.subTest(path=path):
                scopes = classify([path])
                for language in ("zig", "go", "python", "typescript", "rust"):
                    self.assertTrue(scopes[f"format_{language}"])

    def test_shared_validation_infrastructure_runs_every_contract(self) -> None:
        for path in (
            ".github/workflows/sdks-ci.yml",
            ".github/actions/load-toolchain-policy/action.yml",
            "scripts/ci/check.sh",
            "scripts/ci/check_toolchain_policy.py",
            "scripts/ci/classify_validation.py",
            "scripts/ci/toolchain-policy.json",
            "Makefile",
        ):
            with self.subTest(path=path):
                scopes = classify([path])
                for scope in (
                    "sdk",
                    "typescript",
                    "memory",
                    "release",
                    "antfarm_e2e",
                ):
                    self.assertTrue(scopes[scope])
                for language in ("zig", "go", "python", "typescript", "rust"):
                    self.assertTrue(scopes[f"format_{language}"])

    def test_release_change_runs_release_and_its_language_formatter(self) -> None:
        scopes = classify(["scripts/packaging/package_cli_release.py"])
        self.assertTrue(scopes["release"])
        self.assertTrue(scopes["format_python"])

    def test_cli_change_runs_sdk_and_release_contracts(self) -> None:
        scopes = classify(["py/packages/cli/src/antfly_cli/__main__.py"])
        self.assertTrue(scopes["sdk"])
        self.assertTrue(scopes["release"])


if __name__ == "__main__":
    unittest.main()
