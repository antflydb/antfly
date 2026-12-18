#!/usr/bin/env python3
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

"""Verify the hook never stages unrelated or overlapping working-tree edits."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import format_staged


class StagedFormattingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.git("init", "-q")
        self.git("config", "user.email", "test@example.invalid")
        self.git("config", "user.name", "Test")
        self.git("config", "core.autocrlf", "false")

    def git(self, *args):
        return subprocess.check_output(
            ["git", "--literal-pathspecs", *args], cwd=self.root
        )

    def write(self, path, content):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)

    def base(self, path="example.py"):
        content = b"value = 0\n" + b"# context\n" * 12 + b"other = 0\n"
        self.write(path, content)
        self.git("add", "--", path)
        self.git("commit", "-qm", "base")
        return content

    def format(self, path, data):
        return data.replace(b"value=1", b"value = 1")

    def test_waits_out_a_briefly_held_index_lock(self):
        import threading

        self.base()
        self.write("example.py", b"value=1\n" + b"# context\n" * 12 + b"other = 0\n")
        self.git("add", "--", "example.py")
        lock = self.root / ".git" / "index.lock"
        lock.write_bytes(b"")
        release = threading.Timer(0.3, lock.unlink)
        release.start()
        try:
            format_staged.format_staged(self.root, self.format)
        finally:
            release.join()
        staged = self.git("show", ":example.py")
        self.assertTrue(staged.startswith(b"value = 1\n"))

    def test_index_update_os_error_rolls_back_worktree(self):
        self.base()
        unformatted = b"value=1\n" + b"# context\n" * 12 + b"other = 0\n"
        self.write("example.py", unformatted)
        self.git("add", "--", "example.py")

        def failing_replace(src, dst):
            raise PermissionError("index is read-only")

        with patch.object(format_staged.os, "replace", failing_replace):
            with self.assertRaisesRegex(format_staged.HookError, "read-only"):
                format_staged.format_staged(self.root, self.format)
        self.assertEqual((self.root / "example.py").read_bytes(), unformatted)
        self.assertEqual(self.git("show", ":example.py"), unformatted)
        self.assertFalse((self.root / ".git" / "index.lock").exists())

    def test_edit_after_staging_is_never_overwritten(self):
        # An editor saves over the formatted hunk after the hook staged it
        # but before the worktree is formatted.
        self.base()
        unformatted = b"value=1\n" + b"# context\n" * 12 + b"other = 0\n"
        self.write("example.py", unformatted)
        self.git("add", "--", "example.py")
        edited = b"value=2\n" + b"# context\n" * 12 + b"other = 9\n"
        real_update = format_staged.update_index_under_lock

        def update_then_edit(*args):
            real_update(*args)
            self.write("example.py", edited)

        with patch.object(format_staged, "update_index_under_lock", update_then_edit):
            format_staged.format_staged(self.root, self.format)
        self.assertEqual((self.root / "example.py").read_bytes(), edited)
        self.assertEqual(self.git("show", ":example.py"), self.format("", unformatted))

    def test_edit_elsewhere_after_staging_keeps_both(self):
        self.base()
        unformatted = b"value=1\n" + b"# context\n" * 12 + b"other = 0\n"
        self.write("example.py", unformatted)
        self.git("add", "--", "example.py")
        real_update = format_staged.update_index_under_lock

        def update_then_edit(*args):
            real_update(*args)
            self.write("example.py", unformatted.replace(b"other = 0", b"other = 9"))

        with patch.object(format_staged, "update_index_under_lock", update_then_edit):
            format_staged.format_staged(self.root, self.format)
        self.assertEqual(
            (self.root / "example.py").read_bytes(),
            self.format("", unformatted).replace(b"other = 0", b"other = 9"),
        )

    def test_index_changed_while_formatting_applies_nothing(self):
        self.base()
        self.write("example.py", b"value=1\n" + b"# context\n" * 12 + b"other = 0\n")
        self.git("add", "--", "example.py")
        staged_before = self.git("show", ":example.py")

        def format_and_race(path, data):
            # Another process stages a different file meanwhile.
            self.write("other.py", b"x = 1\n")
            self.git("add", "--", "other.py")
            return self.format(path, data)

        with self.assertRaises(format_staged.HookError):
            format_staged.format_staged(self.root, format_and_race)
        self.assertEqual(staged_before, self.git("show", ":example.py"))

    def test_partial_staging_preserves_unstaged_hunk(self):
        original = self.base()
        staged = original.replace(b"value = 0", b"value=1")
        self.write("example.py", staged)
        self.git("add", "example.py")
        working = staged.replace(b"other = 0", b"other = 2")
        self.write("example.py", working)
        format_staged.format_staged(self.root, self.format)
        self.assertEqual(self.git("show", ":example.py"), self.format("", staged))
        self.assertEqual(
            (self.root / "example.py").read_bytes(), self.format("", working)
        )
        self.assertIn(b"other = 2", self.git("diff"))
        self.assertNotIn(b"other = 2", self.git("diff", "--cached"))

    def test_overlap_rejects_without_changing_index_or_files(self):
        original = self.base()
        staged = original.replace(b"value = 0", b"value=1")
        working = staged.replace(b"value=1", b"value=2")
        self.write("example.py", staged)
        self.git("add", "example.py")
        self.write("example.py", working)
        with self.assertRaisesRegex(format_staged.HookError, "No edits were applied"):
            format_staged.format_staged(self.root, self.format)
        self.assertEqual(self.git("show", ":example.py"), staged)
        self.assertEqual((self.root / "example.py").read_bytes(), working)

    def test_formatter_failure_does_not_apply_earlier_formatting(self):
        for name in ("a.py", "b.py"):
            self.write(name, b"value=1\n")
        self.git("add", ".")

        def failing(path, data):
            if path == "b.py":
                raise format_staged.HookError("formatter unavailable")
            return self.format(path, data)

        with self.assertRaisesRegex(format_staged.HookError, "unavailable"):
            format_staged.format_staged(self.root, failing)
        for name in ("a.py", "b.py"):
            self.assertEqual(self.git("show", f":{name}"), b"value=1\n")
            self.assertEqual((self.root / name).read_bytes(), b"value=1\n")

    def test_new_file_with_space_and_newline_preserves_mode(self):
        name = "a space\nand [bracket].py"
        self.write(name, b"value=1\n")
        (self.root / name).chmod(0o755)
        self.git("add", "--", name)
        format_staged.format_staged(self.root, self.format)
        self.assertEqual(self.git("show", f":{name}"), b"value = 1\n")
        self.assertTrue(os.access(self.root / name, os.X_OK))
        self.assertTrue(
            self.git("ls-files", "--stage", "--", name).startswith(b"100755")
        )

    def test_renamed_file_is_formatted_without_staging_untracked_files(self):
        self.base()
        self.git("mv", "example.py", "renamed.py")
        self.write("renamed.py", b"value=1\n")
        self.git("add", "renamed.py")
        self.write("untracked.py", b"value=1\n")
        format_staged.format_staged(self.root, self.format)
        self.assertEqual(self.git("show", ":renamed.py"), b"value = 1\n")
        self.assertNotIn(b"untracked.py", self.git("ls-files"))
        self.assertEqual((self.root / "untracked.py").read_bytes(), b"value=1\n")

    def test_deleted_files_and_unsupported_paths_are_not_formatted(self):
        self.base()
        self.git("rm", "example.py")
        self.write("document.md", b"unchanged\n")
        self.git("add", "document.md")
        with patch.object(format_staged, "run", wraps=format_staged.run):
            format_staged.format_staged(
                self.root, lambda *_: self.fail("unexpected formatter")
            )
        self.assertEqual(self.git("show", ":document.md"), b"unchanged\n")

    def test_merge_formats_resolution_but_preserves_inherited_typescript(self):
        self.base()
        self.git("branch", "incoming")
        self.write("example.py", b"value = 2\n")
        self.git("commit", "-qam", "local")
        self.git("checkout", "-q", "incoming")
        name = "ts/apps/antfarm/tests/routes.spec.ts"
        original = b"const value=1;\n"
        self.write(name, original)
        self.write("example.py", b"value = 3\n")
        self.git("add", ".")
        self.git("commit", "-qm", "incoming")
        self.git("checkout", "-q", "-")
        with self.assertRaises(subprocess.CalledProcessError):
            self.git("merge", "--no-commit", "incoming")
        self.write("example.py", b"value=1\n")
        self.git("add", "example.py")
        self.write(name, b"unstaged edit\n")

        def resolve(path, data):
            self.assertEqual(path, "example.py")
            return self.format(path, data)

        format_staged.format_staged(self.root, resolve)
        self.assertEqual(self.git("show", ":example.py"), b"value = 1\n")
        self.assertEqual(self.git("show", f":{name}"), original)
        self.assertEqual((self.root / name).read_bytes(), b"unstaged edit\n")

        self.write(name, b"const value=2;\n")
        self.git("add", name)
        seen = []
        format_staged.format_staged(
            self.root, lambda path, data: seen.append(path) or data
        )
        self.assertIn(name, seen)

    def test_pnpm_dependency_error_explains_worktree_setup(self):
        _, command = format_staged.formatter(self.root, "ts/example.ts")
        failure = subprocess.CalledProcessError(
            1, command, output=b"[ERR_PNPM_VERIFY_DEPS_BEFORE_RUN] Run pnpm install"
        )
        with patch.object(subprocess, "run", side_effect=failure):
            with self.assertRaisesRegex(format_staged.HookError, "pnpm install"):
                format_staged.run(command, cwd=self.root)

    def test_missing_tool_reports_actionable_error(self):
        with self.assertRaisesRegex(
            format_staged.HookError, "Required formatting tool"
        ):
            format_staged.run(["missing-antfly-formatter-test"], cwd=self.root)

    def test_alternate_index_is_preserved(self):
        self.base()
        index = self.root / "alternate-index"
        shutil.copyfile(self.root / ".git/index", index)
        with patch.dict(os.environ, {"GIT_INDEX_FILE": str(index)}):
            self.write("example.py", b"value=1\n")
            self.git("add", "example.py")
            format_staged.format_staged(self.root, self.format)
            self.assertEqual(self.git("show", ":example.py"), b"value = 1\n")
        self.assertIn(b"value = 0", self.git("show", ":example.py"))

    def test_split_index_and_custom_diff_settings(self):
        self.base()
        self.git("config", "color.ui", "always")
        self.git("config", "diff.noprefix", "true")
        self.git("config", "diff.context", "0")
        self.write("example.py", b"value=1\n")
        self.git("add", "example.py")
        self.git("update-index", "--split-index")
        format_staged.format_staged(self.root, self.format)
        self.assertEqual(self.git("show", ":example.py"), b"value = 1\n")

    def install_hook(self):
        repository = Path(__file__).resolve().parents[2]
        files = (
            ".githooks/pre-commit",
            "scripts/format_staged.py",
            "scripts/license_headers.py",
            "scripts/asset_licenses.py",
            "scripts/qualification_provenance.py",
            "scripts/source_license_roots.json",
            "scripts/embedded_asset_licenses.json",
            "scripts/frozen_qualification_helpers.json",
            "scripts/apache_engine_files.txt",
            "scripts/preserved_license_notices.json",
            "scripts/license-header-apache.txt",
            "scripts/license-header-elv2.txt",
        )
        for path in files:
            self.write(path, (repository / path).read_bytes())
        for path in json.loads(
            (repository / "scripts/frozen_qualification_helpers.json").read_text()
        ):
            self.write(path, (repository / path).read_bytes())
        (self.root / ".githooks/pre-commit").chmod(0o755)
        self.git("config", "core.hooksPath", ".githooks")

    def test_hook_rejects_unlicensed_staged_blob_even_if_working_file_is_fixed(self):
        self.install_hook()
        name = "zig/pkg/antfly-embedded/src/a space\n[bracket].zig"
        missing = b"const value = 1;\n"
        self.write(name, missing)
        self.git("add", "--", name)
        # The unstaged fix must not mask the invalid commit contents.
        import license_headers

        valid = license_headers.apply_header(
            missing.decode(), Path(name), license_headers.read_header("apache")
        ).encode()
        self.write(name, valid)
        result = subprocess.run(
            ["git", "commit", "-qm", "invalid"],
            cwd=self.root,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"missing or stale license header in staged file", result.stderr)
        self.assertEqual(self.git("show", f":{name}"), missing)
        self.assertEqual((self.root / name).read_bytes(), valid)

    def test_hook_checks_staged_header_without_rejecting_unstaged_changes(self):
        self.install_hook()
        import license_headers

        name = "zig/pkg/antfly-embedded/src/example.zig"
        valid = license_headers.apply_header(
            "const value = 1;\n", Path(name), license_headers.read_header("apache")
        ).encode()
        self.write(name, valid)
        self.git("add", "--", name)
        self.write(name, b"const value = 2;\n")
        # This regression tests staged license ownership, independently of
        # whether the SDK-only runner installs a Zig formatter.
        tools = self.root / "tools"
        tools.mkdir()
        zig = tools / "zig"
        zig.write_text("#!/bin/sh\nset -eu\n[ \"$*\" = 'fmt --stdin' ]\ncat\n")
        zig.chmod(0o755)
        with patch.dict(
            os.environ, {"PATH": str(tools) + os.pathsep + os.environ["PATH"]}
        ):
            self.git("commit", "-qm", "licensed")
        self.assertEqual(self.git("show", f"HEAD:{name}"), valid)
        self.assertEqual((self.root / name).read_bytes(), b"const value = 2;\n")

    def test_installed_hook_formats_commit_and_leaves_unstaged_file_alone(self):
        if not shutil.which("gofmt"):
            self.skipTest("gofmt is required for the installed hook smoke test")
        self.install_hook()
        self.write("example.go", b"package main\nfunc main(){}\n")
        self.write("unstaged.go", b"package main\nfunc other(){}\n")
        self.git("add", "example.go")
        self.git("commit", "-qm", "formatted")
        self.assertEqual(
            self.git("show", "HEAD:example.go"), b"package main\n\nfunc main() {}\n"
        )
        self.assertEqual(
            (self.root / "unstaged.go").read_bytes(), b"package main\nfunc other(){}\n"
        )


if __name__ == "__main__":
    unittest.main()
