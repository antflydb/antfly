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

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import zig_cache_gc as gc
import run_bounded_zig_build as launcher

ROOT = Path(__file__).resolve().parents[1]
OLD = "a" * 32
NEW = "b" * 32
KEY = "c" * 32
OTHER = "d" * 32


class CacheTest(unittest.TestCase):
    def setUp(self):
        parent = ROOT / ".zig-cache"
        parent.mkdir(exist_ok=True)
        tmp = tempfile.TemporaryDirectory(dir=parent)
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.cache = self.root / ".zig-cache"
        self.h = self.cache / "h"
        self.h.mkdir(parents=True)
        self.old = self.cache / "o" / OLD
        self.new = self.cache / "o" / NEW
        for directory in (self.old, self.new):
            directory.mkdir(parents=True)
            (directory / "test_zcu.o").touch()
        self.manifest = self.h / KEY
        self.manifest.write_text("initial")
        self.mapping = {KEY: OLD}
        patch = mock.patch.object(gc, "discover", side_effect=self.discover)
        patch.start()
        self.addCleanup(patch.stop)
        gc.collect("zig", self.cache)
        self.mapping[KEY] = NEW
        self.manifest.write_text("replacement")

    def discover(self, zig, cache, keys):
        return {key: (self.mapping[key], "test") for key in keys}

    def test_preview_busy_retry_and_reuse(self):
        with mock.patch.object(gc, "idle", return_value=False):
            gc.collect("zig", self.cache)
        self.assertTrue(self.old.exists())
        with mock.patch.object(gc, "idle", return_value=True):
            gc.collect("zig", self.cache, preview=True)
            self.assertTrue(self.old.exists())
            gc.collect("zig", self.cache)
        self.assertFalse(self.old.exists())
        self.assertTrue(self.new.exists())
        self.assertTrue(self.manifest.exists())

    def test_shared_output_and_input_are_roots(self):
        with mock.patch.object(gc, "idle", return_value=True):
            self.mapping[OTHER] = OLD
            (self.h / OTHER).write_text("other step")
            gc.collect("zig", self.cache)
            self.assertTrue(self.old.exists())
            self.mapping[OTHER] = NEW
            (self.h / OTHER).write_bytes(b"\x00o/" + OLD.encode() + b"/test_zcu.o\x00")
            gc.collect("zig", self.cache)
            self.assertTrue(self.old.exists())

            (self.h / OTHER).write_text("released input")
            gc.collect("zig", self.cache)
            self.assertFalse(self.old.exists())

    def test_ambiguous_link_targets_survive(self):
        links = ["1" * 32, "2" * 32]
        for key in links:
            (self.h / key).write_text("o/" + OLD + "/lib.a")
            self.mapping[key] = key
            directory = self.cache / "o" / key
            directory.mkdir()
            (directory / "test_zcu.o").touch()
        self.mapping[KEY] = OLD
        gc.collect("zig", self.cache)
        self.mapping[KEY] = NEW
        self.manifest.write_text("new library")
        (self.h / OTHER).write_text("o/" + NEW + "/lib.a")
        self.mapping[OTHER] = NEW
        with mock.patch.object(gc, "idle", return_value=True):
            gc.collect("zig", self.cache)
        self.assertTrue(self.old.exists())
        for key in links:
            self.assertTrue((self.h / key).exists())

    def test_worktree_cache_boundaries(self):
        (self.root / ".git").touch()
        (self.root / "redirect").symlink_to(self.cache)
        (self.root / "nested").mkdir()
        (self.root / "nested/.git").touch()
        with (
            mock.patch.object(Path, "cwd", return_value=self.root),
            mock.patch.dict(
                os.environ,
                {"ZIG_LOCAL_CACHE_DIR": "chosen", "ZIG_GLOBAL_CACHE_DIR": "shared"},
            ),
        ):
            self.assertEqual(gc.cache_for(["build"]), self.root / "chosen")
            self.assertEqual(
                gc.cache_for(["build", "--", "--cache-dir", "ignored"]),
                self.root / "chosen",
            )
            self.assertEqual(
                gc.cache_for(["build", "--cache-dir", str(self.cache)]), self.cache
            )
            for path in (
                ".",
                "redirect",
                "nested/cache",
                "shared",
                "shared/cache",
                ".git",
                ".worktrees/other/cache",
                "zig-local",
                str(self.root.parent),
            ):
                with self.subTest(path=path):
                    self.assertIsNone(gc.cache_for(["build", "--cache-dir=" + path]))

    def test_manifest_changes_during_sweep(self):
        def another_build(_):
            self.manifest.write_text("concurrent replacement")
            return True

        with mock.patch.object(gc, "idle", side_effect=another_build):
            gc.collect("zig", self.cache)
        self.assertTrue(self.old.exists())

    def test_unknown_output_and_missing_manifest_survive(self):
        self.manifest.unlink()
        gc.collect("zig", self.cache)
        self.assertTrue(self.old.exists())
        self.assertTrue(self.new.exists())

    def test_invalid_previous_hash_cannot_escape_cache(self):
        import json

        index = self.cache / gc.INDEX
        index.write_text(json.dumps({"entries": {}, "pending": {"../../outside": NEW}}))
        with self.assertRaises(ValueError):
            gc.collect("zig", self.cache)
        self.assertTrue(self.old.exists())

    def test_missing_replacement(self):
        self.new.rename(self.cache / "other")
        with mock.patch.object(gc, "idle", return_value=True):
            gc.collect("zig", self.cache)
        self.assertTrue(self.old.exists())

    def test_symlink_does_not_redirect_removal(self):
        outside = self.root / "outside"
        self.old.rename(outside)
        self.old.symlink_to(outside, target_is_directory=True)
        with mock.patch.object(gc, "idle", return_value=True):
            gc.collect("zig", self.cache)
        self.assertTrue((outside / "test_zcu.o").exists())

    @unittest.skipUnless(sys.platform in ("darwin", "linux"), "POSIX locking")
    def test_failed_build_and_concurrent_writer(self):
        import fcntl

        with (
            mock.patch.object(Path, "cwd", return_value=self.root),
            mock.patch.object(gc, "idle", return_value=True),
        ):
            self.assertEqual(gc.run("zig", lambda: 7), 7)
            self.assertTrue(self.old.exists())
            fd = os.open(self.cache, os.O_RDONLY)
            try:
                fcntl.flock(fd, fcntl.LOCK_SH)
                self.assertEqual(gc.run("zig", lambda: 0), 0)
                self.assertTrue(self.old.exists())
            finally:
                os.close(fd)
            self.assertEqual(gc.run("zig", lambda: 0), 0)
            self.assertFalse(self.old.exists())


class LauncherTest(unittest.TestCase):
    @unittest.skipUnless(sys.platform in ("darwin", "linux"), "POSIX locking")
    def test_worktree_builds(self):
        with (
            mock.patch.dict(os.environ, {"ANTFLY_ZIG_CACHE_GC": "1"}),
            mock.patch.object(launcher, "zig_version", return_value=(0, 17, 0)),
            mock.patch.object(launcher, "execute_build", return_value=0),
            mock.patch.object(gc, "run", return_value=0) as run,
        ):
            os.environ.pop("ZIG_LOCAL_CACHE_DIR", None)
            for args in (
                ["--watch"],
                ["--cache-dir", "/outside"],
                ["--help"],
                ["--cache-dir=zig-local"],
            ):
                with mock.patch.object(sys, "argv", ["launcher", "--", "build", *args]):
                    self.assertEqual(launcher.main(), 0)
            run.assert_not_called()
            for args in (["--cache-dir", "custom"], ["--global-cache-dir=elsewhere"]):
                with mock.patch.object(sys, "argv", ["launcher", "--", "build", *args]):
                    self.assertEqual(launcher.main(), 0)
                    run.assert_called_once()
                    run.reset_mock()
            with mock.patch.object(sys, "argv", ["launcher", "--", "build", "test"]):
                self.assertEqual(launcher.main(), 0)
                run.assert_called_once()
                os.environ["ANTFLY_ZIG_CACHE_GC"] = "0"
                self.assertEqual(launcher.main(), 0)
                run.assert_called_once()


class RealBuildTest(unittest.TestCase):
    def test_decoder_fails_closed(self):
        with mock.patch.object(
            subprocess, "check_output", return_value=b"changed format"
        ):
            with self.assertRaises(ValueError):
                gc.discover("zig", ROOT, [KEY])

    @unittest.skipUnless(sys.platform in ("darwin", "linux"), "POSIX locking")
    def test_edit_rebuild_and_cache_hit(self):
        zig = os.environ.get("ZIG", "zig")
        if subprocess.check_output([zig, "version"], text=True).strip() != "0.17.0":
            self.skipTest("requires Zig 0.17.0 cache-cat")
        parent = ROOT / ".zig-cache"
        parent.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=parent) as tmp:
            root = Path(tmp)
            (root / "build.zig").write_text("""
const std = @import("std");
pub fn build(b: *std.Build) void {
    const exe = b.addExecutable(.{.name = "probe", .root_module = b.createModule(.{
        .root_source_file = b.path("main.zig"), .target = b.graph.host,
    })});
    b.installArtifact(exe);
}
""")
            source = root / "main.zig"

            def build():
                return subprocess.call([zig, "build"], cwd=root)

            def binary():
                paths = list((root / ".zig-cache/o").glob("*/probe"))
                self.assertEqual(len(paths), 1)
                return paths[0]

            with (
                mock.patch.object(Path, "cwd", return_value=root),
                mock.patch.object(gc, "idle", return_value=True),
                mock.patch.dict(os.environ, {"ANTFLY_ZIG_CACHE_GC": "1"}),
            ):
                os.environ.pop("ZIG_LOCAL_CACHE_DIR", None)
                source.write_text("pub fn main() void {}")
                self.assertEqual(gc.run(zig, build), 0)
                first = binary()
                source.write_text(
                    'pub fn main() void { @import("std").debug.print("ok", .{}); }'
                )
                self.assertEqual(gc.run(zig, build), 0)
                self.assertFalse(first.exists())
                second = binary()
                stat = second.stat()
                self.assertEqual(gc.run(zig, build), 0)
                self.assertEqual(stat.st_mtime_ns, binary().stat().st_mtime_ns)
                self.assertEqual(
                    subprocess.check_output(
                        [root / "zig-out/bin/probe"], stderr=subprocess.STDOUT
                    ),
                    b"ok",
                )

    @unittest.skipUnless(sys.platform in ("darwin", "linux"), "POSIX locking")
    def test_linked_rebuild_hit_and_revert(self):
        zig = os.environ.get("ZIG", "zig")
        if subprocess.check_output([zig, "version"], text=True).strip() != "0.17.0":
            self.skipTest("requires Zig 0.17.0 cache-cat")
        parent = ROOT / ".zig-cache"
        parent.mkdir(exist_ok=True)
        with (
            tempfile.TemporaryDirectory(dir=parent) as tmp,
            mock.patch.object(gc, "idle", return_value=True),
            mock.patch.dict(os.environ, {"ANTFLY_ZIG_CACHE_GC": "1"}),
        ):
            os.environ.pop("ZIG_LOCAL_CACHE_DIR", None)
            root = Path(tmp)
            (root / "build.zig").write_text("""
const std = @import("std");
pub fn build(b: *std.Build) void {
    const lib = b.addLibrary(.{.name = "demo", .root_module = b.createModule(.{.root_source_file = b.path("lib.zig"), .target = b.graph.host})});
    const exe = b.addExecutable(.{.name = "probe", .root_module = b.createModule(.{.root_source_file = b.path("main.zig"), .target = b.graph.host})});
    exe.root_module.linkLibrary(lib);
    b.installArtifact(exe);
    b.installArtifact(lib);
}
""")
            (root / "main.zig").write_text(
                'extern fn probe() u32; pub fn main() void { @import("std").debug.print("{d}", .{probe()}); }'
            )
            args = ["build", "--cache-dir", "private-cache"]
            cache = root / "private-cache"

            def build():
                return subprocess.call([zig, *args], cwd=root)

            last = {}
            previous = None
            for value in (1, 2, 3, 3, 1):
                if value != previous:
                    (root / "lib.zig").write_text(
                        f"export fn probe() u32 {{ return {value}; }}"
                    )
                self.assertEqual(gc.run(zig, build, cache=cache, arguments=args), 0)
                self.assertEqual(
                    subprocess.check_output(
                        [root / "zig-out/bin/probe"], stderr=subprocess.STDOUT
                    ),
                    str(value).encode(),
                )
                artifacts = {}
                for name in ("probe", "libdemo.a"):
                    paths = list((cache / "o").glob("*/" + name))
                    self.assertEqual(len(paths), 1, paths)
                    artifacts[paths[0]] = paths[0].stat().st_mtime_ns
                if previous == value:
                    self.assertEqual(last, artifacts)
                last = artifacts
                previous = value
