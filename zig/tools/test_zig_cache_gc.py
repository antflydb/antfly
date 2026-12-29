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
import shutil
import subprocess
import sys
import tempfile
import time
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
        gc.collect("zig", self.cache, {KEY: {OLD: []}})
        self.current = {KEY: {NEW: []}}
        self.mapping[KEY] = NEW
        self.manifest.write_text("replacement")

    def discover(self, zig, cache, keys):
        return {key: self.mapping[key] for key in keys}

    def direct_record(self, output):
        journal = gc.start_direct_journal(self.cache, 12345)
        (journal / "0").write_bytes(
            KEY.encode() + b"\0" + os.fsencode(output) + b"\0\0"
        )
        (journal / "1.tmp").write_bytes(b"interrupted")
        return journal

    def test_direct_build_checks_activity_and_respects_preview(self):
        journal = self.direct_record(self.new)
        maker = os.getppid()
        fresh = self.cache / f"{gc.DIRECT}{maker}"
        index = self.cache / gc.INDEX
        before = index.read_bytes()
        with (
            mock.patch.object(Path, "cwd", return_value=self.root),
            mock.patch.object(
                subprocess, "check_output", return_value="/a/maker build test"
            ) as command,
            mock.patch.object(gc, "idle", return_value=False) as probe,
            mock.patch.dict(os.environ, {"ANTFLY_ZIG_CACHE_GC": "1"}),
        ):
            gc.direct_build(self.cache, "zig", maker)
            probe.assert_called_once_with(self.root, maker)
            probe.return_value = True
            command.return_value = "/a/maker build --watch"
            gc.direct_build(self.cache, "zig", maker)
            command.return_value = "/a/maker build test"
            for mode in ("0", "dry-run"):
                os.environ["ANTFLY_ZIG_CACHE_GC"] = mode
                gc.direct_build(self.cache, "zig", maker)
            self.assertTrue(journal.exists() and self.old.exists())
            self.assertFalse(fresh.exists())
            self.assertEqual(index.read_bytes(), before)
            os.environ["ANTFLY_ZIG_CACHE_GC"] = "1"
            gc.direct_build(self.cache, "zig", maker)
            self.assertTrue(fresh.is_dir() and self.new.exists())
            self.assertFalse(journal.exists() or self.old.exists())

    def test_direct_receipt_with_same_timestamp_as_index(self):
        journal = self.direct_record(self.new)
        stamp = (self.cache / gc.INDEX).stat().st_mtime_ns
        os.utime(journal / "receipt", ns=(stamp, stamp))
        with mock.patch.object(gc, "idle", return_value=True):
            gc.collect("zig", self.cache, {}, maker=os.getppid())
        self.assertFalse(self.old.exists())
        self.assertTrue(self.new.exists())

    def test_receipt_is_published_only_after_a_complete_write(self):
        with mock.patch.object(Path, "write_text", side_effect=OSError("disk full")):
            with self.assertRaises(OSError):
                gc.start_direct_journal(self.cache, 12345)
        self.assertEqual(list(gc.direct_journals(self.cache)), [])

    def test_changed_index_keeps_direct_observations_as_history(self):
        journal = self.direct_record(self.old)
        with mock.patch.object(gc, "idle", return_value=False):
            gc.collect("zig", self.cache, self.current)
        self.assertTrue(journal.exists())
        with mock.patch.object(gc, "idle", return_value=True):
            gc.collect("zig", self.cache, {}, maker=os.getppid())
        self.assertTrue(self.new.exists())
        self.assertIn(NEW, gc.read_index(self.cache / gc.INDEX).targets[KEY])

    def test_interrupted_receipt_cannot_block_the_next_build(self):
        journal = self.cache / f"{gc.DIRECT}12345"
        journal.mkdir()
        (journal / "receipt").write_text("partial")
        gc.collect("zig", self.cache, {}, maker=os.getppid())
        self.assertFalse(journal.exists())

    def test_wrapper_replaces_direct_observation_without_replay(self):
        journal = self.direct_record(self.old)
        with mock.patch.object(gc, "idle", return_value=True):
            gc.collect("zig", self.cache, self.current)
            self.assertFalse(journal.exists() or self.old.exists())
            self.assertEqual(gc.read_index(self.cache / gc.INDEX).targets, self.current)

    def test_committed_direct_observations_never_roll_back_wrapper(self):
        journal = self.direct_record(self.old)
        with mock.patch.object(gc, "idle", return_value=True):
            with mock.patch.object(Path, "unlink", side_effect=OSError("interrupted")):
                with self.assertRaises(OSError):
                    gc.collect("zig", self.cache, self.current)
            self.assertTrue(journal.exists())
            self.old.mkdir(exist_ok=True)
            (self.old / "test_zcu.o").touch()
            gc.collect("zig", self.cache, {}, maker=os.getppid())
            self.assertEqual(gc.read_index(self.cache / gc.INDEX).targets, self.current)
            self.assertFalse(journal.exists())

    def test_direct_nonflat_consumer_keeps_its_compiler_inputs(self):
        # A compiler may emit a debug bundle alongside the executable.
        # It cannot be retired as a flat artifact, but still owns inputs.
        consumer = self.historical("1" * 32)
        (consumer / "probe.dSYM").mkdir()
        journal = self.direct_record(self.new)
        (journal / "2").write_bytes(
            b"\0".join(
                [OTHER.encode(), os.fsencode(consumer), os.fsencode(self.old), b"", b""]
            )
        )
        with mock.patch.object(gc, "idle", return_value=True):
            gc.collect("zig", self.cache, {}, maker=os.getppid())
        self.assertTrue(self.old.exists())
        self.assertEqual(
            gc.read_index(self.cache / gc.INDEX).targets[OTHER][consumer.name], [OLD]
        )

    def test_busy_sweep_preserves_direct_receipt_after_interrupted_unlink(self):
        journal = self.direct_record(self.old)
        with (
            mock.patch.object(gc, "idle", return_value=True),
            mock.patch.object(Path, "unlink", side_effect=OSError("busy")),
        ):
            with self.assertRaises(OSError):
                gc.collect("zig", self.cache, self.current)
        self.old.mkdir(exist_ok=True)
        (self.old / "test_zcu.o").touch()
        with mock.patch.object(gc, "idle", return_value=False):
            gc.collect("zig", self.cache, self.current)
        self.assertTrue(journal.exists())
        with mock.patch.object(gc, "idle", return_value=True):
            gc.collect("zig", self.cache, {}, maker=os.getppid())
        self.assertEqual(gc.read_index(self.cache / gc.INDEX).targets, self.current)

    def test_busy_wrapper_leaves_live_direct_journal(self):
        journal = self.direct_record(self.new)
        with mock.patch.object(gc, "idle", return_value=False):
            gc.collect("zig", self.cache, self.current)
        self.assertTrue((journal / "0").exists() and self.old.exists())

    def test_preview_busy_retry_and_reuse(self):
        with mock.patch.object(gc, "idle", return_value=False):
            gc.collect("zig", self.cache, self.current)
        self.assertTrue(self.old.exists())
        with mock.patch.object(gc, "idle", return_value=True):
            gc.collect("zig", self.cache, self.current, preview=True)
            self.assertTrue(self.old.exists())
            gc.collect("zig", self.cache, self.current)
        self.assertFalse(self.old.exists())
        self.assertTrue(self.new.exists())
        self.assertTrue(self.manifest.exists())

    def test_previous_profiles_do_not_pin_new_outputs(self):
        old_index = self.cache / "antfly-outputs-v8.json"
        old_journal = self.cache / f"antfly-observed-v8-{OTHER}.json"
        old_index.write_text("legacy index")
        old_journal.write_text("legacy journal")
        with mock.patch.object(gc, "idle", return_value=True):
            gc.collect("zig", self.cache, self.current)
        self.assertFalse(self.old.exists())
        self.assertTrue(self.new.exists())
        self.assertEqual(old_index.read_text(), "legacy index")
        self.assertEqual(old_journal.read_text(), "legacy journal")

    def test_warm_hit_adopts_unchanged_manifest_and_releases_inputs(self):
        # An unrelated gate first indexes a previously unwrapped executable.
        exe = self.cache / "o" / ("1" * 32)
        exe.mkdir()
        (exe / "probe.o").touch()
        self.mapping[OTHER] = exe.name
        link = self.h / OTHER
        link.write_text(f"o/{OLD}/test_zcu.o")
        self.mapping[KEY] = OLD
        gc.collect("zig", self.cache, {KEY: {OLD: []}})
        index = self.cache / gc.INDEX
        self.assertFalse(gc.read_index(index)[0][OTHER].tracked)
        with mock.patch.object(gc, "idle", return_value=True):
            gc.collect("zig", self.cache, {OTHER: {exe.name: [OLD]}})
            self.assertTrue(gc.read_index(index)[0][OTHER].tracked)
            self.mapping[KEY] = NEW
            self.manifest.write_text("rebuilt")
            gc.collect("zig", self.cache, {KEY: {NEW: []}, OTHER: {NEW: []}})
            self.assertFalse(link.exists())
            self.assertFalse(exe.exists())
            self.assertFalse(self.old.exists())
            self.assertTrue(self.new.exists())

    def test_shared_output_and_input_are_roots(self):
        with mock.patch.object(gc, "idle", return_value=True):
            self.mapping[OTHER] = OLD
            (self.h / OTHER).write_text("other step")
            gc.collect("zig", self.cache, self.current)
            self.assertTrue(self.old.exists())
            self.mapping[OTHER] = NEW
            (self.h / OTHER).write_bytes(b"\x00o/" + OLD.encode() + b"/test_zcu.o\x00")
            gc.collect("zig", self.cache, self.current)
            self.assertTrue(self.old.exists())

            (self.h / OTHER).write_text("released input")
            gc.collect("zig", self.cache, self.current)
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
        gc.collect("zig", self.cache, {KEY: {OLD: []}})
        self.current = {KEY: {NEW: []}}
        self.mapping[KEY] = NEW
        self.manifest.write_text("new library")
        (self.h / OTHER).write_text("o/" + NEW + "/lib.a")
        self.mapping[OTHER] = NEW
        with mock.patch.object(gc, "idle", return_value=True):
            gc.collect("zig", self.cache, self.current)
        self.assertTrue(self.old.exists())
        for key in links:
            self.assertTrue((self.h / key).exists())

    def test_separate_colliding_cache_paths(self):
        with (
            mock.patch.object(Path, "cwd", return_value=self.root),
            mock.patch.dict(
                os.environ,
                {
                    "ZIG_LOCAL_CACHE_DIR": str(self.cache),
                    "ZIG_GLOBAL_CACHE_DIR": str(self.cache),
                },
            ),
        ):
            for flags in (
                [],
                ["--global-cache-dir", ".zig-cache"],
                ["--global-cache-dir=.zig-cache"],
            ):
                args = ["build", *flags, "--", "--global-cache-dir", "untouched"]
                command = ["zig", *args]
                with gc.build_cache(command) as selected:
                    self.assertEqual(selected, self.cache)
                    self.assertEqual(command, ["zig", "build", *args[-3:]])
                    self.assertEqual(
                        os.environ["ZIG_GLOBAL_CACHE_DIR"], str(self.cache / "global")
                    )
                self.assertEqual(os.environ["ZIG_GLOBAL_CACHE_DIR"], str(self.cache))
            (self.cache / "global").symlink_to(self.root)
            with gc.build_cache(command) as selected:
                self.assertIsNone(selected)

    def historical(self, key):
        path = self.cache / "o" / key
        path.mkdir()
        (path / "probe_zcu.o").write_bytes(b"x" * 4096)
        return path

    def test_budget_only_evicts_cold_unreferenced_compiler_outputs(self):
        import io
        import contextlib

        victim = self.historical("1" * 32)
        dep = self.historical("2" * 32)
        orphan = self.historical("3" * 32)
        unrelated = self.historical("4" * 32)
        (unrelated / "probe_zcu.o").rename(unrelated / "script")
        (unrelated / "script").chmod(0o755)
        self.mapping[OTHER] = victim.name
        manifest = self.h / OTHER
        manifest.write_text("o/" + dep.name + "/probe_zcu.o")
        (self.new / "test_zcu.o").write_bytes(b"x")
        with (
            mock.patch.object(gc, "idle", return_value=True),
            mock.patch.dict(os.environ, {gc.UNMANAGED_LIMIT: "0"}),
        ):
            gc.collect("zig", self.cache, self.current)
            self.assertTrue(victim.exists())
            with mock.patch.object(
                gc.time, "time_ns", return_value=time.time_ns() + 2 * gc.GRACE_NS
            ):
                output = io.StringIO()
                with contextlib.redirect_stderr(output):
                    gc.collect("zig", self.cache, self.current, preview=True)
                self.assertIn("unmanaged=", output.getvalue())
                self.assertTrue(manifest.exists())
                with mock.patch.object(gc, "idle", return_value=False):
                    gc.collect("zig", self.cache, self.current)
                self.assertTrue(victim.exists())
                gc.collect("zig", self.cache, self.current)
                self.assertFalse(victim.exists())
                self.assertFalse(manifest.exists())
                self.assertFalse(orphan.exists())
                self.assertTrue(dep.exists())
                self.assertTrue(unrelated.exists())
                self.assertTrue(self.new.exists())

    def test_interrupted_budget_eviction_retries_under_pressure(self):
        victim = self.historical("1" * 32)
        dep = self.historical("2" * 32)
        self.mapping[OTHER] = victim.name
        manifest = self.h / OTHER
        manifest.write_text(f"o/{dep.name}/probe_zcu.o")
        with (
            mock.patch.object(gc, "idle", return_value=True),
            mock.patch.dict(os.environ, {gc.UNMANAGED_LIMIT: "0"}),
            mock.patch.object(
                gc.time, "time_ns", return_value=time.time_ns() + 2 * gc.GRACE_NS
            ),
        ):
            with mock.patch.object(Path, "unlink", side_effect=OSError("busy")):
                with self.assertRaisesRegex(OSError, "busy"):
                    gc.collect("zig", self.cache, self.current)
            self.assertTrue(manifest.exists())
            # Simulate a checkpoint from the original v9 budget collector.
            import json

            index = self.cache / gc.INDEX
            data = json.loads(index.read_text())
            self.assertEqual(data.pop("budget_retries"), [victim.name])
            index.write_text(json.dumps(data))
            with mock.patch.object(Path, "rename", side_effect=OSError("interrupted")):
                with self.assertRaisesRegex(OSError, "interrupted"):
                    gc.collect("zig", self.cache, self.current)
            self.assertFalse(manifest.exists())
            with mock.patch.dict(os.environ, {gc.UNMANAGED_LIMIT: "1"}):
                gc.collect("zig", self.cache, self.current)
            self.assertTrue(victim.exists())
            gc.collect("zig", self.cache, self.current)
            self.assertFalse(victim.exists())
            self.assertTrue(dep.exists())
            gc.collect("zig", self.cache, self.current)
            self.assertFalse(dep.exists())

    def test_partial_budget_removal_finishes_without_marker(self):
        victim = self.historical("1" * 32)
        dep = self.historical("2" * 32)
        self.mapping[OTHER] = victim.name
        (self.h / OTHER).write_text(f"o/{dep.name}/probe_zcu.o")
        (victim / "probe").write_bytes(b"executable")
        remove = shutil.rmtree
        interrupted = []

        def partial(path, *args, **kwargs):
            marker = Path(path) / "probe_zcu.o"
            if marker.exists():
                marker.unlink()
                interrupted.append(Path(path))
                raise OSError("partial")
            return remove(path, *args, **kwargs)

        with (
            mock.patch.object(gc, "idle", return_value=True),
            mock.patch.dict(os.environ, {gc.UNMANAGED_LIMIT: "0"}),
            mock.patch.object(
                gc.time, "time_ns", return_value=time.time_ns() + 2 * gc.GRACE_NS
            ),
        ):
            with mock.patch.object(shutil, "rmtree", side_effect=partial):
                with self.assertRaisesRegex(OSError, "partial"):
                    gc.collect("zig", self.cache, self.current)
            self.assertTrue((interrupted[0] / "probe").exists())
            gc.collect("zig", self.cache, self.current, preview=True)
            self.assertTrue(interrupted[0].exists())
            with mock.patch.object(gc, "idle", return_value=False):
                gc.collect("zig", self.cache, self.current)
            self.assertTrue(interrupted[0].exists())
            gc.collect("zig", self.cache, self.current)
            self.assertFalse(interrupted[0].exists())
            gc.collect("zig", self.cache, self.current)
            self.assertFalse(dep.exists())

    def test_busy_budget_compacts_journals_and_defers_deletion(self):
        victim = self.historical("1" * 32)

        def build():
            record = Path(os.environ[gc.JOURNAL]) / "0"
            record.write_bytes(KEY.encode() + b"\0" + os.fsencode(self.new) + b"\0\0")
            return 0

        with (
            mock.patch.dict(os.environ, {gc.UNMANAGED_LIMIT: "0"}),
            mock.patch.object(
                gc.time, "time_ns", return_value=time.time_ns() + 2 * gc.GRACE_NS
            ),
        ):
            with mock.patch.object(gc, "idle", return_value=False):
                for _ in range(4):
                    self.assertEqual(gc.run("zig", build, cache=self.cache), 0)
                    self.assertFalse(gc.observations(self.cache))
                    state = gc.read_index(self.cache / gc.INDEX)
                    self.assertEqual(state.targets, self.current)
                    self.assertIn(OLD, state.pending)
                    self.assertEqual(len(state.applied), 1)
                    self.assertTrue(self.old.exists() and victim.exists())
            with mock.patch.object(gc, "idle", return_value=True):
                self.assertEqual(gc.run("zig", build, cache=self.cache), 0)
            self.assertFalse(self.old.exists() or victim.exists())

    def test_budget_preserves_shared_inputs_and_ambiguous_owners(self):
        dep = self.historical("1" * 32)
        ambiguous = self.historical("2" * 32)
        bootstrap = self.historical("5" * 32)
        (bootstrap / "configurer").touch()
        shared = self.historical("3" * 32)
        os.link(shared / "probe_zcu.o", self.root / "installed")
        for key in [OTHER, "4" * 32]:
            self.mapping[key] = ambiguous.name
            (self.h / key).write_text("ambiguous")
        with (
            mock.patch.dict(os.environ, {gc.UNMANAGED_LIMIT: "0"}),
            mock.patch.object(
                gc.time, "time_ns", return_value=time.time_ns() + 2 * gc.GRACE_NS
            ),
            mock.patch.object(gc, "idle", return_value=True),
        ):
            gc.collect("zig", self.cache, {KEY: {NEW: [dep.name]}})
            self.assertTrue(dep.exists() and ambiguous.exists() and shared.exists())
            gc.collect("zig", self.cache, self.current)
            self.assertFalse(dep.exists())
            self.assertTrue(
                ambiguous.exists() and shared.exists() and bootstrap.exists()
            )

    def test_budget_rechecks_changed_outputs_and_limits_work(self):
        first = self.historical("1" * 32)
        second = self.historical("2" * 32)
        with (
            mock.patch.object(
                gc.time, "time_ns", return_value=time.time_ns() + 2 * gc.GRACE_NS
            ),
            mock.patch.dict(os.environ, {gc.UNMANAGED_LIMIT: "0"}),
            mock.patch.object(gc, "MAX_EVICTIONS", 1),
        ):

            def change(_):
                (first / "changed").write_text("in use")
                (second / "changed").write_text("in use")
                return True

            with mock.patch.object(gc, "idle", side_effect=change):
                gc.collect("zig", self.cache, self.current)
            self.assertTrue(first.exists() and second.exists())
            with mock.patch.object(gc, "idle", return_value=True):
                gc.collect("zig", self.cache, self.current)
            self.assertEqual(sum(p.exists() for p in (first, second)), 1)

    def test_worktree_cache_boundaries(self):
        def cache_for(args):
            with gc.build_cache(["zig", *args]) as cache:
                return cache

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
            self.assertEqual(cache_for(["build"]), self.root / "chosen")
            self.assertEqual(
                cache_for(["build", "--", "--cache-dir", "ignored"]),
                self.root / "chosen",
            )
            self.assertEqual(
                cache_for(["build", "--cache-dir", str(self.cache)]), self.cache
            )
            for path in (
                ".",
                "redirect",
                "nested/cache",
                "shared/cache",
                ".git",
                ".worktrees/other/cache",
                "zig-local",
                str(self.root.parent),
            ):
                with self.subTest(path=path):
                    self.assertIsNone(cache_for(["build", "--cache-dir=" + path]))

    def test_graph_consumer_keeps_input_until_it_rebuilds(self):
        with mock.patch.object(gc, "idle", return_value=True):
            gc.collect("zig", self.cache, {OTHER: {NEW: [OLD]}})
            gc.collect("zig", self.cache, self.current)
            self.assertTrue(self.old.exists())
            gc.collect("zig", self.cache, {OTHER: {NEW: []}})
            self.assertFalse(self.old.exists())
            self.assertTrue(self.new.exists())

    def register_consumer(self):
        consumer = self.cache / "o" / ("1" * 32)
        consumer.mkdir()
        (consumer / "probe.o").touch()
        link = self.h / OTHER
        # Only the graph records the dependency, so the manifest alone
        # cannot protect the library if the collector forgets the consumer.
        link.write_text("consumer")
        self.mapping[OTHER] = consumer.name
        gc.collect("zig", self.cache, {OTHER: {consumer.name: [OLD]}})
        gc.collect("zig", self.cache, self.current)
        self.assertTrue(self.old.exists())
        return consumer, link

    def test_pending_consumer_keeps_graph_inputs_until_parent_releases_it(self):
        with mock.patch.object(gc, "idle", return_value=True):
            consumer, link = self.register_consumer()
            parent = "2" * 32
            gc.collect("zig", self.cache, {parent: {NEW: [consumer.name]}})
            gc.collect("zig", self.cache, {OTHER: {NEW: []}})
            self.assertTrue(consumer.exists())
            self.assertTrue(self.old.exists())
            # An unrelated collection must recover the graph edge from disk.
            gc.collect("zig", self.cache, self.current)
            self.assertTrue(self.old.exists())
            gc.collect("zig", self.cache, {parent: {NEW: []}})
            self.assertFalse(consumer.exists())
            self.assertFalse(link.exists())
            self.assertFalse(self.old.exists())
            self.assertTrue(self.new.exists())
            self.assertFalse(gc.read_index(self.cache / gc.INDEX)[2])

    def test_reactivated_consumer_replaces_pending_inputs(self):
        with mock.patch.object(gc, "idle", return_value=True):
            consumer, _ = self.register_consumer()
            parent = "2" * 32
            gc.collect("zig", self.cache, {parent: {NEW: [consumer.name]}})
            gc.collect("zig", self.cache, {OTHER: {NEW: []}})
            self.assertTrue(self.old.exists())
            gc.collect("zig", self.cache, {OTHER: {consumer.name: [NEW]}})
            state = gc.read_index(self.cache / gc.INDEX)
            self.assertNotIn(consumer.name, state.pending)
            self.assertEqual(state.targets[OTHER][consumer.name], [NEW])
            self.assertFalse(self.old.exists())
            self.assertTrue(consumer.exists())
            self.assertTrue(self.new.exists())

    def test_unrelated_profile_cannot_release_pending_inputs(self):
        with mock.patch.object(gc, "idle", return_value=True):
            consumer, _ = self.register_consumer()
            parent, other_profile = "2" * 32, "3" * 32
            gc.collect("zig", self.cache, {parent: {NEW: [consumer.name]}})
            gc.collect("zig", self.cache, {OTHER: {NEW: []}})
            gc.collect("zig", self.cache, {other_profile: {consumer.name: []}})
            gc.collect("zig", self.cache, self.current)
            self.assertTrue(self.old.exists())
            gc.collect("zig", self.cache, {other_profile: {NEW: []}})
            self.assertTrue(self.old.exists())
            gc.collect("zig", self.cache, {parent: {NEW: []}})
            self.assertFalse(consumer.exists())
            self.assertFalse(self.old.exists())

    def test_committed_journals_are_not_replayed_after_unlink_failure(self):
        with mock.patch.object(gc, "idle", return_value=True):
            consumer, _ = self.register_consumer()
            parent = "2" * 32
            gc.collect("zig", self.cache, {parent: {NEW: [consumer.name]}})

            def build(output, result):
                record = Path(os.environ[gc.JOURNAL]) / "0"
                record.write_bytes(
                    b"\0".join([OTHER.encode(), os.fsencode(output), b"", b""])
                )
                return result

            self.assertEqual(
                gc.run("zig", lambda: build(consumer, 1), cache=self.cache), 1
            )
            unlink = Path.unlink

            def interrupt(path, *args, **kwargs):
                if path.name.startswith(gc.OBSERVED):
                    raise OSError("journal cleanup interrupted")
                return unlink(path, *args, **kwargs)

            with mock.patch.object(Path, "unlink", interrupt):
                self.assertEqual(
                    gc.run("zig", lambda: build(self.new, 0), cache=self.cache), 0
                )
            self.assertTrue(gc.observations(self.cache))
            self.assertTrue(self.old.exists())
            gc.collect("zig", self.cache, {parent: {NEW: []}})
            self.assertFalse(gc.observations(self.cache))
            self.assertFalse(consumer.exists())
            self.assertFalse(self.old.exists())

    def test_checkpoint_failure_preserves_manifest_and_outputs(self):
        with mock.patch.object(gc, "idle", return_value=True):
            consumer, link = self.register_consumer()
            link.write_text(f"o/{OLD}/test_zcu.o")
            index = self.cache / gc.INDEX
            before = index.read_bytes()
            with mock.patch.object(Path, "replace", side_effect=OSError("disk full")):
                with self.assertRaisesRegex(OSError, "disk full"):
                    gc.collect("zig", self.cache, {OTHER: {NEW: []}})
            self.assertEqual(index.read_bytes(), before)
            self.assertTrue(link.exists())
            self.assertTrue(consumer.exists())
            self.assertTrue(self.old.exists())

    def test_interrupted_removal_keeps_manifest_only_dependency(self):
        with mock.patch.object(gc, "idle", return_value=True):
            consumer, link = self.register_consumer()
            link.write_text(f"o/{OLD}/test_zcu.o")
            gc.collect("zig", self.cache, {OTHER: {consumer.name: []}})
            self.assertTrue(self.old.exists())

            # Fail after invalidating the manifest but before removing the
            # consumer. The next build still needs that consumer.
            remove = shutil.rmtree

            def interrupt(path, *args, **kwargs):
                if path == consumer:
                    self.assertFalse(link.exists())
                    raise OSError("interrupted removal")
                return remove(path, *args, **kwargs)

            with mock.patch.object(shutil, "rmtree", side_effect=interrupt):
                with self.assertRaisesRegex(OSError, "interrupted removal"):
                    gc.collect("zig", self.cache, {OTHER: {NEW: []}})

            parent = "2" * 32
            gc.collect("zig", self.cache, {parent: {NEW: [consumer.name]}})
            self.assertTrue(consumer.exists())
            self.assertTrue(self.old.exists())
            gc.collect("zig", self.cache, {parent: {NEW: []}, OTHER: {NEW: []}})
            self.assertFalse(consumer.exists())
            self.assertFalse(self.old.exists())
            self.assertTrue(self.new.exists())

    def test_retirement_orders_mixed_dependencies_and_keeps_cycles(self):
        # A graph edge followed by a manifest edge, in reverse digest order.
        pending = {NEW: [OLD], OLD: [], "1" * 32: []}
        entries = {KEY: gc.Entry([], OLD, ["1" * 32], True)}
        self.assertEqual(
            gc.retirement_order(set(pending), pending, entries), [NEW, OLD, "1" * 32]
        )
        self.assertEqual(gc.retirement_order({OLD, "1" * 32}, pending, entries), [])
        pending[OLD] = [NEW]
        self.assertEqual(gc.retirement_order(set(pending), pending, entries), [])

    def test_legacy_pending_list_is_readable(self):
        import json

        index = self.cache / gc.INDEX
        data = json.loads(index.read_text())
        data["pending"] = [OLD]
        index.write_text(json.dumps(data))
        self.assertEqual(gc.read_index(index).pending, {OLD: {gc.UNOWNED: []}})

    def test_failed_journals_merge_inputs_until_successful_rebuild(self):
        with mock.patch.object(gc, "idle", return_value=True):
            consumer, _ = self.register_consumer()

            def failed():
                record = Path(os.environ[gc.JOURNAL]) / "0"
                record.write_bytes(
                    b"\0".join(
                        [
                            OTHER.encode(),
                            os.fsencode(consumer),
                            os.fsencode(dep),
                            b"",
                            b"",
                        ]
                    )
                )
                return 1

            for dep in (self.new, self.cache / "o" / ("3" * 32)):
                self.assertEqual(gc.run("zig", failed, cache=self.cache), 1)
            gc.collect("zig", self.cache, self.current)
            self.assertTrue(self.old.exists())
            targets = gc.read_index(self.cache / gc.INDEX).targets
            self.assertEqual(set(targets[OTHER][consumer.name]), {OLD, NEW, dep.name})
            gc.collect("zig", self.cache, {OTHER: {consumer.name: [NEW]}})
            self.assertFalse(self.old.exists())
            self.assertTrue(consumer.exists())

    def test_missing_consumer_releases_library_after_manifest_disappears(self):
        with mock.patch.object(gc, "idle", return_value=True):
            consumer, link = self.register_consumer()
            shutil.rmtree(consumer)
            gc.collect("zig", self.cache, self.current)
            self.assertTrue(self.old.exists())
            link.unlink()
            index = self.cache / gc.INDEX
            before = index.read_bytes()
            gc.collect("zig", self.cache, self.current, preview=True)
            self.assertEqual(index.read_bytes(), before)
            self.assertTrue(self.old.exists())
            gc.collect("zig", self.cache, self.current)
            self.assertFalse(self.old.exists())
            self.assertTrue(self.new.exists())
            state = gc.read_index(index)
            self.assertNotIn(OTHER, state.targets)
            self.assertNotIn(OLD, state.pending)

    def test_missing_manifest_keeps_present_or_uncertain_consumer(self):
        with mock.patch.object(gc, "idle", return_value=True):
            consumer, link = self.register_consumer()
            link.unlink()
            gc.collect("zig", self.cache, self.current)
            self.assertTrue(self.old.exists())
            shutil.rmtree(consumer)
            consumer.symlink_to(self.root / "missing")
            gc.collect("zig", self.cache, self.current)
            self.assertTrue(self.old.exists())
            consumer.unlink()
            # On Python 3.12, is_symlink() also calls lstat(). Simulate an
            # unreadable consumer without blocking the cache root checks.
            original_lstat = Path.lstat
            checked = False

            def unreadable_consumer(path):
                nonlocal checked
                if path == consumer:
                    checked = True
                    raise PermissionError
                return original_lstat(path)

            with mock.patch.object(Path, "lstat", unreadable_consumer):
                gc.collect("zig", self.cache, self.current)
            self.assertTrue(checked)
            self.assertTrue(self.old.exists())
            self.assertIn(OTHER, gc.read_index(self.cache / gc.INDEX)[1])

    def test_missing_consumer_still_referenced_by_another_target(self):
        with mock.patch.object(gc, "idle", return_value=True):
            consumer, link = self.register_consumer()
            link.unlink()
            shutil.rmtree(consumer)
            parent = "2" * 32
            gc.collect("zig", self.cache, {parent: {NEW: [consumer.name]}})
            self.assertTrue(self.old.exists())
            self.assertIn(OTHER, gc.read_index(self.cache / gc.INDEX)[1])
            gc.collect("zig", self.cache, {parent: {NEW: []}})
            self.assertFalse(self.old.exists())

    def test_consumer_restored_during_sweep_keeps_library(self):
        consumer, link = self.register_consumer()
        link.unlink()
        saved = consumer.rename(self.root / "saved")

        def restore(_):
            if saved.exists():
                saved.rename(consumer)
            return True

        with mock.patch.object(gc, "idle", side_effect=restore):
            gc.collect("zig", self.cache, self.current)
        self.assertTrue(consumer.exists())
        self.assertTrue(self.old.exists())
        self.assertIn(OTHER, gc.read_index(self.cache / gc.INDEX)[1])

    def test_shared_graph_output_requires_both_replacements(self):
        with mock.patch.object(gc, "idle", return_value=True):
            gc.collect("zig", self.cache, {OTHER: {OLD: []}})
            gc.collect("zig", self.cache, self.current)
            self.assertTrue(self.old.exists())
            gc.collect("zig", self.cache, {OTHER: {NEW: []}})
            self.assertFalse(self.old.exists())

    def test_manifest_reference_crosses_chunk_boundary(self):
        reference = b"o/" + OLD.encode()
        self.manifest.write_bytes(b"x" * 65535 + reference + b"/a " + reference)
        self.assertEqual(gc.manifest_inputs(self.manifest), [OLD])

    def test_foreign_and_truncated_records_are_rejected(self):
        journal = self.cache / "records"
        journal.mkdir()
        for raw in (
            os.fsencode(self.old),
            os.fsencode(self.old) + b"\0",
            os.fsencode(self.root / "o" / OLD) + b"\0\0",
        ):
            (journal / "0").write_bytes(KEY.encode() + b"\0" + raw)
            with self.assertRaises(ValueError):
                gc.read_records(self.cache, journal)

    @unittest.skipUnless(sys.platform in ("darwin", "linux"), "POSIX locking")
    def test_partial_build_waits_for_its_own_target(self):
        failed = self.cache / "o" / ("f" * 32)
        failed.mkdir()
        (failed / "lib.a").touch()

        def build():
            record = Path(os.environ[gc.JOURNAL]) / "0"
            record.write_bytes(KEY.encode() + b"\0" + os.fsencode(failed) + b"\0\0")
            return 1

        with mock.patch.object(gc, "idle", return_value=True):
            self.assertEqual(gc.run("zig", build, cache=self.cache), 1)
            gc.collect("zig", self.cache, {OTHER: {NEW: []}})
            self.assertTrue(failed.exists())
            self.assertTrue(self.old.exists())
            gc.collect("zig", self.cache, self.current, preview=True)
            self.assertTrue(failed.exists())
            gc.collect("zig", self.cache, self.current)
            self.assertFalse(failed.exists())
            self.assertFalse(self.old.exists())

    def test_manifest_changes_during_sweep(self):
        def another_build(_):
            self.manifest.write_text("concurrent replacement")
            return True

        with mock.patch.object(gc, "idle", side_effect=another_build):
            gc.collect("zig", self.cache, self.current)
        self.assertTrue(self.old.exists())

    def test_unknown_output_and_missing_manifest_survive(self):
        self.manifest.unlink()
        gc.collect("zig", self.cache, {})
        self.assertTrue(self.old.exists())
        self.assertTrue(self.new.exists())

    def test_invalid_previous_hash_cannot_escape_cache(self):
        import json

        index = self.cache / gc.INDEX
        index.write_text(
            json.dumps({"entries": {}, "targets": {}, "pending": ["../../outside"]})
        )
        with self.assertRaises(ValueError):
            gc.collect("zig", self.cache, self.current)
        self.assertTrue(self.old.exists())

    def test_missing_replacement(self):
        self.new.rename(self.cache / "other")
        with mock.patch.object(gc, "idle", return_value=True):
            gc.collect("zig", self.cache, self.current)
        self.assertTrue(self.old.exists())

    def test_symlink_does_not_redirect_removal(self):
        outside = self.root / "outside"
        self.old.rename(outside)
        self.old.symlink_to(outside, target_is_directory=True)
        with mock.patch.object(gc, "idle", return_value=True):
            gc.collect("zig", self.cache, self.current)
        self.assertTrue((outside / "test_zcu.o").exists())

    @unittest.skipUnless(sys.platform in ("darwin", "linux"), "POSIX locking")
    def test_older_build_finishing_last_defers_both_versions(self):
        def publish(path):
            record = Path(os.environ[gc.JOURNAL]) / "0"
            record.write_bytes(KEY.encode() + b"\0" + os.fsencode(path) + b"\0\0")
            return 0

        def older():
            publish(self.old)
            return gc.run("zig", lambda: publish(self.new), cache=self.cache)

        with mock.patch.object(gc, "idle", return_value=True):
            self.assertEqual(gc.run("zig", older, cache=self.cache), 0)
            self.assertTrue(self.manifest.exists())
            self.assertTrue(self.old.exists())
            self.assertTrue(self.new.exists())
            self.assertEqual(
                gc.run("zig", lambda: publish(self.new), cache=self.cache), 0
            )
            self.assertTrue(self.manifest.exists())
            self.assertFalse(self.old.exists())
            self.assertTrue(self.new.exists())
            self.assertFalse(list(self.cache.glob("antfly-observed-*.json")))

    @unittest.skipUnless(sys.platform in ("darwin", "linux"), "POSIX locking")
    def test_failed_build_and_concurrent_writer(self):
        import fcntl

        def completed():
            journal = Path(os.environ[gc.JOURNAL])
            (journal / "0").write_bytes(
                KEY.encode() + b"\0" + os.fsencode(self.new) + b"\0\0"
            )
            return 0

        with (
            mock.patch.object(Path, "cwd", return_value=self.root),
            mock.patch.object(gc, "idle", return_value=True),
        ):
            self.assertEqual(gc.run("zig", lambda: 7, cache=self.cache), 7)
            self.assertTrue(self.old.exists())
            fd = os.open(self.cache, os.O_RDONLY)
            try:
                fcntl.flock(fd, fcntl.LOCK_SH)
                self.assertEqual(gc.run("zig", completed, cache=self.cache), 0)
                self.assertTrue(self.old.exists())
            finally:
                os.close(fd)
            self.assertEqual(gc.run("zig", completed, cache=self.cache), 0)
            self.assertFalse(self.old.exists())


class LauncherTest(unittest.TestCase):
    @unittest.skipUnless(sys.platform in ("darwin", "linux"), "POSIX locking")
    def test_worktree_builds(self):
        with (
            mock.patch.dict(os.environ, {"ANTFLY_ZIG_CACHE_GC": "1"}),
            mock.patch.object(Path, "cwd", return_value=ROOT),
            mock.patch.object(launcher, "zig_version", return_value="0.17.0"),
            mock.patch.object(launcher, "execute_build", return_value=0),
            mock.patch.object(gc, "run", return_value=0) as run,
        ):
            os.environ.pop("ZIG_LOCAL_CACHE_DIR", None)
            for args in (
                ["--watch"],
                ["-Drecord-compiler-outputs=false"],
                ["--cache-dir", "/outside"],
                ["--help"],
                ["--cache-dir=zig-local"],
            ):
                with mock.patch.object(sys, "argv", ["launcher", "--", "build", *args]):
                    self.assertEqual(launcher.main(), 0)
            with (
                mock.patch.object(
                    launcher, "zig_version", return_value="0.17.0-dev.100"
                ),
                mock.patch.object(sys, "argv", ["launcher", "--", "build", "test"]),
            ):
                self.assertEqual(launcher.main(), 0)
            run.assert_not_called()
            with (
                mock.patch.object(Path, "cwd", return_value=ROOT / "pkg/inference"),
                mock.patch.object(sys, "argv", ["launcher", "--", "build", "check"]),
            ):
                launcher.main()
                run.assert_called_once()
                run.reset_mock()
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
    def install_recorder(self, root):
        for name in (
            "compile_memory.zig",
            "antfly/source_paths.zig",
            "antfly/cache_records.zig",
        ):
            dest = root / "build_support" / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(ROOT / "build_support" / name, dest)

    @unittest.skipUnless(sys.platform in ("darwin", "linux"), "POSIX locking")
    def test_conflicting_profiles_are_skipped(self):
        zig = os.environ.get("ZIG", "zig")
        if subprocess.check_output([zig, "version"], text=True).strip() != "0.17.0":
            self.skipTest("requires Zig 0.17.0")
        parent = ROOT / ".zig-cache"
        parent.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=parent) as tmp:
            root = Path(tmp)
            self.install_recorder(root)
            (root / "main.zig").write_text("pub fn main() void {}")
            (root / "build.zig").write_text("""
const std = @import("std");
pub fn build(b: *std.Build) void {
    defer @import("build_support/antfly/cache_records.zig").add(b);
    for ([_][]const u8{"first", "second"}) |name| {
        const exe = b.addExecutable(.{.name = "same", .root_module = b.createModule(.{
            .root_source_file = b.path("main.zig"), .target = b.graph.host,
        })});
        b.step(name, name).dependOn(&b.addInstallArtifact(exe, .{}).step);
    }
}
""")
            journal = root / "records"
            journal.mkdir()
            env = dict(
                os.environ,
                ZIG_LOCAL_CACHE_DIR=str(root / ".zig-cache"),
                ANTFLY_ZIG_BUILD_JOURNAL=str(journal),
            )
            subprocess.check_call(
                [zig, "build", "first", "-Drecord-compiler-outputs"], cwd=root, env=env
            )
            self.assertTrue((root / "zig-out/bin/same").is_file())
            self.assertEqual(list(journal.iterdir()), [])

    @unittest.skipUnless(sys.platform in ("darwin", "linux"), "POSIX locking")
    def test_plain_build_retires_previous_object_without_launcher(self):
        zig = os.environ.get("ZIG", "zig")
        if subprocess.check_output([zig, "version"], text=True).strip() != "0.17.0":
            self.skipTest("requires Zig 0.17.0")
        parent = ROOT / ".zig-cache"
        parent.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=parent) as tmp:
            root = Path(tmp) / "zig"
            self.install_recorder(root)
            (root / "tools").mkdir()
            (root.parent / "scripts").mkdir()
            shutil.copy(gc.ACTIVITY, root.parent / "scripts")
            shutil.copy(ROOT / "tools/zig_cache_gc.py", root / "tools")
            (root / "build.zig").write_text("""
const std = @import("std");
pub fn build(b: *std.Build) void {
    defer @import("build_support/antfly/cache_records.zig").automatic(b, "tools/zig_cache_gc.py");
    const obj = b.addObject(.{ .name = "probe", .root_module = b.createModule(.{
        .root_source_file = b.path("small.zig"),
        .target = b.resolveTargetQuery(.{ .cpu_arch = .aarch64, .os_tag = .freestanding }),
        .optimize = .ReleaseSmall,
    }) });
    obj.use_llvm = false;
    const install = b.addInstallFile(obj.getEmittedBin(), "probe.o");
    b.getInstallStep().dependOn(&install.step);
    b.step("also", "same compiler").dependOn(&install.step);
}
""")
            cache = root / ".zig-cache"
            env = dict(
                os.environ, ZIG_LOCAL_CACHE_DIR=str(cache), ANTFLY_ZIG_CACHE_GC="1"
            )

            def build(value):
                (root / "small.zig").write_text(
                    f"export fn answer() u32 {{ return {value}; }}"
                )
                subprocess.check_call(
                    [zig, "build", "install", "also", "-j2"], cwd=root, env=env
                )

            # This fixture has an isolated cache. A separate build running
            # at the parent repository would otherwise veto the fixture.
            env.update(
                CACHE_GC_ZIG_PROC_NAMES="fixturezig",
                CACHE_GC_RUST_PROC_NAMES="fixturecargo",
            )
            build(42)
            (first,) = cache.glob("o/*/probe.o")
            self.assertEqual(len(list(gc.direct_journals(cache))), 1)
            build(43)
            (second,) = set(cache.glob("o/*/probe.o")) - {first}
            stamp = second.stat().st_mtime_ns
            subprocess.check_call([zig, "build"], cwd=root, env=env)
            self.assertFalse(first.exists())
            self.assertEqual(second.stat().st_mtime_ns, stamp)
            self.assertTrue((cache / gc.INDEX).exists())
            self.assertEqual(len(list(gc.direct_journals(cache))), 1)

            # An unavailable or broken optional helper must not fail Zig.
            (root / "tools/zig_cache_gc.py").write_text("raise SystemExit(7)")
            subprocess.check_call([zig, "build"], cwd=root, env=env)

    def test_decoder_fails_closed(self):
        import io

        with mock.patch.object(subprocess, "Popen") as popen:
            process = popen.return_value.__enter__.return_value
            process.stdout = io.BytesIO(b"changed format")
            process.wait.return_value = 0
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
            self.install_recorder(root)
            (root / "build.zig").write_text("""
const std = @import("std");
pub fn build(b: *std.Build) void {
    defer @import("build_support/antfly/cache_records.zig").add(b);
    const exe = b.addExecutable(.{.name = "probe", .root_module = b.createModule(.{
        .root_source_file = b.path("main.zig"), .target = b.graph.host,
    })});
    // A symbolic SDK path used to make the entire compiler profile unknown.
    exe.root_module.addIncludePath(std.Build.LazyPath.zig_lib.path(b, "include"));
    exe.root_module.omit_frame_pointer = b.option(bool, "omit", "omit frame pointer") orelse false;
    exe.link_function_sections = b.option(bool, "sections", "function sections") orelse false;
    b.installArtifact(exe);
}
""")
            source = root / "main.zig"

            flags = []

            def build():
                return subprocess.call(
                    [zig, "build", "-Drecord-compiler-outputs", *flags], cwd=root
                )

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
                self.assertEqual(gc.run(zig, build, cache=root / ".zig-cache"), 0)
                first = binary()
                source.write_text(
                    'pub fn main() void { @import("std").debug.print("ok", .{}); }'
                )
                self.assertEqual(gc.run(zig, build, cache=root / ".zig-cache"), 0)
                self.assertFalse(first.exists())
                second = binary()
                stat = second.stat()
                self.assertEqual(gc.run(zig, build, cache=root / ".zig-cache"), 0)
                self.assertEqual(stat.st_mtime_ns, binary().stat().st_mtime_ns)
                self.assertEqual(
                    subprocess.check_output(
                        [root / "zig-out/bin/probe"], stderr=subprocess.STDOUT
                    ),
                    b"ok",
                )

                # No generated module here. Both codegen and linker settings
                # still need separate profiles, including on a switch back.
                cached = {second: stat.st_mtime_ns}
                for flags, count in [(["-Domit"], 2), (["-Dsections"], 3), ([], 3)]:
                    self.assertEqual(gc.run(zig, build, cache=root / ".zig-cache"), 0)
                    outputs = {
                        p: p.stat().st_mtime_ns
                        for p in (root / ".zig-cache/o").glob("*/probe")
                    }
                    self.assertEqual(len(outputs), count)
                    self.assertLessEqual(cached.items(), outputs.items())
                    cached = outputs

                # A direct build leaves an older variant outside the journal.
                # Evict it under pressure and prove Zig can rebuild it.
                flags = ["-Domit", "-Dsections"]
                self.assertEqual(build(), 0)
                cache = root / ".zig-cache"
                (orphan,) = set(cache.glob("o/*/probe")) - cached.keys()
                info = gc.artifact(orphan.parent)
                if info is not None and info.marker:
                    with (
                        mock.patch.dict(os.environ, {gc.UNMANAGED_LIMIT: "0"}),
                        mock.patch.object(
                            gc.time,
                            "time_ns",
                            return_value=time.time_ns() + 2 * gc.GRACE_NS,
                        ),
                    ):
                        flags = []
                        self.assertEqual(gc.run(zig, build, cache=cache), 0)
                        self.assertFalse(orphan.exists())
                        self.assertTrue(all(p.exists() for p in cached))
                    flags = ["-Domit", "-Dsections"]
                    self.assertEqual(gc.run(zig, build, cache=cache), 0)
                    # A fresh compiler invocation can choose a new digest.
                    (rebuilt,) = set(cache.glob("o/*/probe")) - cached.keys()
                    self.assertEqual(
                        subprocess.check_output([rebuilt], stderr=subprocess.STDOUT),
                        b"ok",
                    )
                    stamp = rebuilt.stat().st_mtime_ns
                    self.assertEqual(gc.run(zig, build, cache=cache), 0)
                    self.assertEqual(rebuilt.stat().st_mtime_ns, stamp)

    @unittest.skipUnless(sys.platform in ("darwin", "linux"), "POSIX locking")
    def test_native_paths_and_c_flags_survive_switching(self):
        zig = os.environ.get("ZIG", "zig")
        if subprocess.check_output([zig, "version"], text=True).strip() != "0.17.0":
            self.skipTest("requires Zig 0.17.0 cache-cat")
        parent = ROOT / ".zig-cache"
        parent.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=parent) as tmp:
            root = Path(tmp)
            self.install_recorder(root)
            (root / "build.zig").write_text("""
const std = @import("std");
pub fn build(b: *std.Build) void {
    defer @import("build_support/antfly/cache_records.zig").add(b);
    const mod = b.createModule(.{
        .root_source_file = b.path("main.zig"), .target = b.graph.host, .link_libc = true,
    });
    const exe = b.addExecutable(.{ .name = "probe", .root_module = mod });
    exe.linkage = .dynamic;
    mod.addRPath(b.graph.cwdRelativePath(b.option([]const u8, "lib", "lib") orelse "/opt/one"));
    mod.addCSourceFile(.{ .file = b.path("a.c"), .flags = &.{
        if (b.option(bool, "single", "single") orelse false) "-DVAL=2" else "-DVAL=1",
    } });
    mod.addCSourceFiles(.{ .files = &.{"b.c"}, .flags = &.{
        if (b.option(bool, "group", "group") orelse false) "-DVAL=4" else "-DVAL=0",
    } });
    b.installArtifact(exe);
}
""")
            (root / "main.zig").write_text("""
extern fn a() c_int;
extern fn b() c_int;
pub fn main() u8 { return @intCast(a() + b()); }
""")
            for name in ("a", "b"):
                (root / f"{name}.c").write_text(f"int {name}(void) {{ return VAL; }}")

            def build():
                return subprocess.call(
                    [zig, "build", "-Drecord-compiler-outputs", *flags], cwd=root
                )

            cache = root / ".zig-cache"
            cached = {}
            with (
                mock.patch.object(gc, "idle", return_value=True),
                mock.patch.dict(os.environ, {"ANTFLY_ZIG_CACHE_GC": "1"}),
            ):
                os.environ.pop("ZIG_LOCAL_CACHE_DIR", None)
                for flags, expected, count in [
                    ([], 1, 1),
                    (["-Dlib=/opt/two"], 1, 2),
                    (["-Dsingle"], 2, 3),
                    (["-Dgroup"], 5, 4),
                    ([], 1, 4),
                ]:
                    self.assertEqual(gc.run(zig, build, cache=cache), 0)
                    self.assertEqual(
                        subprocess.call([root / "zig-out/bin/probe"]), expected
                    )
                    outputs = {p: p.stat().st_mtime_ns for p in cache.glob("o/*/probe")}
                    self.assertEqual(len(outputs), count)
                    self.assertLessEqual(cached.items(), outputs.items())
                    cached = outputs

    @unittest.skipUnless(sys.platform in ("darwin", "linux"), "POSIX locking")
    def test_copied_module_tracks_source_path_and_retires_edits(self):
        zig = os.environ.get("ZIG", "zig")
        if subprocess.check_output([zig, "version"], text=True).strip() != "0.17.0":
            self.skipTest("requires Zig 0.17.0")
        parent = ROOT / ".zig-cache"
        parent.mkdir(exist_ok=True)
        with (
            tempfile.TemporaryDirectory(dir=parent) as tmp,
            mock.patch.object(gc, "idle", return_value=True),
            mock.patch.dict(os.environ, {"ANTFLY_ZIG_CACHE_GC": "1"}),
        ):
            root = Path(tmp)
            self.install_recorder(root)
            cache = root / ".zig-cache"
            os.environ["ZIG_LOCAL_CACHE_DIR"] = str(cache)
            (root / "build.zig").write_text("""
const std = @import("std");
pub fn build(b: *std.Build) void {
    defer @import("build_support/antfly/cache_records.zig").add(b);
    const alternate = b.option(bool, "alternate", "alternate config") orelse false;
    const files = b.addWriteFiles();
    const config = files.addCopyFile(b.path(if (alternate) "second.zig" else "first.zig"), "config.zig");
    const exe = b.addExecutable(.{ .name = "probe", .root_module = b.createModule(.{
        .root_source_file = b.path("main.zig"), .target = b.graph.host,
    }) });
    exe.root_module.addImport("config", b.createModule(.{ .root_source_file = config }));
    b.installArtifact(exe);
}
""")
            (root / "main.zig").write_text(
                'pub fn main() u8 { return @import("config").value; }'
            )
            first = root / "first.zig"
            first.write_text("pub const value = 1;")
            (root / "second.zig").write_text("pub const value = 2;")

            def run(expected, *flags):
                def build():
                    return subprocess.call(
                        [zig, "build", "-Drecord-compiler-outputs", *flags], cwd=root
                    )

                self.assertEqual(gc.run(zig, build, cache=cache), 0)
                self.assertEqual(
                    subprocess.call([root / "zig-out/bin/probe"]), expected
                )
                return {p: p.stat().st_mtime_ns for p in cache.glob("o/*/probe")}

            original = run(1)
            self.assertEqual(len(original), 1)
            both = run(2, "-Dalternate")
            self.assertEqual(len(both), 2)
            self.assertLessEqual(original.items(), both.items())
            self.assertEqual(run(1), both)

            first.write_text("pub const value = 33;")
            edited = run(33)
            self.assertEqual(len(edited), 2)
            self.assertTrue(original.keys().isdisjoint(edited))
            self.assertLessEqual(both.items() - original.items(), edited.items())

    @unittest.skipUnless(sys.platform in ("darwin", "linux"), "POSIX locking")
    def test_generated_option_variants_survive_switching(self):
        self.check_generated_variants([])

    @unittest.skipUnless(sys.platform in ("darwin", "linux"), "POSIX locking")
    def test_copied_generated_variants_survive_switching(self):
        self.check_generated_variants(["-Dcopy"])

    def check_generated_variants(self, copy_flags):
        zig = os.environ.get("ZIG", "zig")
        if subprocess.check_output([zig, "version"], text=True).strip() != "0.17.0":
            self.skipTest("requires Zig 0.17.0")
        parent = ROOT / ".zig-cache"
        parent.mkdir(exist_ok=True)
        with (
            tempfile.TemporaryDirectory(dir=parent) as tmp,
            mock.patch.object(gc, "idle", return_value=True),
            mock.patch.dict(os.environ, {"ANTFLY_ZIG_CACHE_GC": "1"}),
        ):
            root = Path(tmp)
            self.install_recorder(root)
            cache = root / ".zig-cache"
            os.environ["ZIG_LOCAL_CACHE_DIR"] = str(cache)
            (root / "build.zig").write_text("""
const std = @import("std");
pub fn build(b: *std.Build) void {
    defer @import("build_support/antfly/cache_records.zig").add(b);
    const options = b.addOptions();
    options.addOption(bool, "profile", b.option(bool, "profile", "enable profiling") orelse false);
    options.addOptionPath("file", b.path(if (b.option(bool, "file", "alternate file") orelse false) "b.txt" else "a.txt"));
    options.addOptionPathDirectory("dir", b.path(if (b.option(bool, "dir", "alternate directory") orelse false) "two" else "one"));
    options.addOptionPathUntracked("label", b.path(if (b.option(bool, "label", "alternate label") orelse false) "y" else "x"));
    const exe = b.addExecutable(.{.name = "probe", .root_module = b.createModule(.{
        .root_source_file = b.path("main.zig"), .target = b.graph.host,
    })});
    const mode = b.option(bool, "extra", "extra instrumentation") orelse false;
    const generated = b.addWriteFiles().add("mode.zig", if (mode) "pub const extra = true;" else "pub const extra = false;");
    if (b.option(bool, "copy", "copy generated modules") orelse false) {
        const stage = b.addWriteFiles();
        const files = b.addWriteFiles();
        const settings = files.addCopyFile(options.getOutput(), "settings.zig");
        const intermediate = stage.addCopyFile(generated, "intermediate.zig");
        const renamed = files.addCopyFile(intermediate, "renamed.zig");
        exe.root_module.addImport("settings", b.createModule(.{.root_source_file = settings}));
        exe.root_module.addImport("mode", b.createModule(.{.root_source_file = renamed}));
    } else {
        exe.root_module.addOptions("settings", options);
        exe.root_module.addImport("mode", b.createModule(.{.root_source_file = generated}));
    }
    b.installArtifact(exe);
}
""")
            for name in ("a.txt", "b.txt"):
                (root / name).write_text("same contents")
            for name in ("one", "two"):
                (root / name).mkdir()
            (root / "main.zig").write_text("""
const std = @import("std");
const settings = @import("settings");
pub fn main() void {
    std.debug.print("{any}/{any}/{s}/{s}/{s}", .{
        settings.profile, @import("mode").extra,
        std.fs.path.basename(settings.file),
        std.fs.path.basename(settings.dir),
        std.fs.path.basename(settings.label),
    });
}
""")

            def build():
                return subprocess.call(
                    [zig, "build", "-Drecord-compiler-outputs", *copy_flags, *flags],
                    cwd=root,
                )

            cached = {}
            for flags, expected, count in [
                ([], b"false/false/a.txt/one/x", 1),
                (["-Dprofile"], b"true/false/a.txt/one/x", 2),
                (["-Dextra"], b"false/true/a.txt/one/x", 3),
                (["-Dfile"], b"false/false/b.txt/one/x", 4),
                (["-Ddir"], b"false/false/a.txt/two/x", 5),
                (["-Dlabel"], b"false/false/a.txt/one/y", 6),
                (["-j2"], b"false/false/a.txt/one/x", 6),
            ]:
                self.assertEqual(gc.run(zig, build, cache=cache), 0)
                self.assertEqual(
                    subprocess.check_output(
                        [root / "zig-out/bin/probe"], stderr=subprocess.STDOUT
                    ),
                    expected,
                )
                files = {p: p.stat().st_mtime_ns for p in cache.glob("o/*/probe")}
                self.assertEqual(len(files), count)
                self.assertLessEqual(cached.items(), files.items())
                cached = files

    @unittest.skipUnless(sys.platform in ("darwin", "linux"), "POSIX locking")
    def test_linked_profiles_reuse_binaries_across_source_digest_changes(self):
        import hashlib

        zig = os.environ.get("ZIG", "zig")
        if subprocess.check_output([zig, "version"], text=True).strip() != "0.17.0":
            self.skipTest("requires Zig 0.17.0")
        parent = ROOT / ".zig-cache"
        parent.mkdir(exist_ok=True)
        with (
            tempfile.TemporaryDirectory(dir=parent) as tmp,
            mock.patch.object(gc, "idle", return_value=True),
            mock.patch.dict(os.environ, {"ANTFLY_ZIG_CACHE_GC": "1"}),
        ):
            root = Path(tmp)
            self.install_recorder(root)
            cache = root / ".zig-cache"
            os.environ["ZIG_LOCAL_CACHE_DIR"] = str(cache)
            # Only the library has generated inputs. The executable must
            # inherit the profile via its link, without inheriting the digest.
            (root / "build.zig").write_text("""
const std = @import("std");
pub fn build(b: *std.Build) void {
    defer @import("build_support/antfly/cache_records.zig").add(b);
    const lib = b.addLibrary(.{.name = "demo", .root_module = b.createModule(.{
        .root_source_file = b.path("lib.zig"), .target = b.graph.host,
    })});
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(@embedFile("input.zig"), &digest, .{});
    const options = b.addOptions();
    options.addOption([32]u8, "parser_digest", digest);
    options.addOption(bool, "profile", b.option(bool, "profile", "profile library") orelse false);
    lib.root_module.addOptions("settings", options);
    const exe = b.addExecutable(.{.name = "probe", .root_module = b.createModule(.{
        .root_source_file = b.path("main.zig"), .target = b.graph.host,
    })});
    exe.root_module.linkLibrary(lib);
    b.installArtifact(exe);
    const filter = b.option([]const u8, "test-filter", "unrelated test only");
    const tests = b.addTest(.{ .root_module = exe.root_module, .filters = if (filter) |f| &.{f} else &.{} });
    b.step("unit", "unit tests").dependOn(&tests.step);
}
""")
            (root / "lib.zig").write_text(
                'const opts = @import("settings"); export fn probe() u32 { '
                "return @as(u32, opts.parser_digest[0]) + @as(u32, if (opts.profile) 256 else 0); }"
            )
            (root / "main.zig").write_text(
                'extern fn probe() u32; pub fn main() void { @import("std").debug.print("{d}", .{probe()}); }'
            )

            def build():
                return subprocess.call(
                    [zig, "build", "-Drecord-compiler-outputs", *flags], cwd=root
                )

            def artifacts():
                return {
                    p: p.stat().st_mtime_ns
                    for name in ("probe", "libdemo.a")
                    for p in cache.glob("o/*/" + name)
                }

            previous = {}
            for revision, flags in [
                (1, []),
                (1, ["-Dprofile"]),
                (1, ["-j2"]),
                (2, ["-Dtest-filter=beta"]),
                (3, ["-Dtest-filter=gamma"]),
                (3, ["-Dprofile=true"]),
            ]:
                source = f"pub const revision = {revision};".encode()
                (root / "input.zig").write_bytes(source)
                self.assertEqual(gc.run(zig, build, cache=cache), 0)
                profiled = any(arg.startswith("-Dprofile") for arg in flags)
                expected = hashlib.sha256(source).digest()[0] + 256 * profiled
                self.assertEqual(
                    subprocess.check_output(
                        [root / "zig-out/bin/probe"], stderr=subprocess.STDOUT
                    ),
                    str(expected).encode(),
                )
                current = artifacts()
                if revision == 1 and previous:
                    self.assertLessEqual(previous.items(), current.items())
                if revision > 1:
                    # Replace exactly one library/executable pair per edit.
                    self.assertEqual(len(previous.items() & current.items()), 2)
                self.assertEqual(len(current), 4 if previous else 2)
                previous = current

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
            self.install_recorder(root)
            (root / "build.zig").write_text("""
const std = @import("std");
pub fn build(b: *std.Build) void {
    defer @import("build_support/antfly/cache_records.zig").add(b);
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
            args = [
                "build",
                "-Drecord-compiler-outputs",
                "--cache-dir",
                "private-cache",
            ]
            cache = root / "private-cache"

            def build():
                return subprocess.call(
                    [zig, *args, *jobs],
                    cwd=root,
                    stderr=subprocess.DEVNULL if value == 4 else None,
                )

            last = {}
            previous = None
            main = root / "main.zig"
            working = main.read_text()
            for value in (1, 2, 3, 3, 4, 5, 1):
                jobs = {2: ["-j2"], 3: ["-j3"]}.get(value, [])
                if value == 4:
                    main.write_text("compile error")
                elif value == 5:
                    main.write_text(working)
                if value != previous:
                    (root / "lib.zig").write_text(
                        f"export fn probe() u32 {{ return {value}; }}"
                    )
                result = gc.run(zig, build, cache=cache)
                if value == 4:
                    self.assertNotEqual(result, 0)
                    self.assertEqual(len(list(cache.glob("o/*/libdemo.a"))), 2)
                    self.assertTrue(list(cache.glob("antfly-observed-*")))
                    continue
                self.assertEqual(result, 0)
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
