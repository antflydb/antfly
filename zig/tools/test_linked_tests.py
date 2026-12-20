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

"""Compile/link and runner contracts for independently compiled consumer tests."""

import platform
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

import importlib.util

_SPEC = importlib.util.spec_from_file_location(
    "test_runtime_cache", Path(__file__).with_name("test_runtime_cache.py")
)
assert _SPEC and _SPEC.loader
_cache = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_cache)
ZIG_ROOT = _cache.ZIG_ROOT
link_children = _cache.link_children


class LinkedTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="antfly-linked-tests-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.build_dir = self.root / "zig"
        link_children(ZIG_ROOT, self.build_dir)
        (self.build_dir / "build.zig").unlink()
        shutil.copyfile(
            ZIG_ROOT / "tools/fixtures/linked_tests.zig", self.build_dir / "build.zig"
        )
        self.write("consumer.c", "int fixtureCValue(void) { return 7; }\n")
        self.write("contract.zig", "pub const minimum: u32 = 42;\n")
        self.write(
            "provider.zig",
            'const c = @import("contract.zig");\nexport fn fixtureValue() u32 { return c.minimum; }\n',
        )
        self.write(
            "consumer.zig",
            """const std = @import("std");
const contract = @import("contract.zig");
extern fn fixtureValue() u32;
extern fn fixtureCValue() c_int;
test "fixture consumer" {
    try std.testing.expectEqual(@as(c_int, 7), fixtureCValue());
    const value = fixtureValue();
    try std.testing.expect(value >= contract.minimum);
    std.debug.print("provider-value={d}\\n", .{value});
}
""",
        )
        self.write("implementation.zig", 'test "fixture implementation" {}\n')

    def test_owner_filters_are_runtime_only_and_audited_across_shards(self):
        self.write("owner_a.zig", 'test "owned alpha" {}\ntest "outside scope" {}\n')
        self.write("owner_b.zig", 'test "owned beta" {}\n')
        self.build("owner", "--", "alpha")
        output = self.build("owner", "--", "beta")
        for name in ("owner-a", "owner-b"):
            self.assert_compile(output, "test", name, "cached")
        self.assertIn("owned beta...", output)
        self.assertNotIn("owned alpha...", output)
        output = self.build("owner", "--", "outside scope", succeeds=False)
        self.assertIn("test filter matched no declared tests", output)
        output = self.build("owner", "--", "missing", succeeds=False)
        self.assertIn("test filter matched no declared tests", output)
        self.build("owner", "--", "missing", "--allow-empty-test-filter")
        output = self.build("owner", "-Dduplicate-owner=true", succeeds=False)
        self.assertIn("test has multiple owners", output)

    def write(self, name, text):
        (self.build_dir / name).write_text(text)

    def build(self, *args, succeeds=True):
        result = subprocess.run(
            [
                "zig",
                "build",
                "--cache-dir",
                str(self.root / "cache"),
                "--summary",
                "all",
                "--color",
                "off",
                "-j2",
                *args,
            ],
            cwd=self.build_dir,
            text=True,
            capture_output=True,
            timeout=240,
        )
        output = result.stdout + result.stderr
        self.assertEqual(result.returncode == 0, succeeds, output)
        return output

    def assert_compile(self, output, kind, name, state):
        self.assertRegex(output, rf"compile {kind} fixture-{name} debug \S+ {state}")

    def test_strip_policy_reaches_test_objects_and_linked_providers(self):
        # Both the test object and its separately compiled provider import
        # contract.zig. Check the compiler's effective setting in each.
        for flags, expected in (
            (("-Doptimize=safe",), "true"),
            (("-Doptimize=small", "-Dstrip=false"), "false"),
        ):
            with self.subTest(flags=flags):
                self.write(
                    "contract.zig",
                    "pub const minimum: u32 = 42;\n"
                    'comptime { if (@import("builtin").strip_debug_info != '
                    + expected
                    + ') @compileError("unexpected strip profile"); }\n',
                )
                self.build("compile", *flags)

    def test_cache_and_linked_behavior(self):
        self.assertIn("provider-value=42", self.build("test"))
        output = self.build("test")
        self.assert_compile(output, "test_obj", "consumer", "cached")
        self.assert_compile(output, "lib", "provider", "cached")
        self.write(
            "provider.zig",
            'const c = @import("contract.zig");\nexport fn fixtureValue() u32 { return c.minimum + 1; }\n',
        )
        output = self.build("test")
        self.assertIn("provider-value=43", output)
        self.assert_compile(output, "test_obj", "consumer", "cached")
        self.assert_compile(output, "lib", "provider", "success")
        self.assert_compile(output, "exe", "consumer", "success")
        path = self.build_dir / "consumer.zig"
        path.write_text(path.read_text() + "\n// consumer-only edit\n")
        output = self.build("test")
        self.assert_compile(output, "test_obj", "consumer", "success")
        self.assert_compile(output, "lib", "provider", "cached")
        self.write("consumer.c", "int fixtureCValue(void) { return 2 + 5; }\n")
        output = self.build("test")
        self.assert_compile(output, "test_obj", "consumer", "cached")
        self.assert_compile(output, "exe", "consumer", "success")
        self.assert_compile(output, "lib", "provider", "cached")
        self.write("contract.zig", "pub const minimum: u32 = 43;\n")
        output = self.build("test")
        self.assertIn("provider-value=44", output)
        self.assert_compile(output, "test_obj", "consumer", "success")
        self.assert_compile(output, "lib", "provider", "success")

    @unittest.skipUnless(platform.system() == "Darwin", "native Mach-O linker")
    def test_native_link_preserves_late_provider_inputs_and_inventory(self):
        output = self.build("test", "-Dnative-link=true")
        self.assertIn("provider-value=42", output)
        self.assertIn("fixture implementation...", output)
        self.assertNotRegex(output, r"compile exe fixture-consumer debug")
        self.write(
            "provider.zig",
            'const c = @import("contract.zig");\nexport fn fixtureValue() u32 { return c.minimum + 1; }\n',
        )
        output = self.build("test", "-Dnative-link=true")
        self.assertIn("provider-value=43", output)
        self.assert_compile(output, "test_obj", "consumer", "cached")
        self.assert_compile(output, "lib", "provider", "success")
        output = self.build(
            "test", "-Dnative-link=true", "--", "missing", succeeds=False
        )
        self.assertIn("test filter matched no declared tests: missing", output)

    @unittest.skipUnless(platform.system() == "Darwin", "native Mach-O linker")
    def test_stripped_native_link_keeps_early_provider_and_tls_at_final_link(self):
        self.write(
            "provider.zig",
            """const std = @import("std");
const c = @import("contract.zig");
const VTable = struct { get: *const fn () u32 };
fn value() u32 { return c.minimum; }
threadlocal var zero: [8192]u8 align(4096) = @splat(0);
threadlocal var state: struct { tag: u32 = 42, ops: *const VTable = &.{ .get = value } } = .{};
export fn fixtureValue() u32 {
    zero[0] +%= 1;
    const result = state.ops.get() + state.tag - 42 + zero[0] - 1;
    std.debug.print("provider-tls={d}\\n", .{result});
    return result;
}
""",
        )
        options = (
            "-Dnative-link=true",
            "-Dearly-provider=true",
            "-Dstrip=true",
            "-Doptimize=ReleaseFast",
        )
        output = self.build("test", *options)
        self.assertIn("provider-tls=42", output)
        self.assertIn("provider-value=42", output)
        self.assertIn("fixture implementation...", output)
        provider = self.build_dir / "provider.zig"
        provider.write_text(
            provider.read_text().replace("return c.minimum;", "return c.minimum + 1;")
        )
        output = self.build("test", *options)
        self.assertIn("provider-tls=43", output)
        self.assertIn("provider-value=43", output)
        self.assertRegex(output, r"compile test_obj fixture-consumer \S+ \S+ cached")
        self.assertRegex(output, r"compile lib fixture-provider \S+ \S+ success")

    def test_provider_metadata_is_stable_and_final_link_has_no_zig_root(self):
        self.write(
            "provider.zig",
            'const std = @import("std");\nconst info = @import("build_info");\n'
            'export fn fixtureValue() u32 { return if (std.mem.eql(u8, info.version(), "test")) 42 else 0; }\n',
        )
        output = self.build("test", "-Dmetadata=true", "-Drelease-version=first")
        self.assertIn("provider-value=42", output)
        output = self.build("test", "-Dmetadata=true", "-Drelease-version=second")
        self.assertIn("provider-value=42", output)
        self.assert_compile(output, "test_obj", "consumer", "cached")
        self.assert_compile(output, "lib", "provider", "cached")
        self.assertNotIn("compile obj antfly-build-info debug", output)
        # A metadata-only import must never become the executable root. This
        # reproduces the Linux missing-main/TLS failure even on a Darwin host.
        if platform.system() != "Linux":
            # Linux CI performs the native link above. Other hosts inspect the
            # same Linux graph invariant without rebuilding a foreign libc.
            self.build("--help", "-Dmetadata=true", "-Dtarget=x86_64-linux-gnu")

    def test_selection_and_failure_diagnostics(self):
        output = self.build("test", "--", "consumer")
        self.assertIn("1 passed", output)
        self.assertNotIn("fixture implementation...", output)
        output = self.build("test", "--", "missing", succeeds=False)
        self.assertIn("test filter matched no declared tests: missing", output)
        self.build("test", "--", "missing", "--allow-empty-test-filter")
        output = self.build(
            "test", "--", "fixture", "--skip-test-filter", "fixture", succeeds=False
        )
        self.assertIn("test selection matched no runnable tests", output)
        self.build(
            "test",
            "--",
            "fixture",
            "--skip-test-filter",
            "fixture",
            "--allow-empty-test-filter",
        )
        path = self.build_dir / "consumer.zig"
        path.write_text(
            path.read_text().replace(
                "value >= contract.minimum", "value < contract.minimum"
            )
        )
        output = self.build("test", succeeds=False)
        self.assertIn("consumer.zig:", output)
        self.assertIn("TestUnexpectedResult", output)

    def test_foreign_link(self):
        target = (
            "x86_64-linux-musl"
            if platform.system() != "Linux" or platform.machine() != "x86_64"
            else "aarch64-linux-musl"
        )
        self.build("compile", f"-Dtarget={target}")

    def test_concurrent_execution_retains_diagnostics_and_runs_again(self):
        self.write(
            "barrier.py",
            """import pathlib, sys, time
root = pathlib.Path(__file__).parent
name = sys.argv[1]
own = root / (name + ".count")
other = root / (("second" if name == "first" else "first") + ".count")
generation = int(own.read_text()) + 1 if own.exists() else 1
temporary = own.with_suffix(".tmp")
temporary.write_text(str(generation))
temporary.replace(own)
deadline = time.monotonic() + 10
while not other.exists() or int(other.read_text()) != generation:
    if time.monotonic() >= deadline:
        raise RuntimeError("independent test runs were serialized")
    time.sleep(.01)
print("stdout-" + name)
print("diagnostic-" + name, file=sys.stderr)
""",
        )
        for generation in (1, 2):
            output = self.build("concurrency")
            for name in ("first", "second"):
                self.assertIn("diagnostic-" + name, output)
                self.assertEqual(
                    (self.build_dir / (name + ".count")).read_text(), str(generation)
                )
        captured = list((self.root / "cache").rglob("stdout"))
        self.assertTrue(any(p.read_text() == "stdout-first\n" for p in captured))
        self.assertTrue(any(p.read_text() == "stdout-second\n" for p in captured))


if __name__ == "__main__":
    unittest.main()
