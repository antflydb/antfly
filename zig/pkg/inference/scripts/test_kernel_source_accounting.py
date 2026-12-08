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

import importlib.util
from pathlib import Path
import unittest
from unittest import mock
import tempfile
from types import SimpleNamespace

spec = importlib.util.spec_from_file_location(
    "kernel_source_accounting", Path(__file__).with_name("kernel_source_accounting.py")
)
accounting = importlib.util.module_from_spec(spec)
spec.loader.exec_module(accounting)


class SourceAccountingTest(unittest.TestCase):
    def test_binary_fixture_changes_do_not_earn_source_or_device_image_credit(self):
        fixture = "zig/pkg/inference/src/testdata/pixels.bin"
        video = "zig/pkg/inference/src/testdata/video/input.mp4"
        source = "zig/lib/tile/src/native_math.zig"
        original_fixture = b"\x80\x00\xff"
        video_bytes = b"valid UTF-8 is still a binary fixture"
        source_bytes = b"pub fn retained() void {}\n"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name, data in ((video, video_bytes), (source, source_bytes)):
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(data)

            def original(args, **kwargs):
                return SimpleNamespace(
                    stdout=original_fixture if args[-1].endswith(":" + fixture) else b""
                )

            with (
                mock.patch.object(
                    accounting.subprocess,
                    "check_output",
                    side_effect=[
                        "0" * 40,
                        "\n".join((fixture, video, source)),
                        "",
                        "1" * 40,
                    ],
                ),
                mock.patch.object(accounting.subprocess, "run", side_effect=original),
            ):
                receipt = accounting.account(root, "baseline")
        self.assertEqual(
            receipt["authored_production"]["bytes_removed"], -len(source_bytes)
        )
        self.assertEqual(receipt["images_bytes_removed"], 0)
        self.assertEqual(
            receipt["binary_asset_bytes_removed"],
            len(original_fixture) - len(video_bytes),
        )
        self.assertEqual(
            sum(row["bytes_removed"] for row in receipt["groups"].values()),
            -len(source_bytes),
        )

    def test_shared_test_helpers_do_not_count_as_production_source(self):
        helper = "zig/pkg/inference/src/ops/testing/reference.zig"
        production = "zig/lib/tile/src/native_math.zig"
        before = b"pub fn baseline() void {}\n"
        after = "pub fn replacement() void {}\npub fn extra() void {}\n"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in (helper, production):
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(after)
            with (
                mock.patch.object(
                    accounting.subprocess,
                    "check_output",
                    side_effect=[
                        "0" * 40,
                        helper + "\n" + production + "\n",
                        "",
                        "1" * 40,
                    ],
                ),
                mock.patch.object(
                    accounting.subprocess,
                    "run",
                    return_value=SimpleNamespace(stdout=before),
                ),
            ):
                receipt = accounting.account(root, "baseline")
        expected_bytes = len(before) - len(after.encode())
        self.assertEqual(
            receipt["authored_production"]["bytes_removed"], expected_bytes
        )
        self.assertEqual(
            receipt["groups"]["tests_and_benchmark_tooling"]["bytes_removed"],
            expected_bytes,
        )
        self.assertEqual(
            sum(row["bytes_removed"] for row in receipt["groups"].values()),
            2 * expected_bytes,
        )

    def test_native_metal_owners_and_runtime_qualification_have_distinct_budgets(self):
        owners = [
            "zig/pkg/inference/src/graph/templates/native.metal",
            "zig/pkg/inference/src/backends/metal_gdn_source.h",
        ]
        tool = "zig/pkg/inference/src/quant_kernel_metal_runtime_check.zig"
        payload = "one native owner\n"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in (*owners, tool):
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(payload)
            with (
                mock.patch.object(
                    accounting.subprocess,
                    "check_output",
                    side_effect=[
                        "0" * 40,
                        "\n".join([*owners, tool]) + "\n",
                        "",
                        "1" * 40,
                    ],
                ),
                mock.patch.object(
                    accounting.subprocess,
                    "run",
                    return_value=SimpleNamespace(stdout=b""),
                ),
            ):
                receipt = accounting.account(root, "baseline")
        self.assertEqual(
            receipt["authored_production"]["bytes_removed"], -2 * len(payload)
        )
        self.assertEqual(
            receipt["groups"]["authored_metal_shader"]["bytes_removed"],
            -2 * len(payload),
        )
        self.assertEqual(
            receipt["groups"]["tests_and_benchmark_tooling"]["bytes_removed"],
            -len(payload),
        )

    def test_portable_gpu_owner_and_authoring_guidance_have_distinct_budgets(self):
        owner = "zig/pkg/inference/src/ops/gpu/depthwise_program.h"
        guide = "zig/pkg/inference/src/ops/AGENTS.md"
        payload = "maintained text\n"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in (owner, guide):
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(payload)
            with (
                mock.patch.object(
                    accounting.subprocess,
                    "check_output",
                    side_effect=["0" * 40, owner + "\n" + guide + "\n", "", "1" * 40],
                ),
                mock.patch.object(
                    accounting.subprocess,
                    "run",
                    return_value=SimpleNamespace(stdout=b""),
                ),
            ):
                receipt = accounting.account(root, "baseline")
        self.assertEqual(receipt["authored_production"]["bytes_removed"], -len(payload))
        self.assertEqual(
            receipt["groups"]["authored_shared_gpu_device"]["bytes_removed"],
            -len(payload),
        )
        self.assertEqual(
            receipt["groups"]["documentation"]["bytes_removed"], -len(payload)
        )

    def test_private_shader_goldens_are_not_production_savings(self):
        source = r"""const golden = SourceFragment{
    .name = "test-only",
    .source =
    \\void golden() { /* embedded braces */ }
    ,
};
const shared = SourceFragment{ .name = "production", .source = "{}" };
fn runtime() void { _ = shared.source; }
test "goldens" {
    _ = golden.source;
    _ = shared.source;
}
"""
        production, tests, _ = accounting.split_zig_tests(source)
        authored, fixtures, names = accounting.split_test_source_fragments(
            production, tests
        )
        self.assertEqual(names, ["golden"])
        self.assertNotIn("const golden", authored)
        self.assertIn("const shared", authored)
        self.assertIn("const golden", fixtures)
        self.assertEqual(len(authored) + len(fixtures), len(production))

    def test_zig_test_ownership_ignores_literals_comments_and_nested_braces(self):
        production = """/*
/* nested comment */
test "comment only" { ignored }
*/
const text = "test \\"fake\\" { }";
const multiline =
    \\\\test "inside literal" { }
;
"""
        block = """test "real test" {
    const close = '}';
    const text = "}";
    // }
    if (true) { _ = close; }
}
"""
        after = "pub fn retained() void {}\n"
        authored, tests, count = accounting.split_zig_tests(production + block + after)
        self.assertEqual(authored, production + after)
        self.assertEqual(tests, block)
        self.assertEqual(count, 1)
        self.assertEqual(len(authored) + len(tests), len(production + block + after))

    def test_metal_pre_rename_spellings_are_device_source(self):
        # Comparisons against revisions before the antfly rename must charge
        # termite_metal_* factories and TERMITE_MSL_* owners the same way.
        owner = '#define TERMITE_MSL_PHASE \\\n    "first\\n"\n'
        function = 'static NSString *termite_metal_shader_source(void) {\n    return @"x" TERMITE_MSL_PHASE;\n}'
        source = "host\n" + owner + "middle\n" + function + "\ntail\n"
        device, host = accounting.shader(source)
        self.assertEqual(device, owner + function)
        self.assertEqual(host, "host\nmiddle\n\ntail\n")

    def test_metal_fragment_owners_are_device_source_and_conserve_all_bytes(self):
        owner = '// Native phase contract.\n#define ANTFLY_MSL_PHASE \\\n    "first\\n" \\\n    "second\\n"\n'
        function = 'static NSString *antfly_metal_shader_source(void) {\n    return @"prefix\\n" ANTFLY_MSL_PHASE;\n}'
        prefix, middle, suffix = "host before\n", "\nhost middle\n", "\nhost after\n"
        source = prefix + owner + middle + function + suffix
        device, host = accounting.shader(source)
        self.assertEqual(device, owner + function)
        self.assertEqual(host, prefix + middle + suffix)
        self.assertEqual(len(device) + len(host), len(source))

    def test_all_shader_factories_are_device_source_and_keep_host_separate(self):
        programs = [
            "static NSString *antfly_metal_"
            + name
            + '_source(void) {\n    return @"kernel void f() { }\\n";\n}'
            for name in [
                "shader",
                "lightonocr3_tensor",
                "lightonocr3_recurrent",
                "deberta_training_attention_v1",
            ]
        ]
        host = 'static NSString *antfly_metal_device_name(void) { return @"host"; }\n'
        source = host + "\n".join(programs) + "\n"
        device, remainder = accounting.shader(source)
        for program in programs:
            self.assertIn(program, device)
            self.assertNotIn(program, remainder)
        self.assertIn(host, remainder)
        self.assertEqual(len(device) + len(remainder), len(source))

    def test_secondary_metal_program_is_device_source(self):
        primary = 'static NSString *antfly_metal_shader_source(void) {\n    return @"primary";\n}'
        secondary = 'static NSString *antfly_metal_relative_attention_training_source(void) {\n    return @"training";\n}'
        source = "before\n" + primary + "\nbetween\n" + secondary + "\nafter\n"
        device, host = accounting.shader(source)
        self.assertEqual(device, primary + secondary)
        self.assertEqual(host, "before\n\nbetween\n\nafter\n")
        self.assertEqual(len(device) + len(host), len(source))

    def test_generated_region_keeps_both_boundary_markers(self):
        generated = "// quant-kernel-codegen:begin fixture\nbody\n// quant-kernel-codegen:end fixture\n"
        authored, emitted = accounting.managed("before\n" + generated + "after\n")
        self.assertEqual(authored, "before\nafter\n")
        self.assertEqual(emitted, generated)

    def test_tile_regions_and_same_owner_nesting_conserve_bytes(self):
        region = (
            "// tile-codegen:begin family\n"
            "// tile-codegen:begin specialization\nbody\n"
            "// tile-codegen:end specialization\n"
            "// tile-codegen:end family\n"
        )
        authored, generated = accounting.managed("before\n" + region + "after\n")
        self.assertEqual(authored, "before\nafter\n")
        self.assertEqual(generated, region)

    def test_generated_regions_reject_overlapping_owners_and_broken_markers(self):
        for source in (
            "// tile-codegen:begin a\n// quant-kernel-codegen:begin b\n",
            "// tile-codegen:end a\n",
            "// tile-codegen:begin a\n",
            "// tile-codegen:begin a\n// quant-kernel-codegen:end a\n",
        ):
            with self.subTest(source=source), self.assertRaises(ValueError):
                accounting.managed(source)

    def test_tile_owners_are_charged_as_production(self):
        name = "zig/pkg/inference/src/tile/families/native/row.zig"
        guide = "zig/pkg/inference/src/tile/README.md"
        payload = 'pub const program = "native source";\n'
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / name
            path.parent.mkdir(parents=True)
            path.write_text(payload)
            (root / guide).write_text(payload)
            with (
                mock.patch.object(
                    accounting.subprocess,
                    "check_output",
                    side_effect=["0" * 40, name + "\n" + guide + "\n", "", "1" * 40],
                ),
                mock.patch.object(
                    accounting.subprocess,
                    "run",
                    return_value=SimpleNamespace(stdout=b""),
                ),
            ):
                receipt = accounting.account(root, "baseline")
        self.assertEqual(receipt["authored_production"]["bytes_removed"], -len(payload))
        self.assertEqual(
            receipt["groups"]["authored_tile_program_owners"]["bytes_removed"],
            -len(payload),
        )
        self.assertEqual(
            receipt["groups"]["documentation"]["bytes_removed"], -len(payload)
        )


if __name__ == "__main__":
    unittest.main()
