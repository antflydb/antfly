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

"""Negative regression tests for ownership evidence."""

from pathlib import Path
import tempfile
import unittest
import check_owner_archive_symbols as guard


class OwnerSymbols(unittest.TestCase):
    def test_inference_profile_is_explicit_and_rejects_mixed_outputs(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            paths = {owner: root / f"lib{owner}.a" for owner in guard.ARCHIVES}
            for path in paths.values():
                path.touch()
            self.assertEqual(guard.archive_paths(root), paths)
            inference = {"antfly-inference-core", "antfly-runtime-inference"}
            for owner in inference:
                paths[owner].unlink()
            with self.assertRaisesRegex(RuntimeError, "missing required"):
                guard.archive_paths(root)
            expected = {name: p for name, p in paths.items() if name not in inference}
            self.assertEqual(guard.archive_paths(root, local_inference=False), expected)
            for owner in inference:
                with self.subTest(stale=owner):
                    paths[owner].touch()
                    with self.assertRaisesRegex(
                        RuntimeError, "unexpected local inference"
                    ):
                        guard.archive_paths(root, local_inference=False)
                    paths[owner].unlink()
            for owner, path in expected.items():
                with self.subTest(missing=owner):
                    path.unlink()
                    with self.assertRaisesRegex(RuntimeError, "missing required"):
                        guard.archive_paths(root, local_inference=False)
                    path.touch()

    def test_local_macho_definitions_still_count_without_debug_info(self):
        inventory = guard.classify(
            guard.definitions(
                "0001 t l_jpeg.decode\n0002 t l_api.lake_execution_build_impl.build\n"
                "     U _antfly_image_native_decode_v2\n"
            )
        )
        self.assertEqual(inventory["raw_media"], ["jpeg.decode"])
        self.assertEqual(
            inventory["lake_builders"], ["api.lake_execution_build_impl.build"]
        )
        self.assertEqual(inventory["endpoints"], [])

    def test_undefined_references_cannot_satisfy_ownership(self):
        parsed = guard.definitions(
            "                 U _antfly_image_native_decode_v2\n                 w missing\n000001 T _jpeg.decode\n000002 t _lake_execution_build_impl.build\n"
        )
        self.assertEqual(parsed, {"jpeg.decode", "lake_execution_build_impl.build"})

    def test_wrong_owner_rejects_codec_builder_and_endpoint(self):
        inventory = {
            guard.MEDIA: guard.classify(
                {
                    family + ".decode"
                    for family in (
                        "bmp",
                        "gif",
                        "jpeg",
                        "webp",
                        "jpeg2000",
                        "jbig2",
                        "ccitt",
                        "png",
                    )
                }
                | {"reader.Reader.init", "antfly_image_native_decode_v2"}
            ),
            guard.LAKE: guard.classify({"lake_execution_build_impl.build"}),
        }
        self.assertEqual(guard.audit(inventory, {"antfly_image_native_decode_v2"}), [])
        inventory["consumer"] = guard.classify(
            {
                "jpeg.decode",
                "lake_execution_build_impl.build",
                "antfly_image_native_decode_v2",
            }
        )
        self.assertEqual(
            len(guard.audit(inventory, {"antfly_image_native_decode_v2"})), 3
        )
        inventory["consumer"] = guard.classify({"png.encodeRgba"})
        self.assertEqual(guard.audit(inventory, {"antfly_image_native_decode_v2"}), [])

    def test_qualification_dispatch_is_forbidden_in_production(self):
        errors = guard.audit(
            {
                "consumer": guard.classify(
                    {"runtime_io_abi.dispatchSwitchForQualification"}
                )
            },
            set(),
        )
        self.assertIn(
            "consumer defines qualification-only alternate IO dispatch", errors
        )

    def test_missing_definitions_never_pass(self):
        self.assertEqual(len(guard.audit({}, {"antfly_pdf_native_open_v3"})), 4)


if __name__ == "__main__":
    unittest.main()
