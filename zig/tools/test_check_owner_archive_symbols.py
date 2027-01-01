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
from unittest import mock

import check_owner_archive_symbols as guard


def ar_member(name, payload):
    header = f"{name:<16}{0:<12}{0:<6}{0:<6}{644:<8}{len(payload):<10}\x60\n"
    return header.encode() + payload + b"\n" * (len(payload) % 2)


def elf_section(name, *, size="00003a", flags="AX", kind="PROGBITS"):
    return f"  [ 7] {name} {kind} 0000000000000000 000040 {size} 00 {flags} 0 0 16\n"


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

    def test_archive_target_uses_gnu_and_bsd_object_members(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "owner.a"
            elf = ar_member("/0", b"\x7fELF")
            macho = ar_member("#1/8", b"owner.o\0\xcf\xfa\xed\xfe")
            path.write_bytes(
                b"!<arch>\n"
                + ar_member("/", b"index")
                + ar_member("//", b"owner.o/\n")
                + elf
            )
            self.assertEqual(guard.archive_format(path), "elf")
            path.write_bytes(
                b"!<arch>\n" + ar_member("#1/12", b"__.SYMDEF\0\0\0index") + macho
            )
            with (
                mock.patch.object(
                    guard.subprocess,
                    "check_output",
                    return_value="0001 t l_jpeg.decode\n",
                ),
                mock.patch.object(guard.subprocess, "Popen") as readelf,
            ):
                inventory = guard.archive_inventory(path)
                self.assertEqual(inventory["object_format"], "macho")
                self.assertEqual(inventory["raw_media"], ["jpeg.decode"])
                readelf.assert_not_called()
            path.write_bytes(b"!<arch>\n" + elf + macho)
            with self.assertRaisesRegex(RuntimeError, "mixed-format"):
                guard.archive_format(path)
            path.write_bytes(b"!<arch>\n" + elf[:-1])
            with self.assertRaisesRegex(RuntimeError, "truncated"):
                guard.archive_format(path)

    def test_only_named_nonempty_executable_elf_sections_are_evidence(self):
        lines = [
            elf_section(".text..Ljpeg.decode.412"),
            elf_section(".text.png.encodeRgba.22"),
            elf_section(".text..Lreader.Reader.open"),
            elf_section(".text..Lapi.lake_execution_build_impl.build.55"),
            elf_section(".text..Lruntime_io_abi.dispatchSwitchForQualification.9"),
            elf_section(".text..Lpng.decode", size="000000"),
            elf_section(".text.bmp.decode", flags="A"),
            elf_section(".text.webp.decode", flags="X"),
            elf_section(".text.gif.decode", kind="NOBITS"),
            elf_section(".rela.text.api.lake_index_publication_builders.build"),
            "File: libfoo.a(.text.jpeg2000.decode)\n",
        ]
        inventory = guard.classify(set(), guard.elf_functions(lines))
        self.assertEqual(inventory["raw_media"], ["jpeg.decode", "reader.Reader.open"])
        self.assertEqual(inventory["chunker_png"], ["png.encodeRgba"])
        self.assertEqual(
            inventory["lake_builders"], ["api.lake_execution_build_impl.build"]
        )
        errors = guard.audit({"consumer": inventory}, set())
        self.assertIn("consumer defines raw media implementations", errors)
        self.assertIn("consumer defines migrated lake builders", errors)
        self.assertIn(
            "consumer defines qualification-only alternate IO dispatch", errors
        )

    def test_stripped_elf_still_requires_defined_endpoints_and_all_owners(self):
        endpoint = "antfly_image_native_decode_v2"
        sections = guard.elf_functions(
            elf_section(f".text..L{family}.decode.41")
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
        )
        sections.update(
            guard.elf_functions(
                [elf_section(".text.render.page"), elf_section(".text." + endpoint)]
            )
        )
        inventory = {
            guard.MEDIA: guard.classify(
                guard.definitions(f"    U {endpoint}\n"), sections
            ),
            guard.LAKE: guard.classify(
                set(),
                guard.elf_functions(
                    [elf_section(".text..Lapi.lake_index_native_rows.build")]
                ),
            ),
        }
        self.assertEqual(
            guard.audit(inventory, {endpoint}),
            ["media owner missing endpoints: " + endpoint],
        )
        inventory[guard.MEDIA] = guard.classify(
            guard.definitions(f"00000000 T {endpoint}\n"), sections
        )
        self.assertEqual(guard.audit(inventory, {endpoint}), [])

    def test_missing_or_partial_elf_section_output_fails_even_for_consumers(self):
        with (
            mock.patch.object(guard, "archive_format", return_value="elf"),
            mock.patch.object(
                guard.subprocess,
                "check_output",
                return_value="0000 T antfly_runtime_cli\n",
            ),
            mock.patch.object(guard.subprocess, "Popen") as readelf,
        ):
            process = readelf.return_value.__enter__.return_value
            for status, lines in [
                (0, [elf_section(".text")]),
                (1, [elf_section(".text..Lcli.run")]),
            ]:
                process.returncode, process.stdout = status, lines
                with self.assertRaisesRegex(
                    RuntimeError, "ELF implementation sections"
                ):
                    guard.archive_inventory(Path("consumer.a"))

    def test_undefined_references_cannot_satisfy_ownership(self):
        parsed = guard.definitions(
            "                 U _antfly_image_native_decode_v2\n                 w missing\n000001 T _jpeg.decode\n000002 t _lake_execution_build_impl.build\n"
        )
        self.assertEqual(parsed, {"jpeg.decode", "lake_execution_build_impl.build"})
        self.assertEqual(
            guard.definitions(
                "0000 t .text..Lapi.lake_execution_build_impl.build\n0001 d jpeg.decode\n"
            ),
            set(),
        )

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
