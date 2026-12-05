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

import io
import unittest

from page_fixtures import FONT, pdf
from xref_fixtures import stream

try:
    from pypdf import PdfReader
except ModuleNotFoundError:
    raise unittest.SkipTest("optional tagged-order trial requires pypdf")

from tagged_order_trial import tagged_order


class TaggedBytesTest(unittest.TestCase):
    def test_verify_native_raw_bytes_for_utf8_and_binary_strings(self):
        for encoded, native_raw in [(b"c3a9", "é"), (b"e9", [233]), (b"e9", "é")]:
            with self.subTest(encoded=encoded, native_raw=native_raw):
                data = pdf(
                    [
                        b"<< /Type /Catalog /Pages 2 0 R /StructTreeRoot 6 0 R >>",
                        b"<< /Type /Pages /Count 1 /Kids [3 0 R] >>",
                        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 100 100] /StructParents 0 /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
                        FONT,
                        stream(
                            b"/P << /MCID 0 >> BDC BT /F1 12 Tf <"
                            + encoded
                            + b"> Tj ET EMC"
                        ),
                        b"<< /Type /StructTreeRoot /K 7 0 R /ParentTree << /Nums [0 [8 0 R]] >> >>",
                        b"<< /S /Document /P 6 0 R /K [8 0 R] >>",
                        b"<< /S /P /P 7 0 R /Pg 3 0 R /K 0 >>",
                    ]
                )
                reader = PdfReader(io.BytesIO(data))
                native = {
                    "text": "X",
                    "semantic_spans": [],
                    "has_unrendered_annotations": False,
                    "outline_fallback": False,
                    "diagnostics": {"actual_text_incomplete": False},
                    "runs": [
                        {
                            "text": "X",
                            "raw_text": native_raw,
                            "paint_order": 0,
                            "span": {"start": 0, "end": 1},
                            "bbox": [0, 0, 10, 12],
                        }
                    ],
                }
                candidate, status = tagged_order(reader, reader.pages[0], native)
                if encoded == b"e9" and native_raw == "é":
                    self.assertIs(candidate, native)
                else:
                    self.assertEqual(status, "accepted")
                    self.assertEqual(candidate["text"], "X\n")
