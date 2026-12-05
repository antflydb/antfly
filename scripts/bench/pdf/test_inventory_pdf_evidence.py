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

try:
    from pypdf.generic import DecodedStreamObject, DictionaryObject, NameObject
except ModuleNotFoundError:
    raise unittest.SkipTest("optional inventory requires pypdf")

from inventory_pdf_evidence import named_maps


def dictionary(**entries):
    return DictionaryObject({NameObject("/" + k): v for k, v in entries.items()})


class NamedMapsTest(unittest.TestCase):
    def test_form_resources_and_stream_bases_preserve_external_names(self):
        cmap = DecodedStreamObject()
        cmap.set_data(
            b"% /CommentOnly usecmap\n(quoted (nested) \\) /Literal usecmap) pop\n"
            b"/Wrong usecmap-suffix\n/GBK-EUC-H % intervening comment\n usecmap"
        )
        cmap[NameObject("/UseCMap")] = NameObject("/Adobe-GB1-UCS2")
        resource = dictionary(
            Font=dictionary(
                CJK=dictionary(
                    Subtype=NameObject("/Type0"),
                    Encoding=NameObject("/Identity-H"),
                    ToUnicode=cmap,
                ),
                Latin=dictionary(Encoding=NameObject("/WinAnsiEncoding")),
            )
        )
        form = dictionary(Subtype=NameObject("/Form"), Resources=resource)
        resource[NameObject("/XObject")] = dictionary(Loop=form)
        for _ in range(1100):
            form = dictionary(
                Subtype=NameObject("/Form"),
                Resources=dictionary(XObject=dictionary(F=form)),
            )
        self.assertEqual(
            named_maps(dictionary(XObject=dictionary(F=form))),
            ["/Adobe-GB1-UCS2", "/GBK-EUC-H"],
        )
