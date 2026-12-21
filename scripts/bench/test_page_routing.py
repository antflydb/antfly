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

import pytest
from page_routing import Block, Detection, detect, parse_grounding, route_page


class Image:
    mode = "RGB"
    size = (200, 100)
    width, height = size

    def getextrema(self):
        return [(0, 255)] * 3

    def tobytes(self):
        return b"pixels"

    def save(self, out, format):
        out.write(b"png")

    def crop(self, box):
        self.crop_box = box
        return self

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass


class Client:
    def __init__(self, *outputs):
        self.outputs = iter(outputs)
        self.calls = []

    def read(self, body):
        self.calls.append(body)
        self.data = next(self.outputs)
        return self

    def to_dict(self):
        if isinstance(self.data, list):
            return {"data": self.data}
        return {"data": [{"index": 0, "text": self.data, "status": "complete"}]}

    def batch(self, table, inserts):
        return inserts


class Detector:
    model = "test"

    def __call__(self, image):
        return [Detection((100, 50, 180, 90), 0.95)]


mixed = "![text](0,0,400,200) Hello\n![image](0,300,1000,800) A car\n![chart](0,800,500,999) <table></table>"


def test_one_pass_separate_evidence_and_source_scoped_publication():
    c = Client(mixed)
    page = route_page(Image(), c, "small", recovery="large")
    assert len(c.calls) == 1 and c.calls[0]["prompt"] == "grounding"
    doc = page.document()
    assert (doc["literal"], doc["descriptions"], doc["charts"]) == (
        "Hello",
        ["A car"],
        ["<table></table>"],
    )
    rows = page.publish(c, "candidate", source_sha256="0" * 64, page_number=1)
    assert rows == page.publish(c, "candidate", source_sha256="0" * 64, page_number=1)
    assert (
        rows.keys()
        != page.publish(c, "candidate", source_sha256="0" * 64, page_number=2).keys()
    )


def test_detect_batch_restores_input_order_and_checks_coordinates():
    row = {
        "index": 1,
        "text": "",
        "regions": [
            {
                "bbox": [2, 3, 10, 20],
                "coordinate_space": "image_pixels_top_left",
                "text": "",
                "confidence": 0.8,
            }
        ],
    }
    c = Client([row, {"index": 0, "text": ""}])
    assert detect(c, "det", [Image(), Image()]) == [
        (),
        (Detection((2, 3, 10, 20), 0.8),),
    ]
    assert c.calls[0]["prompt"] == "detect"
    with pytest.raises(ValueError):
        detect(Client([row]), "det", [Image()])


def test_regional_recovery_preserves_other_origins():
    c = Client(mixed, "![text](0,0,1000,1000) Exit\n![image](0,0,990,990) Ignore")
    image = Image()
    page = route_page(image, c, "small", recovery="large", detector=Detector())
    assert page.calls == ("small", "large") and not page.issues
    assert page.blocks[-1].box == image.crop_box == (68, 18, 200, 100)
    assert page.document()["literal"] == "Hello\nExit"
    assert page.document()["descriptions"] == ["A car"]


def test_native_conflict_blocks_publication_and_truncation_retries():
    native = Block("footer", (0, 0, 80, 20), "Trusted", "native", "pdf")
    c = Client([{"index": 0, "text": mixed, "status": "truncated"}], mixed)
    page = route_page(Image(), c, "small", recovery="large", native=[native])
    assert page.calls == ("small", "large") and "native_conflict" in page.issues
    assert page.document()["literal"] == "Trusted"
    with pytest.raises(ValueError, match="review"):
        page.publish(c, "candidate", source_sha256="0" * 64, page_number=1)


def test_verified_skip_forced_read_and_uncertain_detector():
    native = Block("text", (0, 0, 80, 20), "Hello", "native", "pdf")
    c = Client(mixed, mixed)
    assert (
        route_page(Image(), c, "small", native=[native], native_complete=True).route
        == "native"
    )
    image = Image()
    image.getextrema = lambda: [(255, 255)] * 3
    assert route_page(image, c, "small").route == "blank"
    assert route_page(image, c, "small", force=True).calls == ("small",)
    d = Detector()
    assert route_page(Image(), c, "small", detector=d, max_regions=0).issues


@pytest.mark.parametrize(
    "raw",
    ["![foo](0,0,1,1) nope", "![image](0,0,1001,1) no", "plain", "![text](1,1,1,1) hi"],
)
def test_fail_closed(raw):
    with pytest.raises(ValueError):
        parse_grounding(raw, "small", (0, 0, 100, 100))


def test_expanded_detector_footer_does_not_trigger_spurious_recovery():
    c = Client("![footer](520,580,870,830) A0001")
    page = route_page(Image(), c, "small", recovery="large", detector=Detector())
    assert page.calls == ("small",) and not page.issues


def test_truncated_crop_holds_publication_and_keeps_primary():
    from antfly.exceptions import InferenceAPIError

    class Truncated(Client):
        def read(self, body):
            if body["model"] == "large":
                raise InferenceAPIError(400, "OUTPUT_TRUNCATED", "limit")
            return super().read(body)

    result = route_page(
        Image(), Truncated(mixed), "small", recovery="large", detector=Detector()
    )
    assert result.document()["literal"] == "Hello"
    assert "region_unresolved" in result.issues
    assert result.calls == ("small", "large")


def test_cancellation_prevents_recovery():
    c = Client(mixed)

    def stop():
        if c.calls:
            raise InterruptedError

    with pytest.raises(InterruptedError):
        route_page(
            Image(), c, "small", recovery="large", detector=Detector(), check=stop
        )
    assert len(c.calls) == 1
