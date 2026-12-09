from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define

T = TypeVar("T", bound="PdfPageReviewFragment")


@_attrs_define
class PdfPageReviewFragment:
    """
    Attributes:
        text (str): One legible line. Combined review text including separators is limited to 64 KiB.
        bbox (list[float]): Normalized left, top, right and bottom on the displayed, composited page.
    """

    text: str
    bbox: list[float]

    def to_dict(self) -> dict[str, Any]:
        text = self.text

        bbox = self.bbox

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "text": text,
                "bbox": bbox,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        text = d.pop("text")

        bbox = cast(list[float], d.pop("bbox"))

        pdf_page_review_fragment = cls(
            text=text,
            bbox=bbox,
        )

        return pdf_page_review_fragment
