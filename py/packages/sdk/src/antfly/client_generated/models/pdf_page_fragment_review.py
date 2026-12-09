from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define

if TYPE_CHECKING:
    from ..models.pdf_page_review_fragment import PdfPageReviewFragment


T = TypeVar("T", bound="PdfPageFragmentReview")


@_attrs_define
class PdfPageFragmentReview:
    """A partial page repair seed. Its unit contains only page_number and review. Keeps the original OCR status. Empty
    fragments withdraw previously reviewed text.

        Attributes:
            pdf_sha256 (str):
            reviewer (str):
            fragments (list[PdfPageReviewFragment]):
    """

    pdf_sha256: str
    reviewer: str
    fragments: list[PdfPageReviewFragment]

    def to_dict(self) -> dict[str, Any]:
        pdf_sha256 = self.pdf_sha256

        reviewer = self.reviewer

        fragments = []
        for fragments_item_data in self.fragments:
            fragments_item = fragments_item_data.to_dict()
            fragments.append(fragments_item)

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "pdf_sha256": pdf_sha256,
                "reviewer": reviewer,
                "fragments": fragments,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.pdf_page_review_fragment import PdfPageReviewFragment

        d = dict(src_dict)
        pdf_sha256 = d.pop("pdf_sha256")

        reviewer = d.pop("reviewer")

        fragments = []
        _fragments = d.pop("fragments")
        for fragments_item_data in _fragments:
            fragments_item = PdfPageReviewFragment.from_dict(fragments_item_data)

            fragments.append(fragments_item)

        pdf_page_fragment_review = cls(
            pdf_sha256=pdf_sha256,
            reviewer=reviewer,
            fragments=fragments,
        )

        return pdf_page_fragment_review
