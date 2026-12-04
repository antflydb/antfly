from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

from ..types import UNSET, Unset

T = TypeVar("T", bound="ExecutionPolicy")


@_attrs_define
class ExecutionPolicy:
    """Non-semantic execution policy for one producer or index maintenance operation. Updates persist separately from the
    frozen publication catalog and affect future invocations without invalidating accepted artifacts. To retry
    incomplete extraction or regenerate accepted output, explicitly use the bounded reprocess APIs. Node/provider
    ceilings still apply.

        Attributes:
            max_output_tokens_per_item (int | Unset): Invocation output-token budget for reader/generator assets and
                document-extraction OCR pages. Overrides producer max_tokens at execution only; it does not change the stored
                recipe, source fingerprint, or completed outputs. A lower value does not retroactively reject accepted output.
                Omit to use the producer budget.
            batch_items (int | Unset): Maximum items to process in one batch for this operation.
            batch_bytes (int | Unset): Approximate maximum source bytes to process in one batch for this operation.
            max_document_pages (int | Unset): Maximum PDF pages admitted for one request-atomic document operation.
            max_encoded_bytes_per_attachment (int | Unset): Maximum encoded bytes in one inline media attachment before wire
                framing or base64. Applies to future invocations. Omission keeps the 8 MiB default for rendered PDF pages and
                adds no limit to other attachments. Raw rasters, remote fetches, batch and provider limits retain their own
                budgets. Changing this setting preserves accepted artifacts.
            accept_page_reviews (bool | Unset): Enable trusted document writers to submit generation- and content-bound
                partial PDF page reviews in antfly_pdf_page_review. Reviewed text is searchable and retains incomplete OCR
                coverage. Omission disables review ingestion.
            max_ocr_recovery_regions (int | Unset): Opt in to bounded region reads after a pinned PDF reader truncates a
                page. Limits additional reader calls per affected page. Requires visible marks separable by whitespace and
                corroborating embedded text. Inconclusive recovery keeps the original page failure. Omit to disable. Changing
                this execution limit preserves published generations.
    """

    max_output_tokens_per_item: int | Unset = UNSET
    batch_items: int | Unset = UNSET
    batch_bytes: int | Unset = UNSET
    max_document_pages: int | Unset = UNSET
    max_encoded_bytes_per_attachment: int | Unset = UNSET
    accept_page_reviews: bool | Unset = UNSET
    max_ocr_recovery_regions: int | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        max_output_tokens_per_item = self.max_output_tokens_per_item

        batch_items = self.batch_items

        batch_bytes = self.batch_bytes

        max_document_pages = self.max_document_pages

        max_encoded_bytes_per_attachment = self.max_encoded_bytes_per_attachment

        accept_page_reviews = self.accept_page_reviews

        max_ocr_recovery_regions = self.max_ocr_recovery_regions

        field_dict: dict[str, Any] = {}

        field_dict.update({})
        if max_output_tokens_per_item is not UNSET:
            field_dict["max_output_tokens_per_item"] = max_output_tokens_per_item
        if batch_items is not UNSET:
            field_dict["batch_items"] = batch_items
        if batch_bytes is not UNSET:
            field_dict["batch_bytes"] = batch_bytes
        if max_document_pages is not UNSET:
            field_dict["max_document_pages"] = max_document_pages
        if max_encoded_bytes_per_attachment is not UNSET:
            field_dict["max_encoded_bytes_per_attachment"] = max_encoded_bytes_per_attachment
        if accept_page_reviews is not UNSET:
            field_dict["accept_page_reviews"] = accept_page_reviews
        if max_ocr_recovery_regions is not UNSET:
            field_dict["max_ocr_recovery_regions"] = max_ocr_recovery_regions

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        max_output_tokens_per_item = d.pop("max_output_tokens_per_item", UNSET)

        batch_items = d.pop("batch_items", UNSET)

        batch_bytes = d.pop("batch_bytes", UNSET)

        max_document_pages = d.pop("max_document_pages", UNSET)

        max_encoded_bytes_per_attachment = d.pop("max_encoded_bytes_per_attachment", UNSET)

        accept_page_reviews = d.pop("accept_page_reviews", UNSET)

        max_ocr_recovery_regions = d.pop("max_ocr_recovery_regions", UNSET)

        execution_policy = cls(
            max_output_tokens_per_item=max_output_tokens_per_item,
            batch_items=batch_items,
            batch_bytes=batch_bytes,
            max_document_pages=max_document_pages,
            max_encoded_bytes_per_attachment=max_encoded_bytes_per_attachment,
            accept_page_reviews=accept_page_reviews,
            max_ocr_recovery_regions=max_ocr_recovery_regions,
        )

        return execution_policy
