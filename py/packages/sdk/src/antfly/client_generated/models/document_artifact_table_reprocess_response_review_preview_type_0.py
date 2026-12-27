from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

T = TypeVar("T", bound="DocumentArtifactTableReprocessResponseReviewPreviewType0")


@_attrs_define
class DocumentArtifactTableReprocessResponseReviewPreviewType0:
    """
    Attributes:
        documents (int | Unset):
        pages (int | Unset): Upper bound on page rereads for this pass, excluding transport retries.
        reused_ocr_pages (int | Unset):
        unknown_documents (int | Unset):
    """

    documents: int | Unset = UNSET
    pages: int | Unset = UNSET
    reused_ocr_pages: int | Unset = UNSET
    unknown_documents: int | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        documents = self.documents

        pages = self.pages

        reused_ocr_pages = self.reused_ocr_pages

        unknown_documents = self.unknown_documents

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if documents is not UNSET:
            field_dict["documents"] = documents
        if pages is not UNSET:
            field_dict["pages"] = pages
        if reused_ocr_pages is not UNSET:
            field_dict["reused_ocr_pages"] = reused_ocr_pages
        if unknown_documents is not UNSET:
            field_dict["unknown_documents"] = unknown_documents

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        documents = d.pop("documents", UNSET)

        pages = d.pop("pages", UNSET)

        reused_ocr_pages = d.pop("reused_ocr_pages", UNSET)

        unknown_documents = d.pop("unknown_documents", UNSET)

        document_artifact_table_reprocess_response_review_preview_type_0 = cls(
            documents=documents,
            pages=pages,
            reused_ocr_pages=reused_ocr_pages,
            unknown_documents=unknown_documents,
        )

        document_artifact_table_reprocess_response_review_preview_type_0.additional_properties = d
        return document_artifact_table_reprocess_response_review_preview_type_0

    @property
    def additional_keys(self) -> list[str]:
        return list(self.additional_properties.keys())

    def __getitem__(self, key: str) -> Any:
        return self.additional_properties[key]

    def __setitem__(self, key: str, value: Any) -> None:
        self.additional_properties[key] = value

    def __delitem__(self, key: str) -> None:
        del self.additional_properties[key]

    def __contains__(self, key: str) -> bool:
        return key in self.additional_properties
