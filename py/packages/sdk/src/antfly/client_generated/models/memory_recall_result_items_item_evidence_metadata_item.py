from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define

if TYPE_CHECKING:
    from ..models.memory_recall_result_items_item_evidence_metadata_item_metadata import (
        MemoryRecallResultItemsItemEvidenceMetadataItemMetadata,
    )


T = TypeVar("T", bound="MemoryRecallResultItemsItemEvidenceMetadataItem")


@_attrs_define
class MemoryRecallResultItemsItemEvidenceMetadataItem:
    """
    Attributes:
        id (str):
        metadata (MemoryRecallResultItemsItemEvidenceMetadataItemMetadata): Application metadata. String, number and
            boolean values only, up to 4096 encoded bytes per object.
    """

    id: str
    metadata: MemoryRecallResultItemsItemEvidenceMetadataItemMetadata

    def to_dict(self) -> dict[str, Any]:
        id = self.id

        metadata = self.metadata.to_dict()

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "id": id,
                "metadata": metadata,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.memory_recall_result_items_item_evidence_metadata_item_metadata import (
            MemoryRecallResultItemsItemEvidenceMetadataItemMetadata,
        )

        d = dict(src_dict)
        id = d.pop("id")

        metadata = MemoryRecallResultItemsItemEvidenceMetadataItemMetadata.from_dict(d.pop("metadata"))

        memory_recall_result_items_item_evidence_metadata_item = cls(
            id=id,
            metadata=metadata,
        )

        return memory_recall_result_items_item_evidence_metadata_item
