from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.memory_recall_result_items_item_citations_item import MemoryRecallResultItemsItemCitationsItem
    from ..models.memory_recall_result_items_item_evidence_metadata_item import (
        MemoryRecallResultItemsItemEvidenceMetadataItem,
    )
    from ..models.memory_recall_result_items_item_memory import MemoryRecallResultItemsItemMemory


T = TypeVar("T", bound="MemoryRecallResultItemsItem")


@_attrs_define
class MemoryRecallResultItemsItem:
    """
    Attributes:
        memory (MemoryRecallResultItemsItemMemory):
        score (float):
        historical (bool):
        citations (list[MemoryRecallResultItemsItemCitationsItem]):
        evidence_metadata (list[MemoryRecallResultItemsItemEvidenceMetadataItem] | Unset):
    """

    memory: MemoryRecallResultItemsItemMemory
    score: float
    historical: bool
    citations: list[MemoryRecallResultItemsItemCitationsItem]
    evidence_metadata: list[MemoryRecallResultItemsItemEvidenceMetadataItem] | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        memory = self.memory.to_dict()

        score = self.score

        historical = self.historical

        citations = []
        for citations_item_data in self.citations:
            citations_item = citations_item_data.to_dict()
            citations.append(citations_item)

        evidence_metadata: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.evidence_metadata, Unset):
            evidence_metadata = []
            for evidence_metadata_item_data in self.evidence_metadata:
                evidence_metadata_item = evidence_metadata_item_data.to_dict()
                evidence_metadata.append(evidence_metadata_item)

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "memory": memory,
                "score": score,
                "historical": historical,
                "citations": citations,
            }
        )
        if evidence_metadata is not UNSET:
            field_dict["evidence_metadata"] = evidence_metadata

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.memory_recall_result_items_item_citations_item import MemoryRecallResultItemsItemCitationsItem
        from ..models.memory_recall_result_items_item_evidence_metadata_item import (
            MemoryRecallResultItemsItemEvidenceMetadataItem,
        )
        from ..models.memory_recall_result_items_item_memory import MemoryRecallResultItemsItemMemory

        d = dict(src_dict)
        memory = MemoryRecallResultItemsItemMemory.from_dict(d.pop("memory"))

        score = d.pop("score")

        historical = d.pop("historical")

        citations = []
        _citations = d.pop("citations")
        for citations_item_data in _citations:
            citations_item = MemoryRecallResultItemsItemCitationsItem.from_dict(citations_item_data)

            citations.append(citations_item)

        _evidence_metadata = d.pop("evidence_metadata", UNSET)
        evidence_metadata: list[MemoryRecallResultItemsItemEvidenceMetadataItem] | Unset = UNSET
        if _evidence_metadata is not UNSET:
            evidence_metadata = []
            for evidence_metadata_item_data in _evidence_metadata:
                evidence_metadata_item = MemoryRecallResultItemsItemEvidenceMetadataItem.from_dict(
                    evidence_metadata_item_data
                )

                evidence_metadata.append(evidence_metadata_item)

        memory_recall_result_items_item = cls(
            memory=memory,
            score=score,
            historical=historical,
            citations=citations,
            evidence_metadata=evidence_metadata,
        )

        return memory_recall_result_items_item
