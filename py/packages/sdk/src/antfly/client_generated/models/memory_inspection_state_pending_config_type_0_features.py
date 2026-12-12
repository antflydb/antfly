from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

from ..models.memory_inspection_state_pending_config_type_0_features_reconciliation import (
    MemoryInspectionStatePendingConfigType0FeaturesReconciliation,
)
from ..types import UNSET, Unset

T = TypeVar("T", bound="MemoryInspectionStatePendingConfigType0Features")


@_attrs_define
class MemoryInspectionStatePendingConfigType0Features:
    """
    Attributes:
        lineage (bool | Unset):  Default: False.
        semantic_recall (bool | Unset):  Default: False.
        entity_extraction (bool | Unset):  Default: False.
        assertion_distillation (bool | Unset):  Default: False.
        summaries (bool | Unset):  Default: False.
        reconciliation (MemoryInspectionStatePendingConfigType0FeaturesReconciliation | Unset):  Default:
            MemoryInspectionStatePendingConfigType0FeaturesReconciliation.EXPLICIT.
        prefer_authority (bool | Unset):  Default: False.
    """

    lineage: bool | Unset = False
    semantic_recall: bool | Unset = False
    entity_extraction: bool | Unset = False
    assertion_distillation: bool | Unset = False
    summaries: bool | Unset = False
    reconciliation: MemoryInspectionStatePendingConfigType0FeaturesReconciliation | Unset = (
        MemoryInspectionStatePendingConfigType0FeaturesReconciliation.EXPLICIT
    )
    prefer_authority: bool | Unset = False

    def to_dict(self) -> dict[str, Any]:
        lineage = self.lineage

        semantic_recall = self.semantic_recall

        entity_extraction = self.entity_extraction

        assertion_distillation = self.assertion_distillation

        summaries = self.summaries

        reconciliation: str | Unset = UNSET
        if not isinstance(self.reconciliation, Unset):
            reconciliation = self.reconciliation.value

        prefer_authority = self.prefer_authority

        field_dict: dict[str, Any] = {}

        field_dict.update({})
        if lineage is not UNSET:
            field_dict["lineage"] = lineage
        if semantic_recall is not UNSET:
            field_dict["semantic_recall"] = semantic_recall
        if entity_extraction is not UNSET:
            field_dict["entity_extraction"] = entity_extraction
        if assertion_distillation is not UNSET:
            field_dict["assertion_distillation"] = assertion_distillation
        if summaries is not UNSET:
            field_dict["summaries"] = summaries
        if reconciliation is not UNSET:
            field_dict["reconciliation"] = reconciliation
        if prefer_authority is not UNSET:
            field_dict["prefer_authority"] = prefer_authority

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        lineage = d.pop("lineage", UNSET)

        semantic_recall = d.pop("semantic_recall", UNSET)

        entity_extraction = d.pop("entity_extraction", UNSET)

        assertion_distillation = d.pop("assertion_distillation", UNSET)

        summaries = d.pop("summaries", UNSET)

        _reconciliation = d.pop("reconciliation", UNSET)
        reconciliation: MemoryInspectionStatePendingConfigType0FeaturesReconciliation | Unset
        if isinstance(_reconciliation, Unset):
            reconciliation = UNSET
        else:
            reconciliation = MemoryInspectionStatePendingConfigType0FeaturesReconciliation(_reconciliation)

        prefer_authority = d.pop("prefer_authority", UNSET)

        memory_inspection_state_pending_config_type_0_features = cls(
            lineage=lineage,
            semantic_recall=semantic_recall,
            entity_extraction=entity_extraction,
            assertion_distillation=assertion_distillation,
            summaries=summaries,
            reconciliation=reconciliation,
            prefer_authority=prefer_authority,
        )

        return memory_inspection_state_pending_config_type_0_features
