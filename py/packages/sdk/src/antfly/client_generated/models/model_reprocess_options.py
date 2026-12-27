from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

from ..models.model_reprocess_options_reasons_item import ModelReprocessOptionsReasonsItem
from ..models.model_reprocess_options_selection import ModelReprocessOptionsSelection
from ..types import UNSET, Unset

T = TypeVar("T", bound="ModelReprocessOptions")


@_attrs_define
class ModelReprocessOptions:
    """
    Attributes:
        selection (ModelReprocessOptionsSelection | Unset): One-time work. previous_model requires attributable evidence
            for the outgoing model. Unknown attribution never implies a match. needs_review requires a PDF review queue.
            Default: ModelReprocessOptionsSelection.NONE.
        reasons (list[ModelReprocessOptionsReasonsItem] | Unset): Match any of these reasons. Valid only with
            needs_review.
        limit (int | Unset): Maximum source records per shard per advance. Default: 100.
    """

    selection: ModelReprocessOptionsSelection | Unset = ModelReprocessOptionsSelection.NONE
    reasons: list[ModelReprocessOptionsReasonsItem] | Unset = UNSET
    limit: int | Unset = 100

    def to_dict(self) -> dict[str, Any]:
        selection: str | Unset = UNSET
        if not isinstance(self.selection, Unset):
            selection = self.selection.value

        reasons: list[str] | Unset = UNSET
        if not isinstance(self.reasons, Unset):
            reasons = []
            for reasons_item_data in self.reasons:
                reasons_item = reasons_item_data.value
                reasons.append(reasons_item)

        limit = self.limit

        field_dict: dict[str, Any] = {}

        field_dict.update({})
        if selection is not UNSET:
            field_dict["selection"] = selection
        if reasons is not UNSET:
            field_dict["reasons"] = reasons
        if limit is not UNSET:
            field_dict["limit"] = limit

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        _selection = d.pop("selection", UNSET)
        selection: ModelReprocessOptionsSelection | Unset
        if isinstance(_selection, Unset):
            selection = UNSET
        else:
            selection = ModelReprocessOptionsSelection(_selection)

        _reasons = d.pop("reasons", UNSET)
        reasons: list[ModelReprocessOptionsReasonsItem] | Unset = UNSET
        if _reasons is not UNSET:
            reasons = []
            for reasons_item_data in _reasons:
                reasons_item = ModelReprocessOptionsReasonsItem(reasons_item_data)

                reasons.append(reasons_item)

        limit = d.pop("limit", UNSET)

        model_reprocess_options = cls(
            selection=selection,
            reasons=reasons,
            limit=limit,
        )

        return model_reprocess_options
