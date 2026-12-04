from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

from ..types import UNSET, Unset

T = TypeVar("T", bound="FollowupStepConfig")


@_attrs_define
class FollowupStepConfig:
    """Configuration for deterministic follow-up suggestions derived from the
    original query and the standard Antfly follow-up templates.

        Attributes:
            count (int | Unset): Number of follow-up questions to generate Default: 3.
    """

    count: int | Unset = 3

    def to_dict(self) -> dict[str, Any]:
        count = self.count

        field_dict: dict[str, Any] = {}

        field_dict.update({})
        if count is not UNSET:
            field_dict["count"] = count

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        count = d.pop("count", UNSET)

        followup_step_config = cls(
            count=count,
        )

        return followup_step_config
