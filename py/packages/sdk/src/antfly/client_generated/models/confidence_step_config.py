from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

T = TypeVar("T", bound="ConfidenceStepConfig")


@_attrs_define
class ConfidenceStepConfig:
    """Configuration for confidence assessment. Evaluates answer quality and
    resource relevance. Can use a model calibrated for scoring tasks.

    """

    def to_dict(self) -> dict[str, Any]:

        field_dict: dict[str, Any] = {}

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        confidence_step_config = cls()

        return confidence_step_config
