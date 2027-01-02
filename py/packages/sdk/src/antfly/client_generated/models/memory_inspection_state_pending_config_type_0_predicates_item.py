from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define

from ..models.memory_inspection_state_pending_config_type_0_predicates_item_cardinality import (
    MemoryInspectionStatePendingConfigType0PredicatesItemCardinality,
)
from ..models.memory_inspection_state_pending_config_type_0_predicates_item_properties_item import (
    MemoryInspectionStatePendingConfigType0PredicatesItemPropertiesItem,
)
from ..types import UNSET, Unset

T = TypeVar("T", bound="MemoryInspectionStatePendingConfigType0PredicatesItem")


@_attrs_define
class MemoryInspectionStatePendingConfigType0PredicatesItem:
    """
    Attributes:
        name (str):
        cardinality (MemoryInspectionStatePendingConfigType0PredicatesItemCardinality | Unset):  Default:
            MemoryInspectionStatePendingConfigType0PredicatesItemCardinality.MANY.
        subject_type (None | str | Unset):
        object_type (None | str | Unset):
        inverse (None | str | Unset):
        properties (list[MemoryInspectionStatePendingConfigType0PredicatesItemPropertiesItem] | Unset):
        sub_predicate_of (None | str | Unset):
    """

    name: str
    cardinality: MemoryInspectionStatePendingConfigType0PredicatesItemCardinality | Unset = (
        MemoryInspectionStatePendingConfigType0PredicatesItemCardinality.MANY
    )
    subject_type: None | str | Unset = UNSET
    object_type: None | str | Unset = UNSET
    inverse: None | str | Unset = UNSET
    properties: list[MemoryInspectionStatePendingConfigType0PredicatesItemPropertiesItem] | Unset = UNSET
    sub_predicate_of: None | str | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        name = self.name

        cardinality: str | Unset = UNSET
        if not isinstance(self.cardinality, Unset):
            cardinality = self.cardinality.value

        subject_type: None | str | Unset
        if isinstance(self.subject_type, Unset):
            subject_type = UNSET
        else:
            subject_type = self.subject_type

        object_type: None | str | Unset
        if isinstance(self.object_type, Unset):
            object_type = UNSET
        else:
            object_type = self.object_type

        inverse: None | str | Unset
        if isinstance(self.inverse, Unset):
            inverse = UNSET
        else:
            inverse = self.inverse

        properties: list[str] | Unset = UNSET
        if not isinstance(self.properties, Unset):
            properties = []
            for properties_item_data in self.properties:
                properties_item = properties_item_data.value
                properties.append(properties_item)

        sub_predicate_of: None | str | Unset
        if isinstance(self.sub_predicate_of, Unset):
            sub_predicate_of = UNSET
        else:
            sub_predicate_of = self.sub_predicate_of

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "name": name,
            }
        )
        if cardinality is not UNSET:
            field_dict["cardinality"] = cardinality
        if subject_type is not UNSET:
            field_dict["subject_type"] = subject_type
        if object_type is not UNSET:
            field_dict["object_type"] = object_type
        if inverse is not UNSET:
            field_dict["inverse"] = inverse
        if properties is not UNSET:
            field_dict["properties"] = properties
        if sub_predicate_of is not UNSET:
            field_dict["sub_predicate_of"] = sub_predicate_of

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        name = d.pop("name")

        _cardinality = d.pop("cardinality", UNSET)
        cardinality: MemoryInspectionStatePendingConfigType0PredicatesItemCardinality | Unset
        if isinstance(_cardinality, Unset):
            cardinality = UNSET
        else:
            cardinality = MemoryInspectionStatePendingConfigType0PredicatesItemCardinality(_cardinality)

        def _parse_subject_type(data: object) -> None | str | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(None | str | Unset, data)

        subject_type = _parse_subject_type(d.pop("subject_type", UNSET))

        def _parse_object_type(data: object) -> None | str | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(None | str | Unset, data)

        object_type = _parse_object_type(d.pop("object_type", UNSET))

        def _parse_inverse(data: object) -> None | str | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(None | str | Unset, data)

        inverse = _parse_inverse(d.pop("inverse", UNSET))

        _properties = d.pop("properties", UNSET)
        properties: list[MemoryInspectionStatePendingConfigType0PredicatesItemPropertiesItem] | Unset = UNSET
        if _properties is not UNSET:
            properties = []
            for properties_item_data in _properties:
                properties_item = MemoryInspectionStatePendingConfigType0PredicatesItemPropertiesItem(
                    properties_item_data
                )

                properties.append(properties_item)

        def _parse_sub_predicate_of(data: object) -> None | str | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(None | str | Unset, data)

        sub_predicate_of = _parse_sub_predicate_of(d.pop("sub_predicate_of", UNSET))

        memory_inspection_state_pending_config_type_0_predicates_item = cls(
            name=name,
            cardinality=cardinality,
            subject_type=subject_type,
            object_type=object_type,
            inverse=inverse,
            properties=properties,
            sub_predicate_of=sub_predicate_of,
        )

        return memory_inspection_state_pending_config_type_0_predicates_item
