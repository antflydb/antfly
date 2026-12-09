from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.extraction_response_object import ExtractionResponseObject
from ..models.extraction_schema_version import ExtractionSchemaVersion
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.extraction_model_attribution import ExtractionModelAttribution
    from ..models.extraction_object import ExtractionObject
    from ..models.extraction_response_usage import ExtractionResponseUsage


T = TypeVar("T", bound="ExtractionResponse")


@_attrs_define
class ExtractionResponse:
    """
    Attributes:
        object_ (ExtractionResponseObject):
        model (str):
        data (list[ExtractionObject]):
        model_attribution (ExtractionModelAttribution | Unset):
        schema_version (ExtractionSchemaVersion | Unset): Omission preserves the legacy extraction contract. Version 2
            opts into strict mixed-task schemas, per-input replacements and explicit offsets; the selected model/runtime
            must support every requested feature.
        usage (ExtractionResponseUsage | Unset):
    """

    object_: ExtractionResponseObject
    model: str
    data: list[ExtractionObject]
    model_attribution: ExtractionModelAttribution | Unset = _attrs_field(default=UNSET, kw_only=True)
    schema_version: ExtractionSchemaVersion | Unset = UNSET
    usage: ExtractionResponseUsage | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        object_ = self.object_.value

        model = self.model

        data = []
        for data_item_data in self.data:
            data_item = data_item_data.to_dict()
            data.append(data_item)

        model_attribution: dict[str, Any] | Unset = UNSET
        if not isinstance(self.model_attribution, Unset):
            model_attribution = self.model_attribution.to_dict()

        schema_version: int | Unset = UNSET
        if not isinstance(self.schema_version, Unset):
            schema_version = self.schema_version.value

        usage: dict[str, Any] | Unset = UNSET
        if not isinstance(self.usage, Unset):
            usage = self.usage.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "object": object_,
                "model": model,
                "data": data,
            }
        )
        if model_attribution is not UNSET:
            field_dict["model_attribution"] = model_attribution
        if schema_version is not UNSET:
            field_dict["schema_version"] = schema_version
        if usage is not UNSET:
            field_dict["usage"] = usage

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.extraction_model_attribution import ExtractionModelAttribution
        from ..models.extraction_object import ExtractionObject
        from ..models.extraction_response_usage import ExtractionResponseUsage

        d = dict(src_dict)
        object_ = ExtractionResponseObject(d.pop("object"))

        model = d.pop("model")

        data = []
        _data = d.pop("data")
        for data_item_data in _data:
            data_item = ExtractionObject.from_dict(data_item_data)

            data.append(data_item)

        _model_attribution = d.pop("model_attribution", UNSET)
        model_attribution: ExtractionModelAttribution | Unset
        if isinstance(_model_attribution, Unset):
            model_attribution = UNSET
        else:
            model_attribution = ExtractionModelAttribution.from_dict(_model_attribution)

        _schema_version = d.pop("schema_version", UNSET)
        schema_version: ExtractionSchemaVersion | Unset
        if isinstance(_schema_version, Unset):
            schema_version = UNSET
        else:
            schema_version = ExtractionSchemaVersion(_schema_version)

        _usage = d.pop("usage", UNSET)
        usage: ExtractionResponseUsage | Unset
        if isinstance(_usage, Unset):
            usage = UNSET
        else:
            usage = ExtractionResponseUsage.from_dict(_usage)

        extraction_response = cls(
            object_=object_,
            model=model,
            data=data,
            model_attribution=model_attribution,
            schema_version=schema_version,
            usage=usage,
        )

        extraction_response.additional_properties = d
        return extraction_response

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
