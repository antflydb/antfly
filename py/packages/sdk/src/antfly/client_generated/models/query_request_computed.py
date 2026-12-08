from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.query_request_computed_additional_property import QueryRequestComputedAdditionalProperty


T = TypeVar("T", bound="QueryRequestComputed")


@_attrs_define
class QueryRequestComputed:
    """Named computed values returned in `_computed`, in the `select` grammar
    (ProjectionExpression). Pure expressions run after paging. Inference calls
    (`ai_decide`, `ai_choice`, `ai_score`, `ai_probability`) take the positional
    arguments of the SQL functions, for example
    `{"call": "ai_score", "args": [{"field": "body"}, {"literal": "Severity"},
    {"literal": ["low", "high"]}, {"literal": "default"}]}`. They and the values
    that `post_filter`, `order_by` or an aggregation reference run over the
    candidates of an `evaluate` rerank stage before paging. Order or aggregate on a value with the field path
    `_computed.<name>`. Replaces `select` and `evaluate.compute`.

    """

    additional_properties: dict[str, QueryRequestComputedAdditionalProperty] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:

        field_dict: dict[str, Any] = {}
        for prop_name, prop in self.additional_properties.items():
            field_dict[prop_name] = prop.to_dict()

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.query_request_computed_additional_property import QueryRequestComputedAdditionalProperty

        d = dict(src_dict)
        query_request_computed = cls()

        additional_properties = {}
        for prop_name, prop_dict in d.items():
            additional_property = QueryRequestComputedAdditionalProperty.from_dict(prop_dict)

            additional_properties[prop_name] = additional_property

        query_request_computed.additional_properties = additional_properties
        return query_request_computed

    @property
    def additional_keys(self) -> list[str]:
        return list(self.additional_properties.keys())

    def __getitem__(self, key: str) -> QueryRequestComputedAdditionalProperty:
        return self.additional_properties[key]

    def __setitem__(self, key: str, value: QueryRequestComputedAdditionalProperty) -> None:
        self.additional_properties[key] = value

    def __delitem__(self, key: str) -> None:
        del self.additional_properties[key]

    def __contains__(self, key: str) -> bool:
        return key in self.additional_properties
