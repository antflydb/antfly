from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.reason_config_grounding import ReasonConfigGrounding
from ..types import UNSET, Unset

T = TypeVar("T", bound="ReasonConfig")


@_attrs_define
class ReasonConfig:
    """Experimental. Configuration for the `reason` tool, which lets the model answer
    a question by writing read-only Cypher queries against a named graph. The model
    marks each query as exploration or as support for its answer. A supporting query
    that binds rows is reported as `proven`; when none does, the run is reported as
    `not_proven` and the agent continues with ordinary retrieval.

    The tool is offered only when this configuration is present and `reason` is
    listed in `enabled_tools`. The shape may change while it is experimental.

        Attributes:
            graph (str): Name of the graph to query (see `/graphs/{graphName}`). The caller needs read permission on it.
            grounding (ReasonConfigGrounding | Unset): What the model is told to use when writing the query.
                - search: search authorized tables first to find exact entity keys and
                  relationship names, then write the query.
                - catalog: write the query from the graph definition alone.
                 Default: ReasonConfigGrounding.SEARCH.
    """

    graph: str
    grounding: ReasonConfigGrounding | Unset = ReasonConfigGrounding.SEARCH
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        graph = self.graph

        grounding: str | Unset = UNSET
        if not isinstance(self.grounding, Unset):
            grounding = self.grounding.value

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "graph": graph,
            }
        )
        if grounding is not UNSET:
            field_dict["grounding"] = grounding

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        graph = d.pop("graph")

        _grounding = d.pop("grounding", UNSET)
        grounding: ReasonConfigGrounding | Unset
        if isinstance(_grounding, Unset):
            grounding = UNSET
        else:
            grounding = ReasonConfigGrounding(_grounding)

        reason_config = cls(
            graph=graph,
            grounding=grounding,
        )

        reason_config.additional_properties = d
        return reason_config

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
