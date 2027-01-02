from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.graph_label_mapping import GraphLabelMapping
    from ..models.graph_relationship_mapping import GraphRelationshipMapping


T = TypeVar("T", bound="GraphDefinition")


@_attrs_define
class GraphDefinition:
    """
    Attributes:
        labels (list[GraphLabelMapping]):
        relationships (list[GraphRelationshipMapping] | Unset):
        rules (str | Unset): Experimental. Datalog rules stored with the graph. A derived
            binary predicate can be used as a relationship type and a derived
            unary predicate as a label in any statement over this graph. The
            rules are checked against the labels and relationships of this
            definition when it is written. A query that carries its own
            `rules` uses those instead. Storing rules needs every metadata
            voter to run a release that understands them.
        rules_key_property (str | Unset): Node property that a constant in the stored rules names. Defaults to `id`.
            Valid only with `rules`.
    """

    labels: list[GraphLabelMapping]
    relationships: list[GraphRelationshipMapping] | Unset = UNSET
    rules: str | Unset = UNSET
    rules_key_property: str | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        labels = []
        for labels_item_data in self.labels:
            labels_item = labels_item_data.to_dict()
            labels.append(labels_item)

        relationships: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.relationships, Unset):
            relationships = []
            for relationships_item_data in self.relationships:
                relationships_item = relationships_item_data.to_dict()
                relationships.append(relationships_item)

        rules = self.rules

        rules_key_property = self.rules_key_property

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "labels": labels,
            }
        )
        if relationships is not UNSET:
            field_dict["relationships"] = relationships
        if rules is not UNSET:
            field_dict["rules"] = rules
        if rules_key_property is not UNSET:
            field_dict["rules_key_property"] = rules_key_property

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.graph_label_mapping import GraphLabelMapping
        from ..models.graph_relationship_mapping import GraphRelationshipMapping

        d = dict(src_dict)
        labels = []
        _labels = d.pop("labels")
        for labels_item_data in _labels:
            labels_item = GraphLabelMapping.from_dict(labels_item_data)

            labels.append(labels_item)

        _relationships = d.pop("relationships", UNSET)
        relationships: list[GraphRelationshipMapping] | Unset = UNSET
        if _relationships is not UNSET:
            relationships = []
            for relationships_item_data in _relationships:
                relationships_item = GraphRelationshipMapping.from_dict(relationships_item_data)

                relationships.append(relationships_item)

        rules = d.pop("rules", UNSET)

        rules_key_property = d.pop("rules_key_property", UNSET)

        graph_definition = cls(
            labels=labels,
            relationships=relationships,
            rules=rules,
            rules_key_property=rules_key_property,
        )

        return graph_definition
