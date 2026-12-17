from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define

from ..models.hierarchy_children_level import HierarchyChildrenLevel
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.hierarchy_child_parent import HierarchyChildParent
    from ..models.hierarchy_children_literal_hint import HierarchyChildrenLiteralHint


T = TypeVar("T", bound="HierarchyChildren")


@_attrs_define
class HierarchyChildren:
    """
    Attributes:
        parent (HierarchyChildParent):
        level (HierarchyChildrenLevel): Child level to enumerate. Unit traversal reads the versioned extraction
            hierarchy rather than a relevance index, so empty and failed units are included.
            Member traversal requires artifact and seeks that producer's native storage
            prefixes within the selected source or parent.ids batch (up to 100).
            One global cursor orders the selected members; it includes generic assets and chunks.
            Scalar member payloads are returned as {"$": value} in _source so
            every query hit retains an object-shaped projection. Continuation
            requires the remote_snapshot returned with the first page.
        artifact (str | Unset): Producer name. Required for members. For units, select one extraction producer before
            paging.
        literal_hint (HierarchyChildrenLiteralHint | Unset): Optional case-sensitive necessary literal for member
            traversal. The server may omit members only when their published text cannot contain it at the retained cut.
            Callers verify returned members. Unsupported or unproven plans may return the full traversal.
        index_alias (str | Unset): For unit traversal, follow the unique extraction producer of this index alias.
            Mutually exclusive with artifact.
    """

    parent: HierarchyChildParent
    level: HierarchyChildrenLevel
    artifact: str | Unset = UNSET
    literal_hint: HierarchyChildrenLiteralHint | Unset = UNSET
    index_alias: str | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        parent = self.parent.to_dict()

        level = self.level.value

        artifact = self.artifact

        literal_hint: dict[str, Any] | Unset = UNSET
        if not isinstance(self.literal_hint, Unset):
            literal_hint = self.literal_hint.to_dict()

        index_alias = self.index_alias

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "parent": parent,
                "level": level,
            }
        )
        if artifact is not UNSET:
            field_dict["artifact"] = artifact
        if literal_hint is not UNSET:
            field_dict["literal_hint"] = literal_hint
        if index_alias is not UNSET:
            field_dict["index_alias"] = index_alias

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.hierarchy_child_parent import HierarchyChildParent
        from ..models.hierarchy_children_literal_hint import HierarchyChildrenLiteralHint

        d = dict(src_dict)
        parent = HierarchyChildParent.from_dict(d.pop("parent"))

        level = HierarchyChildrenLevel(d.pop("level"))

        artifact = d.pop("artifact", UNSET)

        _literal_hint = d.pop("literal_hint", UNSET)
        literal_hint: HierarchyChildrenLiteralHint | Unset
        if isinstance(_literal_hint, Unset):
            literal_hint = UNSET
        else:
            literal_hint = HierarchyChildrenLiteralHint.from_dict(_literal_hint)

        index_alias = d.pop("index_alias", UNSET)

        hierarchy_children = cls(
            parent=parent,
            level=level,
            artifact=artifact,
            literal_hint=literal_hint,
            index_alias=index_alias,
        )

        return hierarchy_children
