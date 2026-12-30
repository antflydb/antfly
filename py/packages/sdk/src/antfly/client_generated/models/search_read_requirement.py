from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

from ..models.search_read_requirement_mode import SearchReadRequirementMode
from ..types import UNSET, Unset

T = TypeVar("T", bound="SearchReadRequirement")


@_attrs_define
class SearchReadRequirement:
    """
    Attributes:
        mode (SearchReadRequirementMode):
        minimum_revision (int | Unset): Minimum visible revision for at_least. Use remote_snapshot for snapshot mode.
        minimum_revision_token (str | Unset): Opaque revision_token returned by a query or batch on this table. Use with
            at_least instead of a numeric minimum_revision. Does not retain a snapshot or convey permissions.
    """

    mode: SearchReadRequirementMode
    minimum_revision: int | Unset = UNSET
    minimum_revision_token: str | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        mode = self.mode.value

        minimum_revision = self.minimum_revision

        minimum_revision_token = self.minimum_revision_token

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "mode": mode,
            }
        )
        if minimum_revision is not UNSET:
            field_dict["minimum_revision"] = minimum_revision
        if minimum_revision_token is not UNSET:
            field_dict["minimum_revision_token"] = minimum_revision_token

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        mode = SearchReadRequirementMode(d.pop("mode"))

        minimum_revision = d.pop("minimum_revision", UNSET)

        minimum_revision_token = d.pop("minimum_revision_token", UNSET)

        search_read_requirement = cls(
            mode=mode,
            minimum_revision=minimum_revision,
            minimum_revision_token=minimum_revision_token,
        )

        return search_read_requirement
