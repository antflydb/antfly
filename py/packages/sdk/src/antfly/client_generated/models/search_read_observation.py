from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.search_read_observation_config import SearchReadObservationConfig


T = TypeVar("T", bound="SearchReadObservation")


@_attrs_define
class SearchReadObservation:
    """
    Attributes:
        mode (str):
        read_revision (int):
        revision_token (str | Unset): Opaque identity of a composite read frontier. Never a bearer credential.
        index (str | Unset):
        config (SearchReadObservationConfig | Unset): Public retrieval projection observed by this query.
    """

    mode: str
    read_revision: int
    revision_token: str | Unset = UNSET
    index: str | Unset = UNSET
    config: SearchReadObservationConfig | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        mode = self.mode

        read_revision = self.read_revision

        revision_token = self.revision_token

        index = self.index

        config: dict[str, Any] | Unset = UNSET
        if not isinstance(self.config, Unset):
            config = self.config.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "mode": mode,
                "read_revision": read_revision,
            }
        )
        if revision_token is not UNSET:
            field_dict["revision_token"] = revision_token
        if index is not UNSET:
            field_dict["index"] = index
        if config is not UNSET:
            field_dict["config"] = config

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.search_read_observation_config import SearchReadObservationConfig

        d = dict(src_dict)
        mode = d.pop("mode")

        read_revision = d.pop("read_revision")

        revision_token = d.pop("revision_token", UNSET)

        index = d.pop("index", UNSET)

        _config = d.pop("config", UNSET)
        config: SearchReadObservationConfig | Unset
        if isinstance(_config, Unset):
            config = UNSET
        else:
            config = SearchReadObservationConfig.from_dict(_config)

        search_read_observation = cls(
            mode=mode,
            read_revision=read_revision,
            revision_token=revision_token,
            index=index,
            config=config,
        )

        search_read_observation.additional_properties = d
        return search_read_observation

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
