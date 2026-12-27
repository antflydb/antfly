from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.document_artifact_manifest_resolution_entities_item import (
        DocumentArtifactManifestResolutionEntitiesItem,
    )


T = TypeVar("T", bound="DocumentArtifactManifestResolution")


@_attrs_define
class DocumentArtifactManifestResolution:
    """Document-scoped resolver output when fetched by the configured resolution_artifact name. Reprocessing this alias
    refreshes its source artifact.

        Attributes:
            config_generation (int | Unset):
            skipped_mentions (int | Unset):
            entities (list[DocumentArtifactManifestResolutionEntitiesItem] | Unset):
    """

    config_generation: int | Unset = UNSET
    skipped_mentions: int | Unset = UNSET
    entities: list[DocumentArtifactManifestResolutionEntitiesItem] | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        config_generation = self.config_generation

        skipped_mentions = self.skipped_mentions

        entities: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.entities, Unset):
            entities = []
            for entities_item_data in self.entities:
                entities_item = entities_item_data.to_dict()
                entities.append(entities_item)

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if config_generation is not UNSET:
            field_dict["config_generation"] = config_generation
        if skipped_mentions is not UNSET:
            field_dict["skipped_mentions"] = skipped_mentions
        if entities is not UNSET:
            field_dict["entities"] = entities

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.document_artifact_manifest_resolution_entities_item import (
            DocumentArtifactManifestResolutionEntitiesItem,
        )

        d = dict(src_dict)
        config_generation = d.pop("config_generation", UNSET)

        skipped_mentions = d.pop("skipped_mentions", UNSET)

        _entities = d.pop("entities", UNSET)
        entities: list[DocumentArtifactManifestResolutionEntitiesItem] | Unset = UNSET
        if _entities is not UNSET:
            entities = []
            for entities_item_data in _entities:
                entities_item = DocumentArtifactManifestResolutionEntitiesItem.from_dict(entities_item_data)

                entities.append(entities_item)

        document_artifact_manifest_resolution = cls(
            config_generation=config_generation,
            skipped_mentions=skipped_mentions,
            entities=entities,
        )

        document_artifact_manifest_resolution.additional_properties = d
        return document_artifact_manifest_resolution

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
