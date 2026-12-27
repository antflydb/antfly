from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.document_artifact_manifest_resolution_entities_item_doc_ref import (
        DocumentArtifactManifestResolutionEntitiesItemDocRef,
    )


T = TypeVar("T", bound="DocumentArtifactManifestResolutionEntitiesItem")


@_attrs_define
class DocumentArtifactManifestResolutionEntitiesItem:
    """
    Attributes:
        local_id (str | Unset):
        decision (str | Unset):
        confidence (float | Unset):
        doc_ref (DocumentArtifactManifestResolutionEntitiesItemDocRef | Unset):
    """

    local_id: str | Unset = UNSET
    decision: str | Unset = UNSET
    confidence: float | Unset = UNSET
    doc_ref: DocumentArtifactManifestResolutionEntitiesItemDocRef | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        local_id = self.local_id

        decision = self.decision

        confidence = self.confidence

        doc_ref: dict[str, Any] | Unset = UNSET
        if not isinstance(self.doc_ref, Unset):
            doc_ref = self.doc_ref.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if local_id is not UNSET:
            field_dict["local_id"] = local_id
        if decision is not UNSET:
            field_dict["decision"] = decision
        if confidence is not UNSET:
            field_dict["confidence"] = confidence
        if doc_ref is not UNSET:
            field_dict["doc_ref"] = doc_ref

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.document_artifact_manifest_resolution_entities_item_doc_ref import (
            DocumentArtifactManifestResolutionEntitiesItemDocRef,
        )

        d = dict(src_dict)
        local_id = d.pop("local_id", UNSET)

        decision = d.pop("decision", UNSET)

        confidence = d.pop("confidence", UNSET)

        _doc_ref = d.pop("doc_ref", UNSET)
        doc_ref: DocumentArtifactManifestResolutionEntitiesItemDocRef | Unset
        if isinstance(_doc_ref, Unset):
            doc_ref = UNSET
        else:
            doc_ref = DocumentArtifactManifestResolutionEntitiesItemDocRef.from_dict(_doc_ref)

        document_artifact_manifest_resolution_entities_item = cls(
            local_id=local_id,
            decision=decision,
            confidence=confidence,
            doc_ref=doc_ref,
        )

        document_artifact_manifest_resolution_entities_item.additional_properties = d
        return document_artifact_manifest_resolution_entities_item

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
