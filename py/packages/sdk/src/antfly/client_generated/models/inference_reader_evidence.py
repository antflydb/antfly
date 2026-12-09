from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.inference_reader_evidence_kind import InferenceReaderEvidenceKind
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.inference_reader_attribution import InferenceReaderAttribution


T = TypeVar("T", bound="InferenceReaderEvidence")


@_attrs_define
class InferenceReaderEvidence:
    """
    Attributes:
        kind (InferenceReaderEvidenceKind):
        reader_alias (None | str | Unset): Verifier binding, when corroborated by an independent reader.
        reader_attribution (InferenceReaderAttribution | None | Unset): Concrete verifier identity, when available.
    """

    kind: InferenceReaderEvidenceKind
    reader_alias: None | str | Unset = UNSET
    reader_attribution: InferenceReaderAttribution | None | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        from ..models.inference_reader_attribution import InferenceReaderAttribution

        kind = self.kind.value

        reader_alias: None | str | Unset
        if isinstance(self.reader_alias, Unset):
            reader_alias = UNSET
        else:
            reader_alias = self.reader_alias

        reader_attribution: dict[str, Any] | None | Unset
        if isinstance(self.reader_attribution, Unset):
            reader_attribution = UNSET
        elif isinstance(self.reader_attribution, InferenceReaderAttribution):
            reader_attribution = self.reader_attribution.to_dict()
        else:
            reader_attribution = self.reader_attribution

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "kind": kind,
            }
        )
        if reader_alias is not UNSET:
            field_dict["reader_alias"] = reader_alias
        if reader_attribution is not UNSET:
            field_dict["reader_attribution"] = reader_attribution

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.inference_reader_attribution import InferenceReaderAttribution

        d = dict(src_dict)
        kind = InferenceReaderEvidenceKind(d.pop("kind"))

        def _parse_reader_alias(data: object) -> None | str | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(None | str | Unset, data)

        reader_alias = _parse_reader_alias(d.pop("reader_alias", UNSET))

        def _parse_reader_attribution(data: object) -> InferenceReaderAttribution | None | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                reader_attribution_type_1 = InferenceReaderAttribution.from_dict(data)

                return reader_attribution_type_1
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            return cast(InferenceReaderAttribution | None | Unset, data)

        reader_attribution = _parse_reader_attribution(d.pop("reader_attribution", UNSET))

        inference_reader_evidence = cls(
            kind=kind,
            reader_alias=reader_alias,
            reader_attribution=reader_attribution,
        )

        inference_reader_evidence.additional_properties = d
        return inference_reader_evidence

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
