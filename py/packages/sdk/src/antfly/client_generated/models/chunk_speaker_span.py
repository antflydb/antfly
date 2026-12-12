from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="ChunkSpeakerSpan")


@_attrs_define
class ChunkSpeakerSpan:
    """One continuous stretch of one speaker's speech. Spans of different speakers may overlap.

    Attributes:
        start_ns (int):
        end_ns (int):
        speaker (str): Source-scoped speaker in order of first appearance.
    """

    start_ns: int
    end_ns: int
    speaker: str
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        start_ns = self.start_ns

        end_ns = self.end_ns

        speaker = self.speaker

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "start_ns": start_ns,
                "end_ns": end_ns,
                "speaker": speaker,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        start_ns = d.pop("start_ns")

        end_ns = d.pop("end_ns")

        speaker = d.pop("speaker")

        chunk_speaker_span = cls(
            start_ns=start_ns,
            end_ns=end_ns,
            speaker=speaker,
        )

        chunk_speaker_span.additional_properties = d
        return chunk_speaker_span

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
