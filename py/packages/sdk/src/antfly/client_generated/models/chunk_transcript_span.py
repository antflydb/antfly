from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

T = TypeVar("T", bound="ChunkTranscriptSpan")


@_attrs_define
class ChunkTranscriptSpan:
    """
    Attributes:
        text (str):
        start_ns (int):
        end_ns (int):
        speaker (str | Unset): Dominant source-scoped speaker of the phrase; absent when no speaker was established.
        speakers (list[str] | Unset): Every speaker heard during the phrase, more than one for overlapping speech.
    """

    text: str
    start_ns: int
    end_ns: int
    speaker: str | Unset = UNSET
    speakers: list[str] | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        text = self.text

        start_ns = self.start_ns

        end_ns = self.end_ns

        speaker = self.speaker

        speakers: list[str] | Unset = UNSET
        if not isinstance(self.speakers, Unset):
            speakers = self.speakers

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "text": text,
                "start_ns": start_ns,
                "end_ns": end_ns,
            }
        )
        if speaker is not UNSET:
            field_dict["speaker"] = speaker
        if speakers is not UNSET:
            field_dict["speakers"] = speakers

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        text = d.pop("text")

        start_ns = d.pop("start_ns")

        end_ns = d.pop("end_ns")

        speaker = d.pop("speaker", UNSET)

        speakers = cast(list[str], d.pop("speakers", UNSET))

        chunk_transcript_span = cls(
            text=text,
            start_ns=start_ns,
            end_ns=end_ns,
            speaker=speaker,
            speakers=speakers,
        )

        chunk_transcript_span.additional_properties = d
        return chunk_transcript_span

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
