from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.inference_dictation_word import InferenceDictationWord


T = TypeVar("T", bound="InferenceDictationSegment")


@_attrs_define
class InferenceDictationSegment:
    """One phrase of the transcript. Whisper brackets phrases with its timestamp tokens (about 20 ms resolution); Parakeet
    ends a phrase at a sentence mark or a pause of 0.8 s.

        Attributes:
            text (str):
            start_ms (int): Phrase start offset in the clip, in milliseconds.
            end_ms (int): Phrase end offset in the clip, in milliseconds.
            words (list[InferenceDictationWord]): Word spans inside the phrase. Parakeet measures each word from the frames
                its first and last tokens were emitted at; Whisper estimates them by distributing the phrase's duration over
                word lengths.
            speaker (str | Unset): Dominant speaker from diarization (`SPEAKER_00`, ...). Absent without diarization or when
                the phrase had no usable audio.
            speakers (list[str] | Unset): Every speaker heard during the phrase; more than one for overlapping speech.
                Absent without diarization.
    """

    text: str
    start_ms: int
    end_ms: int
    words: list[InferenceDictationWord]
    speaker: str | Unset = UNSET
    speakers: list[str] | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        text = self.text

        start_ms = self.start_ms

        end_ms = self.end_ms

        words = []
        for words_item_data in self.words:
            words_item = words_item_data.to_dict()
            words.append(words_item)

        speaker = self.speaker

        speakers: list[str] | Unset = UNSET
        if not isinstance(self.speakers, Unset):
            speakers = self.speakers

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "text": text,
                "start_ms": start_ms,
                "end_ms": end_ms,
                "words": words,
            }
        )
        if speaker is not UNSET:
            field_dict["speaker"] = speaker
        if speakers is not UNSET:
            field_dict["speakers"] = speakers

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.inference_dictation_word import InferenceDictationWord

        d = dict(src_dict)
        text = d.pop("text")

        start_ms = d.pop("start_ms")

        end_ms = d.pop("end_ms")

        words = []
        _words = d.pop("words")
        for words_item_data in _words:
            words_item = InferenceDictationWord.from_dict(words_item_data)

            words.append(words_item)

        speaker = d.pop("speaker", UNSET)

        speakers = cast(list[str], d.pop("speakers", UNSET))

        inference_dictation_segment = cls(
            text=text,
            start_ms=start_ms,
            end_ms=end_ms,
            words=words,
            speaker=speaker,
            speakers=speakers,
        )

        inference_dictation_segment.additional_properties = d
        return inference_dictation_segment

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
