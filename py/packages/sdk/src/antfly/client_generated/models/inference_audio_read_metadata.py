from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.inference_audio_read_metadata_language_source import InferenceAudioReadMetadataLanguageSource
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.inference_audio_read_segment import InferenceAudioReadSegment


T = TypeVar("T", bound="InferenceAudioReadMetadata")


@_attrs_define
class InferenceAudioReadMetadata:
    """Recognition evidence for the audio track only. Video frames are not captioned. Absent segments and speakers make no
    alignment or speaker claim.

        Attributes:
            duration_ms (int | None): Decoded recording duration in milliseconds. Null when a remote recognition provider
                does not report duration.
            language (None | str | Unset):
            language_source (InferenceAudioReadMetadataLanguageSource | Unset):
            segments (list[InferenceAudioReadSegment] | None | Unset):
            speakers (list[str] | None | Unset):
            speakers_saturated (bool | None | Unset): Diarization used every speaker slot; the recording may hold more
                voices than the diarizer separates (8), so some labels may be merged.
            speakers_dropped (bool | None | Unset): Diarization heard speech of a voice it had no slot for (more voices than
                its 8 slots, or than max_speakers); that speech is attributed to other labels.
    """

    duration_ms: int | None
    language: None | str | Unset = UNSET
    language_source: InferenceAudioReadMetadataLanguageSource | Unset = UNSET
    segments: list[InferenceAudioReadSegment] | None | Unset = UNSET
    speakers: list[str] | None | Unset = UNSET
    speakers_saturated: bool | None | Unset = UNSET
    speakers_dropped: bool | None | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        duration_ms: int | None
        duration_ms = self.duration_ms

        language: None | str | Unset
        if isinstance(self.language, Unset):
            language = UNSET
        else:
            language = self.language

        language_source: str | Unset = UNSET
        if not isinstance(self.language_source, Unset):
            language_source = self.language_source.value

        segments: list[dict[str, Any]] | None | Unset
        if isinstance(self.segments, Unset):
            segments = UNSET
        elif isinstance(self.segments, list):
            segments = []
            for segments_type_0_item_data in self.segments:
                segments_type_0_item = segments_type_0_item_data.to_dict()
                segments.append(segments_type_0_item)

        else:
            segments = self.segments

        speakers: list[str] | None | Unset
        if isinstance(self.speakers, Unset):
            speakers = UNSET
        elif isinstance(self.speakers, list):
            speakers = self.speakers

        else:
            speakers = self.speakers

        speakers_saturated: bool | None | Unset
        if isinstance(self.speakers_saturated, Unset):
            speakers_saturated = UNSET
        else:
            speakers_saturated = self.speakers_saturated

        speakers_dropped: bool | None | Unset
        if isinstance(self.speakers_dropped, Unset):
            speakers_dropped = UNSET
        else:
            speakers_dropped = self.speakers_dropped

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "duration_ms": duration_ms,
            }
        )
        if language is not UNSET:
            field_dict["language"] = language
        if language_source is not UNSET:
            field_dict["language_source"] = language_source
        if segments is not UNSET:
            field_dict["segments"] = segments
        if speakers is not UNSET:
            field_dict["speakers"] = speakers
        if speakers_saturated is not UNSET:
            field_dict["speakers_saturated"] = speakers_saturated
        if speakers_dropped is not UNSET:
            field_dict["speakers_dropped"] = speakers_dropped

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.inference_audio_read_segment import InferenceAudioReadSegment

        d = dict(src_dict)

        def _parse_duration_ms(data: object) -> int | None:
            if data is None:
                return data
            return cast(int | None, data)

        duration_ms = _parse_duration_ms(d.pop("duration_ms"))

        def _parse_language(data: object) -> None | str | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(None | str | Unset, data)

        language = _parse_language(d.pop("language", UNSET))

        _language_source = d.pop("language_source", UNSET)
        language_source: InferenceAudioReadMetadataLanguageSource | Unset
        if isinstance(_language_source, Unset):
            language_source = UNSET
        else:
            language_source = InferenceAudioReadMetadataLanguageSource(_language_source)

        def _parse_segments(data: object) -> list[InferenceAudioReadSegment] | None | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            try:
                if not isinstance(data, list):
                    raise TypeError()
                segments_type_0 = []
                _segments_type_0 = data
                for segments_type_0_item_data in _segments_type_0:
                    segments_type_0_item = InferenceAudioReadSegment.from_dict(segments_type_0_item_data)

                    segments_type_0.append(segments_type_0_item)

                return segments_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            return cast(list[InferenceAudioReadSegment] | None | Unset, data)

        segments = _parse_segments(d.pop("segments", UNSET))

        def _parse_speakers(data: object) -> list[str] | None | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            try:
                if not isinstance(data, list):
                    raise TypeError()
                speakers_type_0 = cast(list[str], data)

                return speakers_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            return cast(list[str] | None | Unset, data)

        speakers = _parse_speakers(d.pop("speakers", UNSET))

        def _parse_speakers_saturated(data: object) -> bool | None | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(bool | None | Unset, data)

        speakers_saturated = _parse_speakers_saturated(d.pop("speakers_saturated", UNSET))

        def _parse_speakers_dropped(data: object) -> bool | None | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(bool | None | Unset, data)

        speakers_dropped = _parse_speakers_dropped(d.pop("speakers_dropped", UNSET))

        inference_audio_read_metadata = cls(
            duration_ms=duration_ms,
            language=language,
            language_source=language_source,
            segments=segments,
            speakers=speakers,
            speakers_saturated=speakers_saturated,
            speakers_dropped=speakers_dropped,
        )

        inference_audio_read_metadata.additional_properties = d
        return inference_audio_read_metadata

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
