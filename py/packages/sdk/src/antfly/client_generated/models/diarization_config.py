from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

from ..types import UNSET, Unset

T = TypeVar("T", bound="DiarizationConfig")


@_attrs_define
class DiarizationConfig:
    """Speaker diarization with a local end-to-end diarizer (default nvidia/Nemotron-3-Diarization). Its presence enables
    diarization; an empty object uses the defaults. Speakers are numbered SPEAKER_00, SPEAKER_01, ... in order of first
    appearance and are stable for the whole source. Overlapping speech is reported. The diarizer separates at most 8
    speakers; a recording with more gets merged labels, speakers_saturated=true and, once a voice without a slot is
    heard, speakers_dropped=true.

        Attributes:
            model (str | Unset): Diarization model registry reference. Defaults to nvidia/Nemotron-3-Diarization. For
                kind=diarize outputs the target model selects the diarizer.
            model_identity (str | Unset): Optional SHA-256 pin of the diarization model revision.
            max_speakers (int | Unset): Upper bound on distinct speakers. Defaults to the model's limit (8). Speech of
                further voices is attributed to the existing speakers.
    """

    model: str | Unset = UNSET
    model_identity: str | Unset = UNSET
    max_speakers: int | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        model = self.model

        model_identity = self.model_identity

        max_speakers = self.max_speakers

        field_dict: dict[str, Any] = {}

        field_dict.update({})
        if model is not UNSET:
            field_dict["model"] = model
        if model_identity is not UNSET:
            field_dict["model_identity"] = model_identity
        if max_speakers is not UNSET:
            field_dict["max_speakers"] = max_speakers

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        model = d.pop("model", UNSET)

        model_identity = d.pop("model_identity", UNSET)

        max_speakers = d.pop("max_speakers", UNSET)

        diarization_config = cls(
            model=model,
            model_identity=model_identity,
            max_speakers=max_speakers,
        )

        return diarization_config
