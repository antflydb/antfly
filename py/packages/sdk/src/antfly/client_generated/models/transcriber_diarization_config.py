from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

from ..types import UNSET, Unset

T = TypeVar("T", bound="TranscriberDiarizationConfig")


@_attrs_define
class TranscriberDiarizationConfig:
    """Speaker diarization of a recording: SPEAKER_00, ... in order of first appearance, at most 8, with overlapping speech
    reported. Present (even empty) enables it.

        Attributes:
            model (str | Unset): Diarization model registry reference. Defaults to nvidia/Nemotron-3-Diarization.
            model_identity (str | Unset): Optional SHA-256 pin of the diarization model revision.
            max_speakers (int | Unset): Speakers reported, at most the model's limit (8). Voices beyond the limit are left
                unlabelled.
            min_silence_ms (int | Unset): Post-processing merge of pauses within one speaker's speech, in milliseconds: a
                pause shorter than this between two stretches of the same speaker is reported as speech. Defaults to the
                diarizer profile's value (750 for a whole recording, 0 for streaming), which keeps a turn from fragmenting at
                breaths and short hesitations, as meeting transcripts annotate it. 0 disables the merge (strict): every pause
                the model hears is reported as silence, which matches benchmarks that score in-turn pauses as non-speech (read
                speech mixed with known turns). Applies to the local diarizer only.
    """

    model: str | Unset = UNSET
    model_identity: str | Unset = UNSET
    max_speakers: int | Unset = UNSET
    min_silence_ms: int | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        model = self.model

        model_identity = self.model_identity

        max_speakers = self.max_speakers

        min_silence_ms = self.min_silence_ms

        field_dict: dict[str, Any] = {}

        field_dict.update({})
        if model is not UNSET:
            field_dict["model"] = model
        if model_identity is not UNSET:
            field_dict["model_identity"] = model_identity
        if max_speakers is not UNSET:
            field_dict["max_speakers"] = max_speakers
        if min_silence_ms is not UNSET:
            field_dict["min_silence_ms"] = min_silence_ms

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        model = d.pop("model", UNSET)

        model_identity = d.pop("model_identity", UNSET)

        max_speakers = d.pop("max_speakers", UNSET)

        min_silence_ms = d.pop("min_silence_ms", UNSET)

        transcriber_diarization_config = cls(
            model=model,
            model_identity=model_identity,
            max_speakers=max_speakers,
            min_silence_ms=min_silence_ms,
        )

        return transcriber_diarization_config
