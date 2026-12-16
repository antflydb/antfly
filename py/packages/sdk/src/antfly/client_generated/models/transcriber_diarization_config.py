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

        transcriber_diarization_config = cls(
            model=model,
            model_identity=model_identity,
            max_speakers=max_speakers,
        )

        return transcriber_diarization_config
