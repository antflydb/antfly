from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define

from ..models.inference_memory_module_options_read_mode import InferenceMemoryModuleOptionsReadMode
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.inference_memory_module_passage import InferenceMemoryModulePassage


T = TypeVar("T", bound="InferenceMemoryModuleOptions")


@_attrs_define
class InferenceMemoryModuleOptions:
    """Select a trained checkpoint and the installed embedder it was trained with.
    The outer model selects the compatible generator. Supply exactly one user
    message containing the question, with no tools, streaming, or sampling.
    Supply text on every passage or none, and embeddings on every passage or
    none. Stored vectors require their exact encoder execution identity.
    Span reads require the original texts in the same order.

        Attributes:
            model (str):
            embedder (str):
            passages (list[InferenceMemoryModulePassage]):
            encoder_execution_identity (str | Unset): Producer identity for all supplied embeddings. Omit for text alone.
            read_mode (InferenceMemoryModuleOptionsReadMode | Unset): Optional span cascade policy on modules that support
                it.
    """

    model: str
    embedder: str
    passages: list[InferenceMemoryModulePassage]
    encoder_execution_identity: str | Unset = UNSET
    read_mode: InferenceMemoryModuleOptionsReadMode | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        model = self.model

        embedder = self.embedder

        passages = []
        for passages_item_data in self.passages:
            passages_item = passages_item_data.to_dict()
            passages.append(passages_item)

        encoder_execution_identity = self.encoder_execution_identity

        read_mode: str | Unset = UNSET
        if not isinstance(self.read_mode, Unset):
            read_mode = self.read_mode.value

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "model": model,
                "embedder": embedder,
                "passages": passages,
            }
        )
        if encoder_execution_identity is not UNSET:
            field_dict["encoder_execution_identity"] = encoder_execution_identity
        if read_mode is not UNSET:
            field_dict["read_mode"] = read_mode

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.inference_memory_module_passage import InferenceMemoryModulePassage

        d = dict(src_dict)
        model = d.pop("model")

        embedder = d.pop("embedder")

        passages = []
        _passages = d.pop("passages")
        for passages_item_data in _passages:
            passages_item = InferenceMemoryModulePassage.from_dict(passages_item_data)

            passages.append(passages_item)

        encoder_execution_identity = d.pop("encoder_execution_identity", UNSET)

        _read_mode = d.pop("read_mode", UNSET)
        read_mode: InferenceMemoryModuleOptionsReadMode | Unset
        if isinstance(_read_mode, Unset):
            read_mode = UNSET
        else:
            read_mode = InferenceMemoryModuleOptionsReadMode(_read_mode)

        inference_memory_module_options = cls(
            model=model,
            embedder=embedder,
            passages=passages,
            encoder_execution_identity=encoder_execution_identity,
            read_mode=read_mode,
        )

        return inference_memory_module_options
