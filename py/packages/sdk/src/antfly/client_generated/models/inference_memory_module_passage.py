from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define

from ..types import UNSET, Unset

T = TypeVar("T", bound="InferenceMemoryModulePassage")


@_attrs_define
class InferenceMemoryModulePassage:
    """
    Attributes:
        id (str): Unique identifier for this passage and its revision within the request.
        text (str | Unset):
        embedding (list[float] | Unset):
    """

    id: str
    text: str | Unset = UNSET
    embedding: list[float] | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        id = self.id

        text = self.text

        embedding: list[float] | Unset = UNSET
        if not isinstance(self.embedding, Unset):
            embedding = self.embedding

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "id": id,
            }
        )
        if text is not UNSET:
            field_dict["text"] = text
        if embedding is not UNSET:
            field_dict["embedding"] = embedding

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        id = d.pop("id")

        text = d.pop("text", UNSET)

        embedding = cast(list[float], d.pop("embedding", UNSET))

        inference_memory_module_passage = cls(
            id=id,
            text=text,
            embedding=embedding,
        )

        return inference_memory_module_passage
