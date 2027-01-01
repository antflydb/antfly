from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

from ..models.memory_module_config_read_mode import MemoryModuleConfigReadMode
from ..types import UNSET, Unset

T = TypeVar("T", bound="MemoryModuleConfig")


@_attrs_define
class MemoryModuleConfig:
    """Use a trained memory module for the final answer from ranked passages.
    The step generator selects the Antfly decoder. The module and embedder
    must be installed on the same inference worker.
    The field must contain the original passage text on the authorized hits.

        Attributes:
            model (str):
            embedder (str):
            field (str):
            read_mode (MemoryModuleConfigReadMode | Unset):
            max_tokens (int | Unset):
    """

    model: str
    embedder: str
    field: str
    read_mode: MemoryModuleConfigReadMode | Unset = UNSET
    max_tokens: int | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        model = self.model

        embedder = self.embedder

        field = self.field

        read_mode: str | Unset = UNSET
        if not isinstance(self.read_mode, Unset):
            read_mode = self.read_mode.value

        max_tokens = self.max_tokens

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "model": model,
                "embedder": embedder,
                "field": field,
            }
        )
        if read_mode is not UNSET:
            field_dict["read_mode"] = read_mode
        if max_tokens is not UNSET:
            field_dict["max_tokens"] = max_tokens

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        model = d.pop("model")

        embedder = d.pop("embedder")

        field = d.pop("field")

        _read_mode = d.pop("read_mode", UNSET)
        read_mode: MemoryModuleConfigReadMode | Unset
        if isinstance(_read_mode, Unset):
            read_mode = UNSET
        else:
            read_mode = MemoryModuleConfigReadMode(_read_mode)

        max_tokens = d.pop("max_tokens", UNSET)

        memory_module_config = cls(
            model=model,
            embedder=embedder,
            field=field,
            read_mode=read_mode,
            max_tokens=max_tokens,
        )

        return memory_module_config
