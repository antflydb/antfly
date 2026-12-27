from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

T = TypeVar("T", bound="TextChunkOptions")


@_attrs_define
class TextChunkOptions:
    """Options specific to text chunking.

    Attributes:
        target_tokens (int | Unset): Target number of tokens per chunk.
        overlap_tokens (int | Unset): Fixed text requests default to 50 tokens, or ten percent rounded down for targets
            of 50 or less.
        min_chars (int | Unset): Minimum non-whitespace Unicode scalar values in a fixed text chunk. Shorter chunks are
            omitted before storage and embedding; original source offsets are preserved. Zero disables filtering (default).
            Does not filter model-aware media windows or image/audio chunks. Default: 0.
        separator (str | Unset): Preferred split point. Short sections may share a chunk by default.
        hard_separator (bool | Unset): Prevent packing and overlap across the separator in fixed text chunk requests.
    """

    target_tokens: int | Unset = UNSET
    overlap_tokens: int | Unset = UNSET
    min_chars: int | Unset = 0
    separator: str | Unset = UNSET
    hard_separator: bool | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        target_tokens = self.target_tokens

        overlap_tokens = self.overlap_tokens

        min_chars = self.min_chars

        separator = self.separator

        hard_separator = self.hard_separator

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if target_tokens is not UNSET:
            field_dict["target_tokens"] = target_tokens
        if overlap_tokens is not UNSET:
            field_dict["overlap_tokens"] = overlap_tokens
        if min_chars is not UNSET:
            field_dict["min_chars"] = min_chars
        if separator is not UNSET:
            field_dict["separator"] = separator
        if hard_separator is not UNSET:
            field_dict["hard_separator"] = hard_separator

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        target_tokens = d.pop("target_tokens", UNSET)

        overlap_tokens = d.pop("overlap_tokens", UNSET)

        min_chars = d.pop("min_chars", UNSET)

        separator = d.pop("separator", UNSET)

        hard_separator = d.pop("hard_separator", UNSET)

        text_chunk_options = cls(
            target_tokens=target_tokens,
            overlap_tokens=overlap_tokens,
            min_chars=min_chars,
            separator=separator,
            hard_separator=hard_separator,
        )

        text_chunk_options.additional_properties = d
        return text_chunk_options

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
