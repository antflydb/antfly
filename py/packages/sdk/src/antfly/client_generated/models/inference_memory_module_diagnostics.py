from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="InferenceMemoryModuleDiagnostics")


@_attrs_define
class InferenceMemoryModuleDiagnostics:
    """
    Attributes:
        model (str):
        embedder (str):
        abstained (bool):
        context_source (str): Whether the module used supplied documents, embeddings, or both.
    """

    model: str
    embedder: str
    abstained: bool
    context_source: str
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        model = self.model

        embedder = self.embedder

        abstained = self.abstained

        context_source = self.context_source

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "model": model,
                "embedder": embedder,
                "abstained": abstained,
                "context_source": context_source,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        model = d.pop("model")

        embedder = d.pop("embedder")

        abstained = d.pop("abstained")

        context_source = d.pop("context_source")

        inference_memory_module_diagnostics = cls(
            model=model,
            embedder=embedder,
            abstained=abstained,
            context_source=context_source,
        )

        inference_memory_module_diagnostics.additional_properties = d
        return inference_memory_module_diagnostics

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
