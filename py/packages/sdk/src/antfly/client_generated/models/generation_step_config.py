from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.chain_link import ChainLink
    from ..models.generator_config import GeneratorConfig
    from ..models.memory_module_config import MemoryModuleConfig


T = TypeVar("T", bound="GenerationStepConfig")


@_attrs_define
class GenerationStepConfig:
    """Configuration for the generation step. This step generates the final
    response from retrieved documents using the reasoning as context.

        Attributes:
            memory_module (MemoryModuleConfig | Unset): Use a trained memory module for the final answer from ranked
                passages.
                The step generator selects the Antfly decoder. The module and embedder
                must be installed on the same inference worker.
                The field must contain the original passage text on the authorized hits.
            generator (GeneratorConfig | Unset): A unified configuration for a generative AI provider.
                 Example: {'provider': 'openai', 'model': 'gpt-4.1', 'temperature': 0.7, 'max_tokens': 2048}.
            chain (list[ChainLink] | Unset): Chain of generators to try in order. Mutually exclusive with 'generator'.
            system_prompt (str | Unset): Custom system prompt for answer generation
            generation_context (str | Unset): Custom guidance for generation tone, detail level, and style Example: Be
                concise and technical. Include code examples where relevant..
    """

    memory_module: MemoryModuleConfig | Unset = _attrs_field(default=UNSET, kw_only=True)
    generator: GeneratorConfig | Unset = UNSET
    chain: list[ChainLink] | Unset = UNSET
    system_prompt: str | Unset = UNSET
    generation_context: str | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        memory_module: dict[str, Any] | Unset = UNSET
        if not isinstance(self.memory_module, Unset):
            memory_module = self.memory_module.to_dict()

        generator: dict[str, Any] | Unset = UNSET
        if not isinstance(self.generator, Unset):
            generator = self.generator.to_dict()

        chain: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.chain, Unset):
            chain = []
            for chain_item_data in self.chain:
                chain_item = chain_item_data.to_dict()
                chain.append(chain_item)

        system_prompt = self.system_prompt

        generation_context = self.generation_context

        field_dict: dict[str, Any] = {}

        field_dict.update({})
        if memory_module is not UNSET:
            field_dict["memory_module"] = memory_module
        if generator is not UNSET:
            field_dict["generator"] = generator
        if chain is not UNSET:
            field_dict["chain"] = chain
        if system_prompt is not UNSET:
            field_dict["system_prompt"] = system_prompt
        if generation_context is not UNSET:
            field_dict["generation_context"] = generation_context

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.chain_link import ChainLink
        from ..models.generator_config import GeneratorConfig
        from ..models.memory_module_config import MemoryModuleConfig

        d = dict(src_dict)
        _memory_module = d.pop("memory_module", UNSET)
        memory_module: MemoryModuleConfig | Unset
        if isinstance(_memory_module, Unset):
            memory_module = UNSET
        else:
            memory_module = MemoryModuleConfig.from_dict(_memory_module)

        _generator = d.pop("generator", UNSET)
        generator: GeneratorConfig | Unset
        if isinstance(_generator, Unset):
            generator = UNSET
        else:
            generator = GeneratorConfig.from_dict(_generator)

        _chain = d.pop("chain", UNSET)
        chain: list[ChainLink] | Unset = UNSET
        if _chain is not UNSET:
            chain = []
            for chain_item_data in _chain:
                chain_item = ChainLink.from_dict(chain_item_data)

                chain.append(chain_item)

        system_prompt = d.pop("system_prompt", UNSET)

        generation_context = d.pop("generation_context", UNSET)

        generation_step_config = cls(
            memory_module=memory_module,
            generator=generator,
            chain=chain,
            system_prompt=system_prompt,
            generation_context=generation_context,
        )

        return generation_step_config
