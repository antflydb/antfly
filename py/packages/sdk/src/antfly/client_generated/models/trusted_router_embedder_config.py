from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.trusted_router_embedder_config_provider import TrustedRouterEmbedderConfigProvider
from ..types import UNSET, Unset

T = TypeVar("T", bound="TrustedRouterEmbedderConfig")


@_attrs_define
class TrustedRouterEmbedderConfig:
    """Configuration for the TrustedRouter embedding provider.

    TrustedRouter provides an OpenAI-compatible API for embedding models from different providers.
    API key via `api_key` field or `TRUSTEDROUTER_API_KEY` environment variable.

    Antfly currently supports dense text embeddings through this provider.

    **Example Models:** openai/text-embedding-3-small (default), openai/text-embedding-3-large,
    qwen/qwen3-embedding-8b

    **Docs:** https://trustedrouter.com/docs?utm_source=antfly

        Example:
            {'provider': 'trustedrouter', 'model': 'openai/text-embedding-3-small', 'api_key': 'sk-tr-...'}

        Attributes:
            provider (TrustedRouterEmbedderConfigProvider):
            model (str): The TrustedRouter model identifier (e.g., 'openai/text-embedding-3-small',
                'qwen/qwen3-embedding-8b'). Default: 'openai/text-embedding-3-small'. Example: openai/text-embedding-3-small.
            url (str | Unset): The TrustedRouter API base URL. Defaults to TRUSTEDROUTER_BASE_URL or
                https://api.trustedrouter.com/v1.
            api_key (str | Unset): The TrustedRouter API key. Can also be set via TRUSTEDROUTER_API_KEY environment
                variable.
            dimensions (int | Unset): Output dimension for the embedding (if supported by the model).
    """

    provider: TrustedRouterEmbedderConfigProvider
    model: str = "openai/text-embedding-3-small"
    url: str | Unset = UNSET
    api_key: str | Unset = UNSET
    dimensions: int | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        provider = self.provider.value

        model = self.model

        url = self.url

        api_key = self.api_key

        dimensions = self.dimensions

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "provider": provider,
                "model": model,
            }
        )
        if url is not UNSET:
            field_dict["url"] = url
        if api_key is not UNSET:
            field_dict["api_key"] = api_key
        if dimensions is not UNSET:
            field_dict["dimensions"] = dimensions

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        provider = TrustedRouterEmbedderConfigProvider(d.pop("provider"))

        model = d.pop("model")

        url = d.pop("url", UNSET)

        api_key = d.pop("api_key", UNSET)

        dimensions = d.pop("dimensions", UNSET)

        trusted_router_embedder_config = cls(
            provider=provider,
            model=model,
            url=url,
            api_key=api_key,
            dimensions=dimensions,
        )

        trusted_router_embedder_config.additional_properties = d
        return trusted_router_embedder_config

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
