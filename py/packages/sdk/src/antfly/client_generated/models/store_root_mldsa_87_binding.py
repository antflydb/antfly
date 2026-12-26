from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

T = TypeVar("T", bound="StoreRootMldsa87Binding")


@_attrs_define
class StoreRootMldsa87Binding:
    """
    Attributes:
        public_key (str):
        signature (str):
    """

    public_key: str
    signature: str

    def to_dict(self) -> dict[str, Any]:
        public_key = self.public_key

        signature = self.signature

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "public_key": public_key,
                "signature": signature,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        public_key = d.pop("public_key")

        signature = d.pop("signature")

        store_root_mldsa_87_binding = cls(
            public_key=public_key,
            signature=signature,
        )

        return store_root_mldsa_87_binding
