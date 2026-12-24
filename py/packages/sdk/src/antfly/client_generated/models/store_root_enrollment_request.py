from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.store_root_enrollment_identity import StoreRootEnrollmentIdentity


T = TypeVar("T", bound="StoreRootEnrollmentRequest")


@_attrs_define
class StoreRootEnrollmentRequest:
    """
    Attributes:
        identity (StoreRootEnrollmentIdentity):
        signature (str): Ed25519 proof-of-possession signature in lowercase hex.
        replaces_root (str | Unset): Decimal u128 incarnation of the former root to fence. The replacement proof binds
            this incarnation to the new root.
    """

    identity: StoreRootEnrollmentIdentity
    signature: str
    replaces_root: str | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        identity = self.identity.to_dict()

        signature = self.signature

        replaces_root = self.replaces_root

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "identity": identity,
                "signature": signature,
            }
        )
        if replaces_root is not UNSET:
            field_dict["replaces_root"] = replaces_root

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.store_root_enrollment_identity import StoreRootEnrollmentIdentity

        d = dict(src_dict)
        identity = StoreRootEnrollmentIdentity.from_dict(d.pop("identity"))

        signature = d.pop("signature")

        replaces_root = d.pop("replaces_root", UNSET)

        store_root_enrollment_request = cls(
            identity=identity,
            signature=signature,
            replaces_root=replaces_root,
        )

        return store_root_enrollment_request
