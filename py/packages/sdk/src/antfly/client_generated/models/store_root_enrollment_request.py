from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define

if TYPE_CHECKING:
    from ..models.store_root_enrollment_identity import StoreRootEnrollmentIdentity
    from ..models.store_root_mldsa_87_binding import StoreRootMldsa87Binding


T = TypeVar("T", bound="StoreRootEnrollmentRequest")


@_attrs_define
class StoreRootEnrollmentRequest:
    """
    Attributes:
        identity (StoreRootEnrollmentIdentity):
        signature (str): Ed25519 proof-of-possession signature in lowercase hex.
        mldsa87 (StoreRootMldsa87Binding):
    """

    identity: StoreRootEnrollmentIdentity
    signature: str
    mldsa87: StoreRootMldsa87Binding

    def to_dict(self) -> dict[str, Any]:
        identity = self.identity.to_dict()

        signature = self.signature

        mldsa87 = self.mldsa87.to_dict()

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "identity": identity,
                "signature": signature,
                "mldsa87": mldsa87,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.store_root_enrollment_identity import StoreRootEnrollmentIdentity
        from ..models.store_root_mldsa_87_binding import StoreRootMldsa87Binding

        d = dict(src_dict)
        identity = StoreRootEnrollmentIdentity.from_dict(d.pop("identity"))

        signature = d.pop("signature")

        mldsa87 = StoreRootMldsa87Binding.from_dict(d.pop("mldsa87"))

        store_root_enrollment_request = cls(
            identity=identity,
            signature=signature,
            mldsa87=mldsa87,
        )

        return store_root_enrollment_request
