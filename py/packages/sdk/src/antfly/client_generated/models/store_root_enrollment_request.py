from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define

from ..types import UNSET, Unset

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
        mldsa87 (StoreRootMldsa87Binding | Unset):
    """

    identity: StoreRootEnrollmentIdentity
    signature: str
    mldsa87: StoreRootMldsa87Binding | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        identity = self.identity.to_dict()

        signature = self.signature

        mldsa87: dict[str, Any] | Unset = UNSET
        if not isinstance(self.mldsa87, Unset):
            mldsa87 = self.mldsa87.to_dict()

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "identity": identity,
                "signature": signature,
            }
        )
        if mldsa87 is not UNSET:
            field_dict["mldsa87"] = mldsa87

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.store_root_enrollment_identity import StoreRootEnrollmentIdentity
        from ..models.store_root_mldsa_87_binding import StoreRootMldsa87Binding

        d = dict(src_dict)
        identity = StoreRootEnrollmentIdentity.from_dict(d.pop("identity"))

        signature = d.pop("signature")

        _mldsa87 = d.pop("mldsa87", UNSET)
        mldsa87: StoreRootMldsa87Binding | Unset
        if isinstance(_mldsa87, Unset):
            mldsa87 = UNSET
        else:
            mldsa87 = StoreRootMldsa87Binding.from_dict(_mldsa87)

        store_root_enrollment_request = cls(
            identity=identity,
            signature=signature,
            mldsa87=mldsa87,
        )

        return store_root_enrollment_request
