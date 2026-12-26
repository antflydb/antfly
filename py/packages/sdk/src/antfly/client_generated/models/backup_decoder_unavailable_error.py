from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

from ..models.backup_decoder_unavailable_error_code import BackupDecoderUnavailableErrorCode
from ..models.backup_decoder_unavailable_error_error import BackupDecoderUnavailableErrorError

T = TypeVar("T", bound="BackupDecoderUnavailableError")


@_attrs_define
class BackupDecoderUnavailableError:
    """Backup activation needs a compatible decoder on every voter. Check voter health and versions before submitting
    another request.

        Attributes:
            code (BackupDecoderUnavailableErrorCode):
            error (BackupDecoderUnavailableErrorError):
            message (str):
    """

    code: BackupDecoderUnavailableErrorCode
    error: BackupDecoderUnavailableErrorError
    message: str

    def to_dict(self) -> dict[str, Any]:
        code = self.code.value

        error = self.error.value

        message = self.message

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "code": code,
                "error": error,
                "message": message,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        code = BackupDecoderUnavailableErrorCode(d.pop("code"))

        error = BackupDecoderUnavailableErrorError(d.pop("error"))

        message = d.pop("message")

        backup_decoder_unavailable_error = cls(
            code=code,
            error=error,
            message=message,
        )

        return backup_decoder_unavailable_error
