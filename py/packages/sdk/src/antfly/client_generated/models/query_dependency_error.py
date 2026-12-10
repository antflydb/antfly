from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

from ..models.query_dependency_error_code import QueryDependencyErrorCode
from ..types import UNSET, Unset

T = TypeVar("T", bound="QueryDependencyError")


@_attrs_define
class QueryDependencyError:
    """A stable failure envelope for query execution policy and embedding, reranking, and decision dependencies.

    Attributes:
        code (QueryDependencyErrorCode):
        message (str):
        retryable (bool):
        index (str | Unset): The index the request named that the table does not declare (`index_not_found` only).
    """

    code: QueryDependencyErrorCode
    message: str
    retryable: bool
    index: str | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        code = self.code.value

        message = self.message

        retryable = self.retryable

        index = self.index

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "code": code,
                "message": message,
                "retryable": retryable,
            }
        )
        if index is not UNSET:
            field_dict["index"] = index

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        code = QueryDependencyErrorCode(d.pop("code"))

        message = d.pop("message")

        retryable = d.pop("retryable")

        index = d.pop("index", UNSET)

        query_dependency_error = cls(
            code=code,
            message=message,
            retryable=retryable,
            index=index,
        )

        return query_dependency_error
