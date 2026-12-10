from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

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
        candidates (list[str] | Unset): The indexes a retriever without `index` could use (`ambiguous_semantic_index`
            and `ambiguous_text_index`); name one.
    """

    code: QueryDependencyErrorCode
    message: str
    retryable: bool
    index: str | Unset = UNSET
    candidates: list[str] | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        code = self.code.value

        message = self.message

        retryable = self.retryable

        index = self.index

        candidates: list[str] | Unset = UNSET
        if not isinstance(self.candidates, Unset):
            candidates = self.candidates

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
        if candidates is not UNSET:
            field_dict["candidates"] = candidates

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        code = QueryDependencyErrorCode(d.pop("code"))

        message = d.pop("message")

        retryable = d.pop("retryable")

        index = d.pop("index", UNSET)

        candidates = cast(list[str], d.pop("candidates", UNSET))

        query_dependency_error = cls(
            code=code,
            message=message,
            retryable=retryable,
            index=index,
            candidates=candidates,
        )

        return query_dependency_error
