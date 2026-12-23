from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.document_artifact_table_reprocess_request_reasons_item import (
    DocumentArtifactTableReprocessRequestReasonsItem,
)
from ..models.document_artifact_table_reprocess_request_selection import DocumentArtifactTableReprocessRequestSelection
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.document_artifact_reprocess_shard_cursor import DocumentArtifactReprocessShardCursor


T = TypeVar("T", bound="DocumentArtifactTableReprocessRequest")


@_attrs_define
class DocumentArtifactTableReprocessRequest:
    """Bounded request for reprocessing a derived artifact across source rows in key order.

    Attributes:
        dry_run (bool | Unset): With needs_review, inspect retained quality evidence without scheduling work or calling
            inference. Default: False.
        reasons (list[DocumentArtifactTableReprocessRequestReasonsItem] | Unset): Select pages matching any reason. Only
            valid for needs_review.
        selection (DocumentArtifactTableReprocessRequestSelection | Unset): all explicitly regenerates selected source
            records, including accepted artifacts. incomplete selects only missing or incomplete document_extraction
            artifacts, including converged manifests with failed OCR pages. Complete accepted results are skipped.
            needs_review selects compatible completed PDFs with retained OCR pages flagged for review. page_digests
            republishes completed PDF pages without inference after verifying the original PDF digest and all stored page
            identities. Use it for legacy pages missing source_sha256. Other producer kinds reject selective repair.
            Selection and cursors are retained by durable jobs. Acceptance does not certify inference completion. Default:
            DocumentArtifactTableReprocessRequestSelection.ALL.
        exact_key (str | Unset): Restrict this pass to one nonempty source key. Cannot be combined with range bounds or
            shard cursors. A missing key scans zero rows.
        from_key (str | Unset): Exclusive lower bound source document key. Use the prior response next_key to continue.
            Default: ''.
        to_key (str | Unset): Inclusive upper bound source document key, or empty for the end of the table/range.
            Default: ''.
        limit (int | Unset): Maximum source rows to scan per shard-local repair pass. Zero uses the server default.
            Default: 100.
        shard_cursors (list[DocumentArtifactReprocessShardCursor] | Unset): Per-shard continuation cursors returned by a
            prior response. When present, distributed repair resumes exactly these shard-local cursors instead of resolving
            a fresh global key span.
    """

    dry_run: bool | Unset = False
    reasons: list[DocumentArtifactTableReprocessRequestReasonsItem] | Unset = UNSET
    selection: DocumentArtifactTableReprocessRequestSelection | Unset = (
        DocumentArtifactTableReprocessRequestSelection.ALL
    )
    exact_key: str | Unset = UNSET
    from_key: str | Unset = ""
    to_key: str | Unset = ""
    limit: int | Unset = 100
    shard_cursors: list[DocumentArtifactReprocessShardCursor] | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        dry_run = self.dry_run

        reasons: list[str] | Unset = UNSET
        if not isinstance(self.reasons, Unset):
            reasons = []
            for reasons_item_data in self.reasons:
                reasons_item = reasons_item_data.value
                reasons.append(reasons_item)

        selection: str | Unset = UNSET
        if not isinstance(self.selection, Unset):
            selection = self.selection.value

        exact_key = self.exact_key

        from_key = self.from_key

        to_key = self.to_key

        limit = self.limit

        shard_cursors: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.shard_cursors, Unset):
            shard_cursors = []
            for shard_cursors_item_data in self.shard_cursors:
                shard_cursors_item = shard_cursors_item_data.to_dict()
                shard_cursors.append(shard_cursors_item)

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if dry_run is not UNSET:
            field_dict["dry_run"] = dry_run
        if reasons is not UNSET:
            field_dict["reasons"] = reasons
        if selection is not UNSET:
            field_dict["selection"] = selection
        if exact_key is not UNSET:
            field_dict["exact_key"] = exact_key
        if from_key is not UNSET:
            field_dict["from_key"] = from_key
        if to_key is not UNSET:
            field_dict["to_key"] = to_key
        if limit is not UNSET:
            field_dict["limit"] = limit
        if shard_cursors is not UNSET:
            field_dict["shard_cursors"] = shard_cursors

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.document_artifact_reprocess_shard_cursor import DocumentArtifactReprocessShardCursor

        d = dict(src_dict)
        dry_run = d.pop("dry_run", UNSET)

        _reasons = d.pop("reasons", UNSET)
        reasons: list[DocumentArtifactTableReprocessRequestReasonsItem] | Unset = UNSET
        if _reasons is not UNSET:
            reasons = []
            for reasons_item_data in _reasons:
                reasons_item = DocumentArtifactTableReprocessRequestReasonsItem(reasons_item_data)

                reasons.append(reasons_item)

        _selection = d.pop("selection", UNSET)
        selection: DocumentArtifactTableReprocessRequestSelection | Unset
        if isinstance(_selection, Unset):
            selection = UNSET
        else:
            selection = DocumentArtifactTableReprocessRequestSelection(_selection)

        exact_key = d.pop("exact_key", UNSET)

        from_key = d.pop("from_key", UNSET)

        to_key = d.pop("to_key", UNSET)

        limit = d.pop("limit", UNSET)

        _shard_cursors = d.pop("shard_cursors", UNSET)
        shard_cursors: list[DocumentArtifactReprocessShardCursor] | Unset = UNSET
        if _shard_cursors is not UNSET:
            shard_cursors = []
            for shard_cursors_item_data in _shard_cursors:
                shard_cursors_item = DocumentArtifactReprocessShardCursor.from_dict(shard_cursors_item_data)

                shard_cursors.append(shard_cursors_item)

        document_artifact_table_reprocess_request = cls(
            dry_run=dry_run,
            reasons=reasons,
            selection=selection,
            exact_key=exact_key,
            from_key=from_key,
            to_key=to_key,
            limit=limit,
            shard_cursors=shard_cursors,
        )

        document_artifact_table_reprocess_request.additional_properties = d
        return document_artifact_table_reprocess_request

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
