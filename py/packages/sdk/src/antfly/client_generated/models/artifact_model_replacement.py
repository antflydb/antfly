from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define

from ..models.artifact_model_replacement_role import ArtifactModelReplacementRole
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.model_reprocess_options import ModelReprocessOptions


T = TypeVar("T", bound="ArtifactModelReplacement")


@_attrs_define
class ArtifactModelReplacement:
    """
    Attributes:
        provider (str): Existing provider for this role.
        model (str): Provider model ID. An Antfly registry model requires a revision or an inline @ pin.
        role (ArtifactModelReplacementRole | Unset): Select an existing artifact invocation. Query-time rerankers use
            named configuration and have no stored work. Default: ArtifactModelReplacementRole.READER.
        revision (str | Unset): Registry revision, omitted for a model ID that already includes its version. Hosted
            visual descriptions require an explicit revision.
        reprocess (ModelReprocessOptions | Unset):
    """

    provider: str
    model: str
    role: ArtifactModelReplacementRole | Unset = ArtifactModelReplacementRole.READER
    revision: str | Unset = UNSET
    reprocess: ModelReprocessOptions | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        provider = self.provider

        model = self.model

        role: str | Unset = UNSET
        if not isinstance(self.role, Unset):
            role = self.role.value

        revision = self.revision

        reprocess: dict[str, Any] | Unset = UNSET
        if not isinstance(self.reprocess, Unset):
            reprocess = self.reprocess.to_dict()

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "provider": provider,
                "model": model,
            }
        )
        if role is not UNSET:
            field_dict["role"] = role
        if revision is not UNSET:
            field_dict["revision"] = revision
        if reprocess is not UNSET:
            field_dict["reprocess"] = reprocess

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.model_reprocess_options import ModelReprocessOptions

        d = dict(src_dict)
        provider = d.pop("provider")

        model = d.pop("model")

        _role = d.pop("role", UNSET)
        role: ArtifactModelReplacementRole | Unset
        if isinstance(_role, Unset):
            role = UNSET
        else:
            role = ArtifactModelReplacementRole(_role)

        revision = d.pop("revision", UNSET)

        _reprocess = d.pop("reprocess", UNSET)
        reprocess: ModelReprocessOptions | Unset
        if isinstance(_reprocess, Unset):
            reprocess = UNSET
        else:
            reprocess = ModelReprocessOptions.from_dict(_reprocess)

        artifact_model_replacement = cls(
            provider=provider,
            model=model,
            role=role,
            revision=revision,
            reprocess=reprocess,
        )

        return artifact_model_replacement
