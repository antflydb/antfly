from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.memory_inspection_state_config import MemoryInspectionStateConfig
    from ..models.memory_inspection_state_pending_config_type_0 import MemoryInspectionStatePendingConfigType0
    from ..models.memory_inspection_state_recall_index_type_0 import MemoryInspectionStateRecallIndexType0


T = TypeVar("T", bound="MemoryInspectionState")


@_attrs_define
class MemoryInspectionState:
    """
    Attributes:
        database (str):
        namespace (str):
        space (str):
        config (MemoryInspectionStateConfig):
        pending_config (MemoryInspectionStatePendingConfigType0 | None):
        revision (int):
        owner (str):
        created_at (int):
        table_id (int | Unset):  Default: 0.
        recall_index (MemoryInspectionStateRecallIndexType0 | None | Unset):
    """

    database: str
    namespace: str
    space: str
    config: MemoryInspectionStateConfig
    pending_config: MemoryInspectionStatePendingConfigType0 | None
    revision: int
    owner: str
    created_at: int
    table_id: int | Unset = 0
    recall_index: MemoryInspectionStateRecallIndexType0 | None | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        from ..models.memory_inspection_state_pending_config_type_0 import MemoryInspectionStatePendingConfigType0
        from ..models.memory_inspection_state_recall_index_type_0 import MemoryInspectionStateRecallIndexType0

        database = self.database

        namespace = self.namespace

        space = self.space

        config = self.config.to_dict()

        pending_config: dict[str, Any] | None
        if isinstance(self.pending_config, MemoryInspectionStatePendingConfigType0):
            pending_config = self.pending_config.to_dict()
        else:
            pending_config = self.pending_config

        revision = self.revision

        owner = self.owner

        created_at = self.created_at

        table_id = self.table_id

        recall_index: dict[str, Any] | None | Unset
        if isinstance(self.recall_index, Unset):
            recall_index = UNSET
        elif isinstance(self.recall_index, MemoryInspectionStateRecallIndexType0):
            recall_index = self.recall_index.to_dict()
        else:
            recall_index = self.recall_index

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "database": database,
                "namespace": namespace,
                "space": space,
                "config": config,
                "pending_config": pending_config,
                "revision": revision,
                "owner": owner,
                "created_at": created_at,
            }
        )
        if table_id is not UNSET:
            field_dict["table_id"] = table_id
        if recall_index is not UNSET:
            field_dict["recall_index"] = recall_index

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.memory_inspection_state_config import MemoryInspectionStateConfig
        from ..models.memory_inspection_state_pending_config_type_0 import MemoryInspectionStatePendingConfigType0
        from ..models.memory_inspection_state_recall_index_type_0 import MemoryInspectionStateRecallIndexType0

        d = dict(src_dict)
        database = d.pop("database")

        namespace = d.pop("namespace")

        space = d.pop("space")

        config = MemoryInspectionStateConfig.from_dict(d.pop("config"))

        def _parse_pending_config(data: object) -> MemoryInspectionStatePendingConfigType0 | None:
            if data is None:
                return data
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                pending_config_type_0 = MemoryInspectionStatePendingConfigType0.from_dict(data)

                return pending_config_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            return cast(MemoryInspectionStatePendingConfigType0 | None, data)

        pending_config = _parse_pending_config(d.pop("pending_config"))

        revision = d.pop("revision")

        owner = d.pop("owner")

        created_at = d.pop("created_at")

        table_id = d.pop("table_id", UNSET)

        def _parse_recall_index(data: object) -> MemoryInspectionStateRecallIndexType0 | None | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                recall_index_type_0 = MemoryInspectionStateRecallIndexType0.from_dict(data)

                return recall_index_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            return cast(MemoryInspectionStateRecallIndexType0 | None | Unset, data)

        recall_index = _parse_recall_index(d.pop("recall_index", UNSET))

        memory_inspection_state = cls(
            database=database,
            namespace=namespace,
            space=space,
            config=config,
            pending_config=pending_config,
            revision=revision,
            owner=owner,
            created_at=created_at,
            table_id=table_id,
            recall_index=recall_index,
        )

        return memory_inspection_state
