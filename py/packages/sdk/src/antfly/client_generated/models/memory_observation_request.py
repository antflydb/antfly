from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.memory_assertion import MemoryAssertion
    from ..models.memory_evidence import MemoryEvidence
    from ..models.memory_observation_request_entities_item import MemoryObservationRequestEntitiesItem
    from ..models.memory_observation_request_mentions_item import MemoryObservationRequestMentionsItem
    from ..models.memory_observation_request_origin_type_0 import MemoryObservationRequestOriginType0


T = TypeVar("T", bound="MemoryObservationRequest")


@_attrs_define
class MemoryObservationRequest:
    """
    Attributes:
        evidence (list[MemoryEvidence]):
        recorded_at (int | None | Unset):
        scoped_evidence_ids (bool | Unset):  Default: False.
        origin (MemoryObservationRequestOriginType0 | None | Unset):
        context_evidence_ids (list[str] | Unset):
        assertions (list[MemoryAssertion] | Unset):
        entities (list[MemoryObservationRequestEntitiesItem] | Unset):
        mentions (list[MemoryObservationRequestMentionsItem] | Unset):
    """

    evidence: list[MemoryEvidence]
    recorded_at: int | None | Unset = UNSET
    scoped_evidence_ids: bool | Unset = False
    origin: MemoryObservationRequestOriginType0 | None | Unset = UNSET
    context_evidence_ids: list[str] | Unset = UNSET
    assertions: list[MemoryAssertion] | Unset = UNSET
    entities: list[MemoryObservationRequestEntitiesItem] | Unset = UNSET
    mentions: list[MemoryObservationRequestMentionsItem] | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        from ..models.memory_observation_request_origin_type_0 import MemoryObservationRequestOriginType0

        evidence = []
        for evidence_item_data in self.evidence:
            evidence_item = evidence_item_data.to_dict()
            evidence.append(evidence_item)

        recorded_at: int | None | Unset
        if isinstance(self.recorded_at, Unset):
            recorded_at = UNSET
        else:
            recorded_at = self.recorded_at

        scoped_evidence_ids = self.scoped_evidence_ids

        origin: dict[str, Any] | None | Unset
        if isinstance(self.origin, Unset):
            origin = UNSET
        elif isinstance(self.origin, MemoryObservationRequestOriginType0):
            origin = self.origin.to_dict()
        else:
            origin = self.origin

        context_evidence_ids: list[str] | Unset = UNSET
        if not isinstance(self.context_evidence_ids, Unset):
            context_evidence_ids = self.context_evidence_ids

        assertions: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.assertions, Unset):
            assertions = []
            for assertions_item_data in self.assertions:
                assertions_item = assertions_item_data.to_dict()
                assertions.append(assertions_item)

        entities: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.entities, Unset):
            entities = []
            for entities_item_data in self.entities:
                entities_item = entities_item_data.to_dict()
                entities.append(entities_item)

        mentions: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.mentions, Unset):
            mentions = []
            for mentions_item_data in self.mentions:
                mentions_item = mentions_item_data.to_dict()
                mentions.append(mentions_item)

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "evidence": evidence,
            }
        )
        if recorded_at is not UNSET:
            field_dict["recorded_at"] = recorded_at
        if scoped_evidence_ids is not UNSET:
            field_dict["scoped_evidence_ids"] = scoped_evidence_ids
        if origin is not UNSET:
            field_dict["origin"] = origin
        if context_evidence_ids is not UNSET:
            field_dict["context_evidence_ids"] = context_evidence_ids
        if assertions is not UNSET:
            field_dict["assertions"] = assertions
        if entities is not UNSET:
            field_dict["entities"] = entities
        if mentions is not UNSET:
            field_dict["mentions"] = mentions

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.memory_assertion import MemoryAssertion
        from ..models.memory_evidence import MemoryEvidence
        from ..models.memory_observation_request_entities_item import MemoryObservationRequestEntitiesItem
        from ..models.memory_observation_request_mentions_item import MemoryObservationRequestMentionsItem
        from ..models.memory_observation_request_origin_type_0 import MemoryObservationRequestOriginType0

        d = dict(src_dict)
        evidence = []
        _evidence = d.pop("evidence")
        for evidence_item_data in _evidence:
            evidence_item = MemoryEvidence.from_dict(evidence_item_data)

            evidence.append(evidence_item)

        def _parse_recorded_at(data: object) -> int | None | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(int | None | Unset, data)

        recorded_at = _parse_recorded_at(d.pop("recorded_at", UNSET))

        scoped_evidence_ids = d.pop("scoped_evidence_ids", UNSET)

        def _parse_origin(data: object) -> MemoryObservationRequestOriginType0 | None | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                origin_type_0 = MemoryObservationRequestOriginType0.from_dict(data)

                return origin_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            return cast(MemoryObservationRequestOriginType0 | None | Unset, data)

        origin = _parse_origin(d.pop("origin", UNSET))

        context_evidence_ids = cast(list[str], d.pop("context_evidence_ids", UNSET))

        _assertions = d.pop("assertions", UNSET)
        assertions: list[MemoryAssertion] | Unset = UNSET
        if _assertions is not UNSET:
            assertions = []
            for assertions_item_data in _assertions:
                assertions_item = MemoryAssertion.from_dict(assertions_item_data)

                assertions.append(assertions_item)

        _entities = d.pop("entities", UNSET)
        entities: list[MemoryObservationRequestEntitiesItem] | Unset = UNSET
        if _entities is not UNSET:
            entities = []
            for entities_item_data in _entities:
                entities_item = MemoryObservationRequestEntitiesItem.from_dict(entities_item_data)

                entities.append(entities_item)

        _mentions = d.pop("mentions", UNSET)
        mentions: list[MemoryObservationRequestMentionsItem] | Unset = UNSET
        if _mentions is not UNSET:
            mentions = []
            for mentions_item_data in _mentions:
                mentions_item = MemoryObservationRequestMentionsItem.from_dict(mentions_item_data)

                mentions.append(mentions_item)

        memory_observation_request = cls(
            evidence=evidence,
            recorded_at=recorded_at,
            scoped_evidence_ids=scoped_evidence_ids,
            origin=origin,
            context_evidence_ids=context_evidence_ids,
            assertions=assertions,
            entities=entities,
            mentions=mentions,
        )

        return memory_observation_request
