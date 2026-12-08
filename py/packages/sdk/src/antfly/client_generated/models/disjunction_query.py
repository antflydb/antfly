from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.autocomplete_query import AutocompleteQuery
    from ..models.bool_field_query import BoolFieldQuery
    from ..models.bool_query import BoolQuery
    from ..models.boolean_query import BooleanQuery
    from ..models.conjunction_query import ConjunctionQuery
    from ..models.contains_query import ContainsQuery
    from ..models.date_range_string_query import DateRangeStringQuery
    from ..models.doc_id_query import DocIdQuery
    from ..models.equals_query import EqualsQuery
    from ..models.fuzzy_query import FuzzyQuery
    from ..models.geo_bounding_box_query import GeoBoundingBoxQuery
    from ..models.geo_bounding_polygon_query import GeoBoundingPolygonQuery
    from ..models.geo_distance_query import GeoDistanceQuery
    from ..models.geo_shape_query import GeoShapeQuery
    from ..models.ip_range_query import IPRangeQuery
    from ..models.match_all_query import MatchAllQuery
    from ..models.match_none_query import MatchNoneQuery
    from ..models.match_phrase_query import MatchPhraseQuery
    from ..models.match_query import MatchQuery
    from ..models.matches_query import MatchesQuery
    from ..models.multi_match_query import MultiMatchQuery
    from ..models.multi_phrase_query import MultiPhraseQuery
    from ..models.numeric_range_query import NumericRangeQuery
    from ..models.phrase_query import PhraseQuery
    from ..models.prefix_query import PrefixQuery
    from ..models.query_string_query import QueryStringQuery
    from ..models.reachable_query import ReachableQuery
    from ..models.regexp_query import RegexpQuery
    from ..models.similar_query import SimilarQuery
    from ..models.term_query import TermQuery
    from ..models.term_range_query import TermRangeQuery
    from ..models.wildcard_query import WildcardQuery


T = TypeVar("T", bound="DisjunctionQuery")


@_attrs_define
class DisjunctionQuery:
    """
    Attributes:
        disjuncts (list[AutocompleteQuery | BooleanQuery | BoolFieldQuery | BoolQuery | ConjunctionQuery | ContainsQuery
            | DateRangeStringQuery | DisjunctionQuery | DocIdQuery | EqualsQuery | FuzzyQuery | GeoBoundingBoxQuery |
            GeoBoundingPolygonQuery | GeoDistanceQuery | GeoShapeQuery | IPRangeQuery | MatchAllQuery | MatchesQuery |
            MatchNoneQuery | MatchPhraseQuery | MatchQuery | MultiMatchQuery | MultiPhraseQuery | NumericRangeQuery |
            PhraseQuery | PrefixQuery | QueryStringQuery | ReachableQuery | RegexpQuery | SimilarQuery | TermQuery |
            TermRangeQuery | WildcardQuery]):
        boost (float | None | Unset): A floating-point number used to decrease or increase the relevance scores of a
            query.
        min_ (int | Unset): Minimum number of disjuncts that must match. Omit for conventional disjunction semantics;
            set to 0 to make a pure disjunction optional.
    """

    disjuncts: list[
        AutocompleteQuery
        | BooleanQuery
        | BoolFieldQuery
        | BoolQuery
        | ConjunctionQuery
        | ContainsQuery
        | DateRangeStringQuery
        | DisjunctionQuery
        | DocIdQuery
        | EqualsQuery
        | FuzzyQuery
        | GeoBoundingBoxQuery
        | GeoBoundingPolygonQuery
        | GeoDistanceQuery
        | GeoShapeQuery
        | IPRangeQuery
        | MatchAllQuery
        | MatchesQuery
        | MatchNoneQuery
        | MatchPhraseQuery
        | MatchQuery
        | MultiMatchQuery
        | MultiPhraseQuery
        | NumericRangeQuery
        | PhraseQuery
        | PrefixQuery
        | QueryStringQuery
        | ReachableQuery
        | RegexpQuery
        | SimilarQuery
        | TermQuery
        | TermRangeQuery
        | WildcardQuery
    ]
    boost: float | None | Unset = UNSET
    min_: int | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        from ..models.autocomplete_query import AutocompleteQuery
        from ..models.bool_field_query import BoolFieldQuery
        from ..models.bool_query import BoolQuery
        from ..models.boolean_query import BooleanQuery
        from ..models.conjunction_query import ConjunctionQuery
        from ..models.contains_query import ContainsQuery
        from ..models.date_range_string_query import DateRangeStringQuery
        from ..models.doc_id_query import DocIdQuery
        from ..models.equals_query import EqualsQuery
        from ..models.fuzzy_query import FuzzyQuery
        from ..models.geo_bounding_box_query import GeoBoundingBoxQuery
        from ..models.geo_bounding_polygon_query import GeoBoundingPolygonQuery
        from ..models.geo_distance_query import GeoDistanceQuery
        from ..models.geo_shape_query import GeoShapeQuery
        from ..models.ip_range_query import IPRangeQuery
        from ..models.match_all_query import MatchAllQuery
        from ..models.match_none_query import MatchNoneQuery
        from ..models.match_phrase_query import MatchPhraseQuery
        from ..models.match_query import MatchQuery
        from ..models.matches_query import MatchesQuery
        from ..models.multi_match_query import MultiMatchQuery
        from ..models.multi_phrase_query import MultiPhraseQuery
        from ..models.numeric_range_query import NumericRangeQuery
        from ..models.phrase_query import PhraseQuery
        from ..models.prefix_query import PrefixQuery
        from ..models.query_string_query import QueryStringQuery
        from ..models.reachable_query import ReachableQuery
        from ..models.regexp_query import RegexpQuery
        from ..models.term_query import TermQuery
        from ..models.term_range_query import TermRangeQuery
        from ..models.wildcard_query import WildcardQuery

        disjuncts = []
        for disjuncts_item_data in self.disjuncts:
            disjuncts_item: dict[str, Any]
            if isinstance(disjuncts_item_data, EqualsQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, ContainsQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, MatchesQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, AutocompleteQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, TermQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, MatchQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, MultiMatchQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, MatchPhraseQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, PhraseQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, MultiPhraseQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, FuzzyQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, PrefixQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, RegexpQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, WildcardQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, QueryStringQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, NumericRangeQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, TermRangeQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, DateRangeStringQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, BoolQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, BooleanQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, ConjunctionQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, DisjunctionQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, MatchAllQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, MatchNoneQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, DocIdQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, BoolFieldQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, IPRangeQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, GeoBoundingBoxQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, GeoDistanceQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, GeoBoundingPolygonQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, GeoShapeQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            elif isinstance(disjuncts_item_data, ReachableQuery):
                disjuncts_item = disjuncts_item_data.to_dict()
            else:
                disjuncts_item = disjuncts_item_data.to_dict()

            disjuncts.append(disjuncts_item)

        boost: float | None | Unset
        if isinstance(self.boost, Unset):
            boost = UNSET
        else:
            boost = self.boost

        min_ = self.min_

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "disjuncts": disjuncts,
            }
        )
        if boost is not UNSET:
            field_dict["boost"] = boost
        if min_ is not UNSET:
            field_dict["min"] = min_

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.autocomplete_query import AutocompleteQuery
        from ..models.bool_field_query import BoolFieldQuery
        from ..models.bool_query import BoolQuery
        from ..models.boolean_query import BooleanQuery
        from ..models.conjunction_query import ConjunctionQuery
        from ..models.contains_query import ContainsQuery
        from ..models.date_range_string_query import DateRangeStringQuery
        from ..models.doc_id_query import DocIdQuery
        from ..models.equals_query import EqualsQuery
        from ..models.fuzzy_query import FuzzyQuery
        from ..models.geo_bounding_box_query import GeoBoundingBoxQuery
        from ..models.geo_bounding_polygon_query import GeoBoundingPolygonQuery
        from ..models.geo_distance_query import GeoDistanceQuery
        from ..models.geo_shape_query import GeoShapeQuery
        from ..models.ip_range_query import IPRangeQuery
        from ..models.match_all_query import MatchAllQuery
        from ..models.match_none_query import MatchNoneQuery
        from ..models.match_phrase_query import MatchPhraseQuery
        from ..models.match_query import MatchQuery
        from ..models.matches_query import MatchesQuery
        from ..models.multi_match_query import MultiMatchQuery
        from ..models.multi_phrase_query import MultiPhraseQuery
        from ..models.numeric_range_query import NumericRangeQuery
        from ..models.phrase_query import PhraseQuery
        from ..models.prefix_query import PrefixQuery
        from ..models.query_string_query import QueryStringQuery
        from ..models.reachable_query import ReachableQuery
        from ..models.regexp_query import RegexpQuery
        from ..models.similar_query import SimilarQuery
        from ..models.term_query import TermQuery
        from ..models.term_range_query import TermRangeQuery
        from ..models.wildcard_query import WildcardQuery

        d = dict(src_dict)
        disjuncts = []
        _disjuncts = d.pop("disjuncts")
        for disjuncts_item_data in _disjuncts:

            def _parse_disjuncts_item(
                data: object,
            ) -> (
                AutocompleteQuery
                | BooleanQuery
                | BoolFieldQuery
                | BoolQuery
                | ConjunctionQuery
                | ContainsQuery
                | DateRangeStringQuery
                | DisjunctionQuery
                | DocIdQuery
                | EqualsQuery
                | FuzzyQuery
                | GeoBoundingBoxQuery
                | GeoBoundingPolygonQuery
                | GeoDistanceQuery
                | GeoShapeQuery
                | IPRangeQuery
                | MatchAllQuery
                | MatchesQuery
                | MatchNoneQuery
                | MatchPhraseQuery
                | MatchQuery
                | MultiMatchQuery
                | MultiPhraseQuery
                | NumericRangeQuery
                | PhraseQuery
                | PrefixQuery
                | QueryStringQuery
                | ReachableQuery
                | RegexpQuery
                | SimilarQuery
                | TermQuery
                | TermRangeQuery
                | WildcardQuery
            ):
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_0 = EqualsQuery.from_dict(data)

                    return componentsschemas_query_type_0
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_1 = ContainsQuery.from_dict(data)

                    return componentsschemas_query_type_1
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_2 = MatchesQuery.from_dict(data)

                    return componentsschemas_query_type_2
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_3 = AutocompleteQuery.from_dict(data)

                    return componentsschemas_query_type_3
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_4 = TermQuery.from_dict(data)

                    return componentsschemas_query_type_4
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_5 = MatchQuery.from_dict(data)

                    return componentsschemas_query_type_5
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_6 = MultiMatchQuery.from_dict(data)

                    return componentsschemas_query_type_6
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_7 = MatchPhraseQuery.from_dict(data)

                    return componentsschemas_query_type_7
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_8 = PhraseQuery.from_dict(data)

                    return componentsschemas_query_type_8
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_9 = MultiPhraseQuery.from_dict(data)

                    return componentsschemas_query_type_9
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_10 = FuzzyQuery.from_dict(data)

                    return componentsschemas_query_type_10
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_11 = PrefixQuery.from_dict(data)

                    return componentsschemas_query_type_11
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_12 = RegexpQuery.from_dict(data)

                    return componentsschemas_query_type_12
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_13 = WildcardQuery.from_dict(data)

                    return componentsschemas_query_type_13
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_14 = QueryStringQuery.from_dict(data)

                    return componentsschemas_query_type_14
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_15 = NumericRangeQuery.from_dict(data)

                    return componentsschemas_query_type_15
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_16 = TermRangeQuery.from_dict(data)

                    return componentsschemas_query_type_16
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_17 = DateRangeStringQuery.from_dict(data)

                    return componentsschemas_query_type_17
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_18 = BoolQuery.from_dict(data)

                    return componentsschemas_query_type_18
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_19 = BooleanQuery.from_dict(data)

                    return componentsschemas_query_type_19
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_20 = ConjunctionQuery.from_dict(data)

                    return componentsschemas_query_type_20
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_21 = DisjunctionQuery.from_dict(data)

                    return componentsschemas_query_type_21
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_22 = MatchAllQuery.from_dict(data)

                    return componentsschemas_query_type_22
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_23 = MatchNoneQuery.from_dict(data)

                    return componentsschemas_query_type_23
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_24 = DocIdQuery.from_dict(data)

                    return componentsschemas_query_type_24
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_25 = BoolFieldQuery.from_dict(data)

                    return componentsschemas_query_type_25
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_26 = IPRangeQuery.from_dict(data)

                    return componentsschemas_query_type_26
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_27 = GeoBoundingBoxQuery.from_dict(data)

                    return componentsschemas_query_type_27
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_28 = GeoDistanceQuery.from_dict(data)

                    return componentsschemas_query_type_28
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_29 = GeoBoundingPolygonQuery.from_dict(data)

                    return componentsschemas_query_type_29
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_30 = GeoShapeQuery.from_dict(data)

                    return componentsschemas_query_type_30
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_query_type_31 = ReachableQuery.from_dict(data)

                    return componentsschemas_query_type_31
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_32 = SimilarQuery.from_dict(data)

                return componentsschemas_query_type_32

            disjuncts_item = _parse_disjuncts_item(disjuncts_item_data)

            disjuncts.append(disjuncts_item)

        def _parse_boost(data: object) -> float | None | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(float | None | Unset, data)

        boost = _parse_boost(d.pop("boost", UNSET))

        min_ = d.pop("min", UNSET)

        disjunction_query = cls(
            disjuncts=disjuncts,
            boost=boost,
            min_=min_,
        )

        disjunction_query.additional_properties = d
        return disjunction_query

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
