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
    from ..models.contains_query import ContainsQuery
    from ..models.date_range_string_query import DateRangeStringQuery
    from ..models.disjunction_query import DisjunctionQuery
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


T = TypeVar("T", bound="ConjunctionQuery")


@_attrs_define
class ConjunctionQuery:
    """
    Attributes:
        conjuncts (list[AutocompleteQuery | BooleanQuery | BoolFieldQuery | BoolQuery | ConjunctionQuery | ContainsQuery
            | DateRangeStringQuery | DisjunctionQuery | DocIdQuery | EqualsQuery | FuzzyQuery | GeoBoundingBoxQuery |
            GeoBoundingPolygonQuery | GeoDistanceQuery | GeoShapeQuery | IPRangeQuery | MatchAllQuery | MatchesQuery |
            MatchNoneQuery | MatchPhraseQuery | MatchQuery | MultiMatchQuery | MultiPhraseQuery | NumericRangeQuery |
            PhraseQuery | PrefixQuery | QueryStringQuery | ReachableQuery | RegexpQuery | SimilarQuery | TermQuery |
            TermRangeQuery | WildcardQuery]):
        boost (float | None | Unset): A floating-point number used to decrease or increase the relevance scores of a
            query.
    """

    conjuncts: list[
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
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        from ..models.autocomplete_query import AutocompleteQuery
        from ..models.bool_field_query import BoolFieldQuery
        from ..models.bool_query import BoolQuery
        from ..models.boolean_query import BooleanQuery
        from ..models.contains_query import ContainsQuery
        from ..models.date_range_string_query import DateRangeStringQuery
        from ..models.disjunction_query import DisjunctionQuery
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

        conjuncts = []
        for conjuncts_item_data in self.conjuncts:
            conjuncts_item: dict[str, Any]
            if isinstance(conjuncts_item_data, EqualsQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, ContainsQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, MatchesQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, AutocompleteQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, TermQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, MatchQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, MultiMatchQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, MatchPhraseQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, PhraseQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, MultiPhraseQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, FuzzyQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, PrefixQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, RegexpQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, WildcardQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, QueryStringQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, NumericRangeQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, TermRangeQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, DateRangeStringQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, BoolQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, BooleanQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, ConjunctionQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, DisjunctionQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, MatchAllQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, MatchNoneQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, DocIdQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, BoolFieldQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, IPRangeQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, GeoBoundingBoxQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, GeoDistanceQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, GeoBoundingPolygonQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, GeoShapeQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            elif isinstance(conjuncts_item_data, ReachableQuery):
                conjuncts_item = conjuncts_item_data.to_dict()
            else:
                conjuncts_item = conjuncts_item_data.to_dict()

            conjuncts.append(conjuncts_item)

        boost: float | None | Unset
        if isinstance(self.boost, Unset):
            boost = UNSET
        else:
            boost = self.boost

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "conjuncts": conjuncts,
            }
        )
        if boost is not UNSET:
            field_dict["boost"] = boost

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.autocomplete_query import AutocompleteQuery
        from ..models.bool_field_query import BoolFieldQuery
        from ..models.bool_query import BoolQuery
        from ..models.boolean_query import BooleanQuery
        from ..models.contains_query import ContainsQuery
        from ..models.date_range_string_query import DateRangeStringQuery
        from ..models.disjunction_query import DisjunctionQuery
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
        conjuncts = []
        _conjuncts = d.pop("conjuncts")
        for conjuncts_item_data in _conjuncts:

            def _parse_conjuncts_item(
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

            conjuncts_item = _parse_conjuncts_item(conjuncts_item_data)

            conjuncts.append(conjuncts_item)

        def _parse_boost(data: object) -> float | None | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(float | None | Unset, data)

        boost = _parse_boost(d.pop("boost", UNSET))

        conjunction_query = cls(
            conjuncts=conjuncts,
            boost=boost,
        )

        conjunction_query.additional_properties = d
        return conjunction_query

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
