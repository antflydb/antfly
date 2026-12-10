from __future__ import annotations

import datetime
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field
from dateutil.parser import isoparse

from ..models.aggregation_type import AggregationType
from ..models.calendar_interval import CalendarInterval
from ..models.cardinality_mode import CardinalityMode
from ..models.distance_unit import DistanceUnit
from ..models.significance_algorithm import SignificanceAlgorithm
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.aggregation_date_range import AggregationDateRange
    from ..models.aggregation_range import AggregationRange
    from ..models.aggregation_request_date_bounds import AggregationRequestDateBounds
    from ..models.aggregation_request_sub_aggregations import AggregationRequestSubAggregations
    from ..models.algebraic_aggregation_join import AlgebraicAggregationJoin
    from ..models.autocomplete_query import AutocompleteQuery
    from ..models.bool_field_query import BoolFieldQuery
    from ..models.bool_query import BoolQuery
    from ..models.boolean_query import BooleanQuery
    from ..models.conjunction_query import ConjunctionQuery
    from ..models.contains_query import ContainsQuery
    from ..models.date_range_string_query import DateRangeStringQuery
    from ..models.disjunction_query import DisjunctionQuery
    from ..models.distance_range import DistanceRange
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


T = TypeVar("T", bound="AggregationRequest")


@_attrs_define
class AggregationRequest:
    """
    Attributes:
        type_ (AggregationType): Type of aggregation to compute:
            - Metrics: sum, avg, min, max, count, sumsquares, stats, cardinality
            - Bucketing: terms, range, date_range, histogram, date_histogram
            - Geo: geohash_grid, geo_distance
            - Analytics: significant_terms
        from_ (str | Unset): Relation a top-level aggregation reads, like a CTE name:
            `$matches` (default for field aggregations), every document the request
            matches; `$candidates` (default for `_computed.<name>` aggregations, which
            also accept `$hits`), the candidate window the rerank stages and
            `post_filter` see; `$fused`, the fused window before reranking; `$hits`, the returned
            page; `$retrievers.<name>`, one retriever's list; `$graph.<name>`, the
            nodes a graph operation returned in this table. Every aggregation type
            works over every relation.
        field (str | Unset): Field to aggregate on. Required unless `fields` is supplied for a multi-field terms
            aggregation.
        mode (CardinalityMode | Unset): Exact-vs-approximate selection for a cardinality aggregation:
            - auto: use a materialized HyperLogLog sketch when one applies and is
              current, else an exact distinct scan (default).
            - exact: always compute an exact distinct count.
            - approximate: require a matching sketch; error if none applies.
        fields (list[str] | Unset): Ordered field list for multi-field terms aggregations. Each bucket key is a JSON
            string containing the serialized value array in the same order; clients should parse bucket.key as JSON.
        exclude_null (bool | Unset): Exclude explicit nulls from terms grouping keys (including array elements). Missing
            fields are always skipped. Series helpers enable this so scan, temporal indexes, and SQL use the same non-null
            dimension model. Default: False.
        size (int | Unset): Maximum number of buckets to return (for bucketing aggregations) Example: 10.
        ranges (list[AggregationRange] | Unset): Ranges for range aggregations
        date_ranges (list[AggregationDateRange] | Unset): Date ranges for date_range aggregations
        interval (float | Unset): Fixed interval for histogram aggregations
        date_bounds (AggregationRequestDateBounds | Unset): Explicit half-open RFC3339 extent for date_histogram empty
            buckets. Does not filter documents; use a matching date range filter. Limited to 10000 buckets per histogram and
            100000 generated cells (buckets plus metrics) per request. Only scalar metric sub-aggregations are supported
            with these bounds.
        fixed_interval (str | Unset): Positive elapsed duration for date_histogram (for example 30s, 5m, 1h30m).
            Mutually exclusive with calendar_interval. Nanosecond precision; UTC epoch alignment by default.
        bucket_origin (datetime.datetime | Unset): RFC3339 alignment origin for fixed_interval. Calendar buckets use
            calendar boundaries and reject this field.
        calendar_interval (CalendarInterval | Unset): Calendar-aware interval for date_histogram aggregations
        origin (str | Unset): Origin for geohash_grid aggregation (format: "lat,lon")
            Example: "37.7749,-122.4194"
        precision (int | Unset): Geohash precision (1-12) for geohash_grid aggregations
        distance_ranges (list[DistanceRange] | Unset): Distance ranges for geo_distance aggregations
        unit (DistanceUnit | Unset): Distance unit for geo aggregations:
            - m: meters
            - km: kilometers
            - mi: miles
            - ft: feet
            - yd: yards
        min_doc_count (int | Unset): Minimum document count for a bucket to be included Example: 1.
        background_filter (AutocompleteQuery | BooleanQuery | BoolFieldQuery | BoolQuery | ConjunctionQuery |
            ContainsQuery | DateRangeStringQuery | DisjunctionQuery | DocIdQuery | EqualsQuery | FuzzyQuery |
            GeoBoundingBoxQuery | GeoBoundingPolygonQuery | GeoDistanceQuery | GeoShapeQuery | IPRangeQuery | MatchAllQuery
            | MatchesQuery | MatchNoneQuery | MatchPhraseQuery | MatchQuery | MultiMatchQuery | MultiPhraseQuery |
            NumericRangeQuery | PhraseQuery | PrefixQuery | QueryStringQuery | ReachableQuery | RegexpQuery | SimilarQuery |
            TermQuery | TermRangeQuery | Unset | WildcardQuery):
        algorithm (SignificanceAlgorithm | Unset): Algorithm for computing term significance:
            - jlh: JLH algorithm (default)
            - mutual_information: Mutual Information
            - chi_squared: Chi-squared test
            - percentage: Simple percentage comparison
        algebraic_join (AlgebraicAggregationJoin | Unset):
        sub_aggregations (AggregationRequestSubAggregations | Unset): Nested sub-aggregations
    """

    type_: AggregationType
    from_: str | Unset = _attrs_field(default=UNSET, kw_only=True)
    field: str | Unset = UNSET
    mode: CardinalityMode | Unset = UNSET
    fields: list[str] | Unset = UNSET
    exclude_null: bool | Unset = False
    size: int | Unset = UNSET
    ranges: list[AggregationRange] | Unset = UNSET
    date_ranges: list[AggregationDateRange] | Unset = UNSET
    interval: float | Unset = UNSET
    date_bounds: AggregationRequestDateBounds | Unset = UNSET
    fixed_interval: str | Unset = UNSET
    bucket_origin: datetime.datetime | Unset = UNSET
    calendar_interval: CalendarInterval | Unset = UNSET
    origin: str | Unset = UNSET
    precision: int | Unset = UNSET
    distance_ranges: list[DistanceRange] | Unset = UNSET
    unit: DistanceUnit | Unset = UNSET
    min_doc_count: int | Unset = UNSET
    background_filter: (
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
        | Unset
        | WildcardQuery
    ) = UNSET
    algorithm: SignificanceAlgorithm | Unset = UNSET
    algebraic_join: AlgebraicAggregationJoin | Unset = UNSET
    sub_aggregations: AggregationRequestSubAggregations | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        from ..models.autocomplete_query import AutocompleteQuery
        from ..models.bool_field_query import BoolFieldQuery
        from ..models.bool_query import BoolQuery
        from ..models.boolean_query import BooleanQuery
        from ..models.conjunction_query import ConjunctionQuery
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

        type_ = self.type_.value

        from_ = self.from_

        field = self.field

        mode: str | Unset = UNSET
        if not isinstance(self.mode, Unset):
            mode = self.mode.value

        fields: list[str] | Unset = UNSET
        if not isinstance(self.fields, Unset):
            fields = self.fields

        exclude_null = self.exclude_null

        size = self.size

        ranges: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.ranges, Unset):
            ranges = []
            for ranges_item_data in self.ranges:
                ranges_item = ranges_item_data.to_dict()
                ranges.append(ranges_item)

        date_ranges: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.date_ranges, Unset):
            date_ranges = []
            for date_ranges_item_data in self.date_ranges:
                date_ranges_item = date_ranges_item_data.to_dict()
                date_ranges.append(date_ranges_item)

        interval = self.interval

        date_bounds: dict[str, Any] | Unset = UNSET
        if not isinstance(self.date_bounds, Unset):
            date_bounds = self.date_bounds.to_dict()

        fixed_interval = self.fixed_interval

        bucket_origin: str | Unset = UNSET
        if not isinstance(self.bucket_origin, Unset):
            bucket_origin = self.bucket_origin.isoformat()

        calendar_interval: str | Unset = UNSET
        if not isinstance(self.calendar_interval, Unset):
            calendar_interval = self.calendar_interval.value

        origin = self.origin

        precision = self.precision

        distance_ranges: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.distance_ranges, Unset):
            distance_ranges = []
            for distance_ranges_item_data in self.distance_ranges:
                distance_ranges_item = distance_ranges_item_data.to_dict()
                distance_ranges.append(distance_ranges_item)

        unit: str | Unset = UNSET
        if not isinstance(self.unit, Unset):
            unit = self.unit.value

        min_doc_count = self.min_doc_count

        background_filter: dict[str, Any] | Unset
        if isinstance(self.background_filter, Unset):
            background_filter = UNSET
        elif isinstance(self.background_filter, EqualsQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, ContainsQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, MatchesQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, AutocompleteQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, TermQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, MatchQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, MultiMatchQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, MatchPhraseQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, PhraseQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, MultiPhraseQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, FuzzyQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, PrefixQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, RegexpQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, WildcardQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, QueryStringQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, NumericRangeQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, TermRangeQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, DateRangeStringQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, BoolQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, BooleanQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, ConjunctionQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, DisjunctionQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, MatchAllQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, MatchNoneQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, DocIdQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, BoolFieldQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, IPRangeQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, GeoBoundingBoxQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, GeoDistanceQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, GeoBoundingPolygonQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, GeoShapeQuery):
            background_filter = self.background_filter.to_dict()
        elif isinstance(self.background_filter, ReachableQuery):
            background_filter = self.background_filter.to_dict()
        else:
            background_filter = self.background_filter.to_dict()

        algorithm: str | Unset = UNSET
        if not isinstance(self.algorithm, Unset):
            algorithm = self.algorithm.value

        algebraic_join: dict[str, Any] | Unset = UNSET
        if not isinstance(self.algebraic_join, Unset):
            algebraic_join = self.algebraic_join.to_dict()

        sub_aggregations: dict[str, Any] | Unset = UNSET
        if not isinstance(self.sub_aggregations, Unset):
            sub_aggregations = self.sub_aggregations.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "type": type_,
            }
        )
        if from_ is not UNSET:
            field_dict["from"] = from_
        if field is not UNSET:
            field_dict["field"] = field
        if mode is not UNSET:
            field_dict["mode"] = mode
        if fields is not UNSET:
            field_dict["fields"] = fields
        if exclude_null is not UNSET:
            field_dict["exclude_null"] = exclude_null
        if size is not UNSET:
            field_dict["size"] = size
        if ranges is not UNSET:
            field_dict["ranges"] = ranges
        if date_ranges is not UNSET:
            field_dict["date_ranges"] = date_ranges
        if interval is not UNSET:
            field_dict["interval"] = interval
        if date_bounds is not UNSET:
            field_dict["date_bounds"] = date_bounds
        if fixed_interval is not UNSET:
            field_dict["fixed_interval"] = fixed_interval
        if bucket_origin is not UNSET:
            field_dict["bucket_origin"] = bucket_origin
        if calendar_interval is not UNSET:
            field_dict["calendar_interval"] = calendar_interval
        if origin is not UNSET:
            field_dict["origin"] = origin
        if precision is not UNSET:
            field_dict["precision"] = precision
        if distance_ranges is not UNSET:
            field_dict["distance_ranges"] = distance_ranges
        if unit is not UNSET:
            field_dict["unit"] = unit
        if min_doc_count is not UNSET:
            field_dict["min_doc_count"] = min_doc_count
        if background_filter is not UNSET:
            field_dict["background_filter"] = background_filter
        if algorithm is not UNSET:
            field_dict["algorithm"] = algorithm
        if algebraic_join is not UNSET:
            field_dict["algebraic_join"] = algebraic_join
        if sub_aggregations is not UNSET:
            field_dict["sub_aggregations"] = sub_aggregations

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.aggregation_date_range import AggregationDateRange
        from ..models.aggregation_range import AggregationRange
        from ..models.aggregation_request_date_bounds import AggregationRequestDateBounds
        from ..models.aggregation_request_sub_aggregations import AggregationRequestSubAggregations
        from ..models.algebraic_aggregation_join import AlgebraicAggregationJoin
        from ..models.autocomplete_query import AutocompleteQuery
        from ..models.bool_field_query import BoolFieldQuery
        from ..models.bool_query import BoolQuery
        from ..models.boolean_query import BooleanQuery
        from ..models.conjunction_query import ConjunctionQuery
        from ..models.contains_query import ContainsQuery
        from ..models.date_range_string_query import DateRangeStringQuery
        from ..models.disjunction_query import DisjunctionQuery
        from ..models.distance_range import DistanceRange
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
        type_ = AggregationType(d.pop("type"))

        from_ = d.pop("from", UNSET)

        field = d.pop("field", UNSET)

        _mode = d.pop("mode", UNSET)
        mode: CardinalityMode | Unset
        if isinstance(_mode, Unset):
            mode = UNSET
        else:
            mode = CardinalityMode(_mode)

        fields = cast(list[str], d.pop("fields", UNSET))

        exclude_null = d.pop("exclude_null", UNSET)

        size = d.pop("size", UNSET)

        _ranges = d.pop("ranges", UNSET)
        ranges: list[AggregationRange] | Unset = UNSET
        if _ranges is not UNSET:
            ranges = []
            for ranges_item_data in _ranges:
                ranges_item = AggregationRange.from_dict(ranges_item_data)

                ranges.append(ranges_item)

        _date_ranges = d.pop("date_ranges", UNSET)
        date_ranges: list[AggregationDateRange] | Unset = UNSET
        if _date_ranges is not UNSET:
            date_ranges = []
            for date_ranges_item_data in _date_ranges:
                date_ranges_item = AggregationDateRange.from_dict(date_ranges_item_data)

                date_ranges.append(date_ranges_item)

        interval = d.pop("interval", UNSET)

        _date_bounds = d.pop("date_bounds", UNSET)
        date_bounds: AggregationRequestDateBounds | Unset
        if isinstance(_date_bounds, Unset):
            date_bounds = UNSET
        else:
            date_bounds = AggregationRequestDateBounds.from_dict(_date_bounds)

        fixed_interval = d.pop("fixed_interval", UNSET)

        _bucket_origin = d.pop("bucket_origin", UNSET)
        bucket_origin: datetime.datetime | Unset
        if isinstance(_bucket_origin, Unset):
            bucket_origin = UNSET
        else:
            bucket_origin = isoparse(_bucket_origin)

        _calendar_interval = d.pop("calendar_interval", UNSET)
        calendar_interval: CalendarInterval | Unset
        if isinstance(_calendar_interval, Unset):
            calendar_interval = UNSET
        else:
            calendar_interval = CalendarInterval(_calendar_interval)

        origin = d.pop("origin", UNSET)

        precision = d.pop("precision", UNSET)

        _distance_ranges = d.pop("distance_ranges", UNSET)
        distance_ranges: list[DistanceRange] | Unset = UNSET
        if _distance_ranges is not UNSET:
            distance_ranges = []
            for distance_ranges_item_data in _distance_ranges:
                distance_ranges_item = DistanceRange.from_dict(distance_ranges_item_data)

                distance_ranges.append(distance_ranges_item)

        _unit = d.pop("unit", UNSET)
        unit: DistanceUnit | Unset
        if isinstance(_unit, Unset):
            unit = UNSET
        else:
            unit = DistanceUnit(_unit)

        min_doc_count = d.pop("min_doc_count", UNSET)

        def _parse_background_filter(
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
            | Unset
            | WildcardQuery
        ):
            if isinstance(data, Unset):
                return data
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

        background_filter = _parse_background_filter(d.pop("background_filter", UNSET))

        _algorithm = d.pop("algorithm", UNSET)
        algorithm: SignificanceAlgorithm | Unset
        if isinstance(_algorithm, Unset):
            algorithm = UNSET
        else:
            algorithm = SignificanceAlgorithm(_algorithm)

        _algebraic_join = d.pop("algebraic_join", UNSET)
        algebraic_join: AlgebraicAggregationJoin | Unset
        if isinstance(_algebraic_join, Unset):
            algebraic_join = UNSET
        else:
            algebraic_join = AlgebraicAggregationJoin.from_dict(_algebraic_join)

        _sub_aggregations = d.pop("sub_aggregations", UNSET)
        sub_aggregations: AggregationRequestSubAggregations | Unset
        if isinstance(_sub_aggregations, Unset):
            sub_aggregations = UNSET
        else:
            sub_aggregations = AggregationRequestSubAggregations.from_dict(_sub_aggregations)

        aggregation_request = cls(
            type_=type_,
            from_=from_,
            field=field,
            mode=mode,
            fields=fields,
            exclude_null=exclude_null,
            size=size,
            ranges=ranges,
            date_ranges=date_ranges,
            interval=interval,
            date_bounds=date_bounds,
            fixed_interval=fixed_interval,
            bucket_origin=bucket_origin,
            calendar_interval=calendar_interval,
            origin=origin,
            precision=precision,
            distance_ranges=distance_ranges,
            unit=unit,
            min_doc_count=min_doc_count,
            background_filter=background_filter,
            algorithm=algorithm,
            algebraic_join=algebraic_join,
            sub_aggregations=sub_aggregations,
        )

        aggregation_request.additional_properties = d
        return aggregation_request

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
