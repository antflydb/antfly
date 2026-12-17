from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.create_embeddings_index_request_type import CreateEmbeddingsIndexRequestType
from ..models.dense_index_algorithm import DenseIndexAlgorithm
from ..models.derived_coverage_policy import DerivedCoveragePolicy
from ..models.distance_metric import DistanceMetric
from ..models.index_publication_policy import IndexPublicationPolicy
from ..models.lake_bulk_build_algorithm import LakeBulkBuildAlgorithm
from ..models.quantization_refine import QuantizationRefine
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.antfly_embedder_config import AntflyEmbedderConfig
    from ..models.artifact_index_source import ArtifactIndexSource
    from ..models.bedrock_embedder_config import BedrockEmbedderConfig
    from ..models.chunker_config import ChunkerConfig
    from ..models.cloudflare_embedder_config import CloudflareEmbedderConfig
    from ..models.cohere_embedder_config import CohereEmbedderConfig
    from ..models.enrichment_config import EnrichmentConfig
    from ..models.google_embedder_config import GoogleEmbedderConfig
    from ..models.index_execution_config import IndexExecutionConfig
    from ..models.leann_index_config import LeannIndexConfig
    from ..models.ollama_embedder_config import OllamaEmbedderConfig
    from ..models.open_ai_embedder_config import OpenAIEmbedderConfig
    from ..models.open_router_embedder_config import OpenRouterEmbedderConfig
    from ..models.vertex_embedder_config import VertexEmbedderConfig


T = TypeVar("T", bound="CreateEmbeddingsIndexRequest")


@_attrs_define
class CreateEmbeddingsIndexRequest:
    """Create a dense or sparse embeddings index.

    Attributes:
        type_ (CreateEmbeddingsIndexRequestType):
        description (str | Unset): Optional description of the index and its purpose
        version (int | Unset): Version of the index implementation. Defaults to 0. Default: 0.
        enrichments (list[EnrichmentConfig] | Unset): Inline managed enrichment definitions required by this index.
        publication_policy (IndexPublicationPolicy | Unset): Publication behavior for a managed embeddings index.
            `progressive` makes a safely checkpointed active generation queryable before initial source coverage is
            complete. `atomic` keeps a new generation unavailable until complete validation and activation.
        coverage_policy (DerivedCoveragePolicy | Unset): How generation-scoped source outcomes determine derived-index
            completeness.
        external (bool | Unset): When true, embeddings are supplied externally via _embeddings and the index does not
            derive prompts from a field or template. Default: False.
        external_vector_space (str | Unset): Optional immutable compatibility declaration for an external dense index.
            Only valid with external=true. Every non-null authored vector must supply metadata.embedding_spaces[indexName]
            with this exact identity; dimensions and finite values are checked independently. This is an assertion by the
            writer, not proof of the generating model.
        sparse (bool | Unset): When true, creates a sparse (SPLADE) inverted index. When false (default), creates a
            dense HBC vector index. Default: False.
        lake_bulk_build (LakeBulkBuildAlgorithm | Unset): Offline clustering algorithm for fresh native Parquet lake HBC
            indexes.
        lake_bulk_build_max_input_bytes (int | Unset): Total vector and identity bytes admitted for a fresh offline lake
            build, with a server default of 512 MiB. Requires lake_bulk_build. Raise this limit for larger corpora. Live
            builder allocations remain capped at 256 MiB. Generation output is capped at twice this input allowance.
        dimension (int | Unset): Vector dimension for dense indexes. Required for external dense indexes. Can be omitted
            for managed dense indexes when an embedder is configured (auto-detected via probe). Ignored for sparse indexes.
        field (str | Unset): Field to extract embeddings from (managed indexes only; not allowed when external=true)
        sources (list[ArtifactIndexSource] | Unset): Embedding artifact streams indexed together. Each artifact record
            is an independent vector member identified by (artifact name, source key). All sources must use the same dense
            vector space or sparse token space. Not allowed with external, field, template, chunker, embedding_name, or
            source_artifact_name. Requires index_capabilities.artifact_sources=true and is rejected by serverless
            deployments.
        embedding_name (str | Unset): Released v0.2 single-source alternative request form. Mutually exclusive with
            sources. Required when source_artifact_name is set. Responses also expose canonical sources while preserving
            these fields. Requires index_capabilities.artifact_sources=true and is rejected by serverless deployments.
        source_artifact_name (str | Unset): Deprecated v0.2 descriptive field. When supplied for compatibility,
            embedding_name is required and this value must exactly match the source_artifact_name on the authoritative
            embedding enrichment. New clients should declare the relationship only on that enrichment.
        template (str | Unset): Handlebars template for generating prompts (managed indexes only; not allowed when
            external=true). See https://handlebarsjs.com/guide/ for more information. Example: Hello, {{#if (eq Name
            "John")}}Johnathan{{else}}{{Name}}{{/if}}! You are {{Age}} years old..
        distance_metric (DistanceMetric | Unset): Distance metric for the vector index (dense only). Use "cosine" for
            models trained with cosine similarity (e.g. CLIP, OpenAI). Use "inner_product" for models trained with dot
            product similarity. Use "l2_squared" for models trained with Euclidean distance. The default is "l2_squared".
        algorithm (DenseIndexAlgorithm | Unset): Dense vector index algorithm (dense only). "hbc" (default) keeps
            quantized codes plus full-precision rerank data. "leann" keeps only a pruned proximity graph and compact RaBitQ
            codes and recomputes exact distances for a few candidates per query, re-embedding them (see
            leann.vector_storage) or reading their stored embedding, trading query-time work for index size. LEANN indexes
            do not yet support shard splits or native index backups.
        leann (LeannIndexConfig | Unset): Tuning for algorithm=leann dense indexes. All fields are optional.
        mem_only (bool | Unset): Whether to use in-memory only storage (dense only)
        quantization_bits (int | Unset): RaBitQ bits per dimension for dense indexes (dense only). Fixed when the index
            is created.
            HBC (default 4, or 1 for a single dimension): values above 1 also store extended RaBitQ codes and use them to
            rescore
            candidates, which improves recall and reduces exact reranking at the cost of index size
            (about dims * bits / 8 extra bytes per vector). Values above 1 enable a random rotation
            of vectors.
            LEANN (default 4 with the rabitq quantizer; pq allows only 1): more bits tighten the
            error bounds, so fewer candidates get exact distances (about 15x fewer at 4 bits than 1
            on NYTimes-256), and codes take bits / 8 bytes per dimension.
        quantization_refine (QuantizationRefine | Unset): How an HBC dense index with quantization_bits above 1 uses its
            extended codes (not
            allowed with algorithm=leann).
            near_cutoff scores with 1-bit codes and rescores only candidates that could still
            enter the result candidates; all rescores every scanned vector.
        embedder (AntflyEmbedderConfig | BedrockEmbedderConfig | CloudflareEmbedderConfig | CohereEmbedderConfig |
            GoogleEmbedderConfig | OllamaEmbedderConfig | OpenAIEmbedderConfig | OpenRouterEmbedderConfig | Unset |
            VertexEmbedderConfig): Embedding provider configuration accepted when Antfly creates and
            maintains an embeddings index. This purpose-specific subset reuses the
            canonical provider configurations; it does not define a second provider
            namespace.
        chunker (ChunkerConfig | Unset): A unified configuration for a chunking provider. Example: {'provider':
            'antfly', 'model': 'fixed', 'text': {'target_tokens': 500, 'overlap_tokens': 50}}.
        top_k (int | Unset): Default number of results to return from search (sparse only) Default: 10.
        min_weight (float | Unset): Minimum weight threshold for sparse vector entries (sparse only) Default: 0.0.
        chunk_size (int | Unset): Number of documents per posting list chunk (sparse only) Default: 1024.
        execution (IndexExecutionConfig | Unset): Namespaced execution policy for managed index shorthand. Only
            namespaces with runtime effects are accepted.
    """

    type_: CreateEmbeddingsIndexRequestType
    description: str | Unset = UNSET
    version: int | Unset = 0
    enrichments: list[EnrichmentConfig] | Unset = UNSET
    publication_policy: IndexPublicationPolicy | Unset = UNSET
    coverage_policy: DerivedCoveragePolicy | Unset = UNSET
    external: bool | Unset = False
    external_vector_space: str | Unset = UNSET
    sparse: bool | Unset = False
    lake_bulk_build: LakeBulkBuildAlgorithm | Unset = UNSET
    lake_bulk_build_max_input_bytes: int | Unset = UNSET
    dimension: int | Unset = UNSET
    field: str | Unset = UNSET
    sources: list[ArtifactIndexSource] | Unset = UNSET
    embedding_name: str | Unset = UNSET
    source_artifact_name: str | Unset = UNSET
    template: str | Unset = UNSET
    distance_metric: DistanceMetric | Unset = UNSET
    algorithm: DenseIndexAlgorithm | Unset = UNSET
    leann: LeannIndexConfig | Unset = UNSET
    mem_only: bool | Unset = UNSET
    quantization_bits: int | Unset = UNSET
    quantization_refine: QuantizationRefine | Unset = UNSET
    embedder: (
        AntflyEmbedderConfig
        | BedrockEmbedderConfig
        | CloudflareEmbedderConfig
        | CohereEmbedderConfig
        | GoogleEmbedderConfig
        | OllamaEmbedderConfig
        | OpenAIEmbedderConfig
        | OpenRouterEmbedderConfig
        | Unset
        | VertexEmbedderConfig
    ) = UNSET
    chunker: ChunkerConfig | Unset = UNSET
    top_k: int | Unset = 10
    min_weight: float | Unset = 0.0
    chunk_size: int | Unset = 1024
    execution: IndexExecutionConfig | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        from ..models.bedrock_embedder_config import BedrockEmbedderConfig
        from ..models.cloudflare_embedder_config import CloudflareEmbedderConfig
        from ..models.cohere_embedder_config import CohereEmbedderConfig
        from ..models.google_embedder_config import GoogleEmbedderConfig
        from ..models.ollama_embedder_config import OllamaEmbedderConfig
        from ..models.open_ai_embedder_config import OpenAIEmbedderConfig
        from ..models.open_router_embedder_config import OpenRouterEmbedderConfig
        from ..models.vertex_embedder_config import VertexEmbedderConfig

        type_ = self.type_.value

        description = self.description

        version = self.version

        enrichments: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.enrichments, Unset):
            enrichments = []
            for enrichments_item_data in self.enrichments:
                enrichments_item = enrichments_item_data.to_dict()
                enrichments.append(enrichments_item)

        publication_policy: str | Unset = UNSET
        if not isinstance(self.publication_policy, Unset):
            publication_policy = self.publication_policy.value

        coverage_policy: str | Unset = UNSET
        if not isinstance(self.coverage_policy, Unset):
            coverage_policy = self.coverage_policy.value

        external = self.external

        external_vector_space = self.external_vector_space

        sparse = self.sparse

        lake_bulk_build: str | Unset = UNSET
        if not isinstance(self.lake_bulk_build, Unset):
            lake_bulk_build = self.lake_bulk_build.value

        lake_bulk_build_max_input_bytes = self.lake_bulk_build_max_input_bytes

        dimension = self.dimension

        field = self.field

        sources: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.sources, Unset):
            sources = []
            for sources_item_data in self.sources:
                sources_item = sources_item_data.to_dict()
                sources.append(sources_item)

        embedding_name = self.embedding_name

        source_artifact_name = self.source_artifact_name

        template = self.template

        distance_metric: str | Unset = UNSET
        if not isinstance(self.distance_metric, Unset):
            distance_metric = self.distance_metric.value

        algorithm: str | Unset = UNSET
        if not isinstance(self.algorithm, Unset):
            algorithm = self.algorithm.value

        leann: dict[str, Any] | Unset = UNSET
        if not isinstance(self.leann, Unset):
            leann = self.leann.to_dict()

        mem_only = self.mem_only

        quantization_bits = self.quantization_bits

        quantization_refine: str | Unset = UNSET
        if not isinstance(self.quantization_refine, Unset):
            quantization_refine = self.quantization_refine.value

        embedder: dict[str, Any] | Unset
        if isinstance(self.embedder, Unset):
            embedder = UNSET
        elif isinstance(self.embedder, CloudflareEmbedderConfig):
            embedder = self.embedder.to_dict()
        elif isinstance(self.embedder, OllamaEmbedderConfig):
            embedder = self.embedder.to_dict()
        elif isinstance(self.embedder, OpenAIEmbedderConfig):
            embedder = self.embedder.to_dict()
        elif isinstance(self.embedder, OpenRouterEmbedderConfig):
            embedder = self.embedder.to_dict()
        elif isinstance(self.embedder, BedrockEmbedderConfig):
            embedder = self.embedder.to_dict()
        elif isinstance(self.embedder, CohereEmbedderConfig):
            embedder = self.embedder.to_dict()
        elif isinstance(self.embedder, GoogleEmbedderConfig):
            embedder = self.embedder.to_dict()
        elif isinstance(self.embedder, VertexEmbedderConfig):
            embedder = self.embedder.to_dict()
        else:
            embedder = self.embedder.to_dict()

        chunker: dict[str, Any] | Unset = UNSET
        if not isinstance(self.chunker, Unset):
            chunker = self.chunker.to_dict()

        top_k = self.top_k

        min_weight = self.min_weight

        chunk_size = self.chunk_size

        execution: dict[str, Any] | Unset = UNSET
        if not isinstance(self.execution, Unset):
            execution = self.execution.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "type": type_,
            }
        )
        if description is not UNSET:
            field_dict["description"] = description
        if version is not UNSET:
            field_dict["version"] = version
        if enrichments is not UNSET:
            field_dict["enrichments"] = enrichments
        if publication_policy is not UNSET:
            field_dict["publication_policy"] = publication_policy
        if coverage_policy is not UNSET:
            field_dict["coverage_policy"] = coverage_policy
        if external is not UNSET:
            field_dict["external"] = external
        if external_vector_space is not UNSET:
            field_dict["external_vector_space"] = external_vector_space
        if sparse is not UNSET:
            field_dict["sparse"] = sparse
        if lake_bulk_build is not UNSET:
            field_dict["lake_bulk_build"] = lake_bulk_build
        if lake_bulk_build_max_input_bytes is not UNSET:
            field_dict["lake_bulk_build_max_input_bytes"] = lake_bulk_build_max_input_bytes
        if dimension is not UNSET:
            field_dict["dimension"] = dimension
        if field is not UNSET:
            field_dict["field"] = field
        if sources is not UNSET:
            field_dict["sources"] = sources
        if embedding_name is not UNSET:
            field_dict["embedding_name"] = embedding_name
        if source_artifact_name is not UNSET:
            field_dict["source_artifact_name"] = source_artifact_name
        if template is not UNSET:
            field_dict["template"] = template
        if distance_metric is not UNSET:
            field_dict["distance_metric"] = distance_metric
        if algorithm is not UNSET:
            field_dict["algorithm"] = algorithm
        if leann is not UNSET:
            field_dict["leann"] = leann
        if mem_only is not UNSET:
            field_dict["mem_only"] = mem_only
        if quantization_bits is not UNSET:
            field_dict["quantization_bits"] = quantization_bits
        if quantization_refine is not UNSET:
            field_dict["quantization_refine"] = quantization_refine
        if embedder is not UNSET:
            field_dict["embedder"] = embedder
        if chunker is not UNSET:
            field_dict["chunker"] = chunker
        if top_k is not UNSET:
            field_dict["top_k"] = top_k
        if min_weight is not UNSET:
            field_dict["min_weight"] = min_weight
        if chunk_size is not UNSET:
            field_dict["chunk_size"] = chunk_size
        if execution is not UNSET:
            field_dict["execution"] = execution

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.antfly_embedder_config import AntflyEmbedderConfig
        from ..models.artifact_index_source import ArtifactIndexSource
        from ..models.bedrock_embedder_config import BedrockEmbedderConfig
        from ..models.chunker_config import ChunkerConfig
        from ..models.cloudflare_embedder_config import CloudflareEmbedderConfig
        from ..models.cohere_embedder_config import CohereEmbedderConfig
        from ..models.enrichment_config import EnrichmentConfig
        from ..models.google_embedder_config import GoogleEmbedderConfig
        from ..models.index_execution_config import IndexExecutionConfig
        from ..models.leann_index_config import LeannIndexConfig
        from ..models.ollama_embedder_config import OllamaEmbedderConfig
        from ..models.open_ai_embedder_config import OpenAIEmbedderConfig
        from ..models.open_router_embedder_config import OpenRouterEmbedderConfig
        from ..models.vertex_embedder_config import VertexEmbedderConfig

        d = dict(src_dict)
        type_ = CreateEmbeddingsIndexRequestType(d.pop("type"))

        description = d.pop("description", UNSET)

        version = d.pop("version", UNSET)

        _enrichments = d.pop("enrichments", UNSET)
        enrichments: list[EnrichmentConfig] | Unset = UNSET
        if _enrichments is not UNSET:
            enrichments = []
            for enrichments_item_data in _enrichments:
                enrichments_item = EnrichmentConfig.from_dict(enrichments_item_data)

                enrichments.append(enrichments_item)

        _publication_policy = d.pop("publication_policy", UNSET)
        publication_policy: IndexPublicationPolicy | Unset
        if isinstance(_publication_policy, Unset):
            publication_policy = UNSET
        else:
            publication_policy = IndexPublicationPolicy(_publication_policy)

        _coverage_policy = d.pop("coverage_policy", UNSET)
        coverage_policy: DerivedCoveragePolicy | Unset
        if isinstance(_coverage_policy, Unset):
            coverage_policy = UNSET
        else:
            coverage_policy = DerivedCoveragePolicy(_coverage_policy)

        external = d.pop("external", UNSET)

        external_vector_space = d.pop("external_vector_space", UNSET)

        sparse = d.pop("sparse", UNSET)

        _lake_bulk_build = d.pop("lake_bulk_build", UNSET)
        lake_bulk_build: LakeBulkBuildAlgorithm | Unset
        if isinstance(_lake_bulk_build, Unset):
            lake_bulk_build = UNSET
        else:
            lake_bulk_build = LakeBulkBuildAlgorithm(_lake_bulk_build)

        lake_bulk_build_max_input_bytes = d.pop("lake_bulk_build_max_input_bytes", UNSET)

        dimension = d.pop("dimension", UNSET)

        field = d.pop("field", UNSET)

        _sources = d.pop("sources", UNSET)
        sources: list[ArtifactIndexSource] | Unset = UNSET
        if _sources is not UNSET:
            sources = []
            for sources_item_data in _sources:
                sources_item = ArtifactIndexSource.from_dict(sources_item_data)

                sources.append(sources_item)

        embedding_name = d.pop("embedding_name", UNSET)

        source_artifact_name = d.pop("source_artifact_name", UNSET)

        template = d.pop("template", UNSET)

        _distance_metric = d.pop("distance_metric", UNSET)
        distance_metric: DistanceMetric | Unset
        if isinstance(_distance_metric, Unset):
            distance_metric = UNSET
        else:
            distance_metric = DistanceMetric(_distance_metric)

        _algorithm = d.pop("algorithm", UNSET)
        algorithm: DenseIndexAlgorithm | Unset
        if isinstance(_algorithm, Unset):
            algorithm = UNSET
        else:
            algorithm = DenseIndexAlgorithm(_algorithm)

        _leann = d.pop("leann", UNSET)
        leann: LeannIndexConfig | Unset
        if isinstance(_leann, Unset):
            leann = UNSET
        else:
            leann = LeannIndexConfig.from_dict(_leann)

        mem_only = d.pop("mem_only", UNSET)

        quantization_bits = d.pop("quantization_bits", UNSET)

        _quantization_refine = d.pop("quantization_refine", UNSET)
        quantization_refine: QuantizationRefine | Unset
        if isinstance(_quantization_refine, Unset):
            quantization_refine = UNSET
        else:
            quantization_refine = QuantizationRefine(_quantization_refine)

        def _parse_embedder(
            data: object,
        ) -> (
            AntflyEmbedderConfig
            | BedrockEmbedderConfig
            | CloudflareEmbedderConfig
            | CohereEmbedderConfig
            | GoogleEmbedderConfig
            | OllamaEmbedderConfig
            | OpenAIEmbedderConfig
            | OpenRouterEmbedderConfig
            | Unset
            | VertexEmbedderConfig
        ):
            if isinstance(data, Unset):
                return data
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_index_embedder_config_type_0 = CloudflareEmbedderConfig.from_dict(data)

                return componentsschemas_index_embedder_config_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_index_embedder_config_type_1 = OllamaEmbedderConfig.from_dict(data)

                return componentsschemas_index_embedder_config_type_1
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_index_embedder_config_type_2 = OpenAIEmbedderConfig.from_dict(data)

                return componentsschemas_index_embedder_config_type_2
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_index_embedder_config_type_3 = OpenRouterEmbedderConfig.from_dict(data)

                return componentsschemas_index_embedder_config_type_3
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_index_embedder_config_type_4 = BedrockEmbedderConfig.from_dict(data)

                return componentsschemas_index_embedder_config_type_4
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_index_embedder_config_type_5 = CohereEmbedderConfig.from_dict(data)

                return componentsschemas_index_embedder_config_type_5
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_index_embedder_config_type_6 = GoogleEmbedderConfig.from_dict(data)

                return componentsschemas_index_embedder_config_type_6
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_index_embedder_config_type_7 = VertexEmbedderConfig.from_dict(data)

                return componentsschemas_index_embedder_config_type_7
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            if not isinstance(data, dict):
                raise TypeError()
            componentsschemas_index_embedder_config_type_8 = AntflyEmbedderConfig.from_dict(data)

            return componentsschemas_index_embedder_config_type_8

        embedder = _parse_embedder(d.pop("embedder", UNSET))

        _chunker = d.pop("chunker", UNSET)
        chunker: ChunkerConfig | Unset
        if isinstance(_chunker, Unset):
            chunker = UNSET
        else:
            chunker = ChunkerConfig.from_dict(_chunker)

        top_k = d.pop("top_k", UNSET)

        min_weight = d.pop("min_weight", UNSET)

        chunk_size = d.pop("chunk_size", UNSET)

        _execution = d.pop("execution", UNSET)
        execution: IndexExecutionConfig | Unset
        if isinstance(_execution, Unset):
            execution = UNSET
        else:
            execution = IndexExecutionConfig.from_dict(_execution)

        create_embeddings_index_request = cls(
            type_=type_,
            description=description,
            version=version,
            enrichments=enrichments,
            publication_policy=publication_policy,
            coverage_policy=coverage_policy,
            external=external,
            external_vector_space=external_vector_space,
            sparse=sparse,
            lake_bulk_build=lake_bulk_build,
            lake_bulk_build_max_input_bytes=lake_bulk_build_max_input_bytes,
            dimension=dimension,
            field=field,
            sources=sources,
            embedding_name=embedding_name,
            source_artifact_name=source_artifact_name,
            template=template,
            distance_metric=distance_metric,
            algorithm=algorithm,
            leann=leann,
            mem_only=mem_only,
            quantization_bits=quantization_bits,
            quantization_refine=quantization_refine,
            embedder=embedder,
            chunker=chunker,
            top_k=top_k,
            min_weight=min_weight,
            chunk_size=chunk_size,
            execution=execution,
        )

        create_embeddings_index_request.additional_properties = d
        return create_embeddings_index_request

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
