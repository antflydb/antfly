from antfly.client_generated.models.created_graph_artifact_producer_config import (
    CreatedGraphArtifactProducerConfig,
)
from antfly.client_generated.models.created_graph_index import CreatedGraphIndex
from antfly.client_generated.models.execution_policy import ExecutionPolicy
from antfly.client_generated.models.graph_algebraic_planning_config import (
    GraphAlgebraicPlanningConfig,
)
from antfly.client_generated.models.graph_artifact_edge_mapping_config import (
    GraphArtifactEdgeMappingConfig,
)
from antfly.client_generated.models.graph_artifact_node_mapping_config import (
    GraphArtifactNodeMappingConfig,
)
from antfly.client_generated.models.graph_artifact_node_mapping_config_model import (
    GraphArtifactNodeMappingConfigModel,
)
from antfly.client_generated.models.graph_artifact_producer_source_config import (
    GraphArtifactProducerSourceConfig,
)
from antfly.client_generated.models.graph_artifact_producer_source_config_type import (
    GraphArtifactProducerSourceConfigType,
)
from antfly.client_generated.models.index_status import IndexStatus
from antfly.client_generated.models.table_indexes import TableIndexes


def test_created_graph_index_exposes_artifact_mapping_and_planning() -> None:
    created = CreatedGraphIndex.from_dict(
        {
            "name": "relations_graph",
            "type": "graph",
            "sources": [
                {
                    "artifact": "relations_v1",
                    "nodes": {
                        "model": "document",
                        "target": "{{ _item.target.text }}",
                    },
                    "edge": {
                        "type": "{{ _item.type }}",
                        "weight": 0.75,
                        "metadata": {"source": "extractor"},
                    },
                    "context": {"doc_fields": ["title", "body"]},
                }
            ],
            "artifact": {
                "name": "relations_v1",
                "kind": "asset",
                "source": {"type": "template", "value": "{{ body }}"},
                "execution": {"batch_items": 8},
            },
            "algebraic_planning": {
                "bounded_traversal": {
                    "law": "provenance_semiring",
                }
            },
        }
    )

    assert isinstance(created.sources, list)
    assert len(created.sources) == 1
    source = created.sources[0]
    assert source.artifact == "relations_v1"
    assert isinstance(source.nodes, GraphArtifactNodeMappingConfig)
    assert source.nodes.model is GraphArtifactNodeMappingConfigModel.DOCUMENT
    assert isinstance(source.edge, GraphArtifactEdgeMappingConfig)
    assert source.edge.weight == 0.75
    assert isinstance(created.algebraic_planning, GraphAlgebraicPlanningConfig)
    assert isinstance(created.artifact, CreatedGraphArtifactProducerConfig)
    assert isinstance(created.artifact.source, GraphArtifactProducerSourceConfig)
    assert created.artifact.source.type_ is GraphArtifactProducerSourceConfigType.TEMPLATE
    assert created.artifact.source.value == "{{ body }}"
    assert isinstance(created.artifact.execution, ExecutionPolicy)
    assert created.artifact.execution.batch_items == 8
    assert created.to_dict()["algebraic_planning"]["bounded_traversal"]["law"] == ("provenance_semiring")


def test_execution_policy_preserves_positional_page_limit() -> None:
    legacy = ExecutionPolicy(128, 8, 4096, 12)
    assert legacy.to_dict() == {
        "max_output_tokens_per_item": 128,
        "batch_items": 8,
        "batch_bytes": 4096,
        "max_document_pages": 12,
    }
    capped = ExecutionPolicy(128, 8, 4096, 12, max_encoded_bytes_per_attachment=2048)
    assert capped.to_dict() == {**legacy.to_dict(), "max_encoded_bytes_per_attachment": 2048}
    assert ExecutionPolicy.from_dict(capped.to_dict()) == capped


def test_graph_index_read_models_preserve_discriminated_source_config() -> None:
    graph = {
        "name": "relations_graph",
        "type": "graph",
        "sources": [
            {
                "artifact": "relations_v1",
                "path": "$.relations[*]",
                "format": "extraction_relation",
            }
        ],
    }

    status = IndexStatus.from_dict(
        {
            "config": graph,
            "status": {"index_type": "graph"},
            "shard_status": {},
        }
    )
    table_indexes = TableIndexes.from_dict({"relations_graph": graph})

    assert isinstance(status.config, CreatedGraphIndex)
    assert status.config.to_dict()["sources"] == graph["sources"]
    table_graph = table_indexes["relations_graph"]
    assert isinstance(table_graph, CreatedGraphIndex)
    assert table_graph.to_dict()["sources"] == graph["sources"]
