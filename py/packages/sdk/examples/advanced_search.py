#!/usr/bin/env python3
"""Advanced search examples for Antfly SDK."""

from antfly import AntflyClient
from antfly.client_generated.models.query_hits_total import QueryHitsTotal
from antfly.client_generated.models.query_hits_total_relation import QueryHitsTotalRelation
from antfly.client_generated.types import Unset


def format_hits_total(total: QueryHitsTotal | Unset) -> str:
    """Format the generated query total model for readable examples."""
    if isinstance(total, Unset):
        return "unknown"

    prefix = ">= " if total.relation == QueryHitsTotalRelation.GTE else ""
    return f"{prefix}{total.value}"


def main():
    """Demonstrate advanced search features."""

    client = AntflyClient(base_url="http://localhost:8080", username="admin", password="password")

    # Prepare sample data
    print("Setting up sample data...")

    # Create articles table with vector index
    client.create_table(
        name="articles",
        num_shards=1,
        indexes={
            "article_text": {"type": "full_text"},
            "content_embedding": {
                "type": "embeddings",
                "field": "content",
                "dimension": 384,
                "embedder": {"provider": "openai", "model": "text-embedding-3-small", "dimensions": 384},
            },
        },
        schema={
            "default_type": "article",
            "document_schemas": {
                "article": {
                    "schema": {
                        "type": "object",
                        "properties": {
                            "title": {"type": "string"},
                            "content": {"type": "string"},
                            "author": {"type": "string", "x-antfly-types": ["keyword"]},
                            "tags": {"type": "array", "items": {"type": "string"}},
                            "published_date": {"type": "string", "format": "date-time"},
                            "views": {"type": "integer", "x-antfly-field": {"type": "number", "sortable": True}},
                        },
                    }
                }
            },
        },
    )

    # Insert articles
    client.batch(
        table="articles",
        sync_level="full_index",
        inserts={
            "article:001": {
                "title": "Introduction to Machine Learning",
                "content": "Machine learning is a subset of artificial intelligence...",
                "author": "john.doe",
                "tags": ["ml", "ai", "tutorial"],
                "published_date": "2024-01-15T10:00:00Z",
                "views": 1500,
            },
            "article:002": {
                "title": "Deep Learning Fundamentals",
                "content": "Deep learning uses neural networks with multiple layers...",
                "author": "jane.smith",
                "tags": ["dl", "neural-networks", "ai"],
                "published_date": "2024-02-20T14:30:00Z",
                "views": 2300,
            },
            "article:003": {
                "title": "Natural Language Processing Basics",
                "content": "NLP enables computers to understand human language...",
                "author": "john.doe",
                "tags": ["nlp", "ai", "text-processing"],
                "published_date": "2024-03-10T09:15:00Z",
                "views": 890,
            },
        },
    )

    # Full-text search
    print("\n1. Full-text search for 'neural networks':")
    results = client.query(table="articles", full_text_search={"match": "neural networks", "field": "content"}, limit=5)
    print_results(results)

    # Faceted search
    print("\n2. Search with facets (aggregations):")
    results = client.query(
        table="articles",
        aggregations={
            "authors": {"type": "terms", "field": "author", "size": 10},
            "tags": {"type": "terms", "field": "tags", "size": 20},
        },
        limit=10,
    )
    print_results(results)
    if not isinstance(results.responses, Unset):
        result = results.responses[0]
        if not isinstance(result.aggregations, Unset):
            print("  Facets:")
            for name, aggregation in result.aggregations.additional_properties.items():
                print(f"    {name}:")
                if not isinstance(aggregation.buckets, Unset):
                    for bucket in aggregation.buckets:
                        print(f"      - {bucket.key}: {bucket.doc_count}")

    # Range queries
    print("\n3. Articles with high view count (>1000):")
    results = client.query(
        table="articles",
        filter_query={"range": {"field": "views", "min": 1000, "inclusive_min": False}},
        order_by=[{"field": "views", "desc": True}],  # Descending order
        limit=10,
    )
    print_results(results)

    # Semantic search (if embeddings are configured)
    print("\n4. Semantic search for similar content:")
    results = client.query(
        table="articles",
        semantic_search="How do computers understand human language?",
        indexes=["content_embedding"],
        limit=3,
    )
    print_results(results)

    # Combined search (hybrid)
    print("\n5. Hybrid search (full-text + semantic):")
    results = client.query(
        table="articles",
        full_text_search={"match": "machine learning", "field": "content"},
        semantic_search="practical applications of AI",
        indexes=["content_embedding"],
        limit=5,
    )
    print_results(results)

    # Clean up
    print("\nCleaning up...")
    client.drop_table("articles")
    print("Done!")


def print_results(results):
    """Helper to print search results."""
    if not isinstance(results.responses, Unset):
        result = results.responses[0]
        if result.hits and result.hits.hits:
            print(f"  Found {format_hits_total(result.hits.total)} results:")
            for i, hit in enumerate(result.hits.hits, 1):
                if not isinstance(hit.field_source, Unset):
                    source = hit.field_source.additional_properties
                    print(f"    {i}. {source.get('title')} (score: {hit.field_score:.3f})")
                    print(f"       Author: {source.get('author')}, Views: {source.get('views')}")
        else:
            print("  No results found")


if __name__ == "__main__":
    main()
