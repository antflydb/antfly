import type { IndexConfig } from "@antfly/sdk";
import { describe, expect, it } from "vitest";
import {
  parseAdvancedIndexConfig,
  usesArtifactBackedIndexSource,
} from "@/components/create-index-config";
import {
  buildGraphEdgeTypeConfig,
  buildGraphSourceConfig,
  draftIndexConfig,
  indexConfigFromForm,
  indexFormDefaults,
} from "./index-form";

describe("the index a form makes", () => {
  it("normalizes graph source UX fields into the public multi-source contract", () => {
    expect(
      buildGraphSourceConfig({
        artifact: " relations_v1 ",
        path: " $.relations[*] ",
        format: "extraction_relation",
        mentionEdgeType: " mentions ",
        nodeModel: "external",
        targetNode: " {{ _item.target.text }} ",
        edgeType: " {{ _item.predicate }} ",
        edgeWeight: " {{ _item.confidence }} ",
        edgeMetadata: '{"evidence":"{{ _item.evidence }}"}',
        contextFields: "title, body",
      })
    ).toEqual({
      artifact: "relations_v1",
      path: "$.relations[*]",
      format: "extraction_relation",
      mention_edge_type: "mentions",
      nodes: {
        model: "external",
        target: "{{ _item.target.text }}",
      },
      edge: {
        type: "{{ _item.predicate }}",
        weight: "{{ _item.confidence }}",
        metadata: { evidence: "{{ _item.evidence }}" },
      },
      context: { doc_fields: ["title", "body"] },
    });
  });

  it("recognizes every supported artifact-backed request form", () => {
    const artifactBacked = [
      { name: "text", type: "full_text", sources: [{ artifact: "chunks" }] },
      { name: "text", type: "full_text", artifact_name: "chunks" },
      { name: "dense", type: "embeddings", dimension: 3, sources: [{ artifact: "dense_v1" }] },
      { name: "graph", type: "graph", source: { artifact: "relations" } },
    ] satisfies IndexConfig[];
    for (const config of artifactBacked) {
      expect(usesArtifactBackedIndexSource(config)).toBe(true);
    }

    expect(usesArtifactBackedIndexSource({ name: "text", type: "full_text", field: "body" })).toBe(
      false
    );
    expect(
      usesArtifactBackedIndexSource({
        name: "graph",
        type: "graph",
        edge_types: [{ name: "related", field: "related_ids" }],
      })
    ).toBe(false);
  });

  it("rejects malformed relational JSON before submitting an index", () => {
    for (const extra of [
      { keys: [] },
      { where: [{ column: "id", op: "sql", value: "id > 0" }] },
      { where: [{ column: "id", op: "eq", value: [] }] },
      { where: [{ column: "id", op: "is_null", value: 1 }] },
      { include_columns: ["id"] },
      { source: { artifact: "text" } },
    ]) {
      expect(() =>
        parseAdvancedIndexConfig(
          JSON.stringify({
            name: "partial",
            type: "relational",
            keys: [{ column: "id" }],
            ...extra,
          })
        )
      ).toThrow();
    }
    expect(
      parseAdvancedIndexConfig(
        JSON.stringify({
          name: "partial",
          type: "relational",
          keys: [{ column: "id" }],
          where: [{ column: "id", op: "gt", value: "9007199254740993" }],
        })
      ).type
    ).toBe("relational");
  });

  it("normalizes direct document-field graph edge types", () => {
    expect(
      buildGraphEdgeTypeConfig({
        name: " citations ",
        field: " cited_ids ",
        topology: "tree",
        allowSelfLoops: false,
      })
    ).toEqual({
      name: "citations",
      field: "cited_ids",
      topology: "tree",
      allow_self_loops: false,
    });
  });

  it("parses complete advanced JSON while rejecting invalid top-level contracts", () => {
    expect(
      parseAdvancedIndexConfig(
        JSON.stringify({
          name: "knowledge_graph",
          type: "graph",
          sources: [{ artifact: "relations_v1" }],
          algebraic_planning: { bounded_traversal: { law: "provenance_semiring" } },
        })
      )
    ).toMatchObject({ name: "knowledge_graph", type: "graph" });
    expect(
      parseAdvancedIndexConfig(
        JSON.stringify({
          name: "artifact_text",
          type: "full_text",
          sources: [{ artifact: "document_chunks_v1", field: "summary" }],
        })
      )
    ).toMatchObject({
      name: "artifact_text",
      type: "full_text",
      sources: [{ artifact: "document_chunks_v1", field: "summary" }],
    });
    expect(() => parseAdvancedIndexConfig("[]")).toThrow("must be a JSON object");
    expect(() => parseAdvancedIndexConfig('{"name":"missing_type"}')).toThrow("type must be");
    expect(() =>
      parseAdvancedIndexConfig(
        JSON.stringify({ name: "too_many", type: "graph", sources: Array(65).fill({}) })
      )
    ).toThrow("between 1 and 64");
    expect(() =>
      parseAdvancedIndexConfig(
        JSON.stringify({ name: "not_an_array", type: "full_text", sources: "chunks_v1" })
      )
    ).toThrow("must be an array");
    expect(() =>
      parseAdvancedIndexConfig(
        JSON.stringify({
          name: "duplicate_sources",
          type: "embeddings",
          sources: [{ artifact: "dense_v1" }, { artifact: "dense_v1" }],
        })
      )
    ).toThrow("duplicate artifact");
    expect(() =>
      parseAdvancedIndexConfig(
        JSON.stringify({
          name: "blank_source_field",
          type: "full_text",
          sources: [{ artifact: "chunks_v1", field: " " }],
        })
      )
    ).toThrow("field must be a non-empty string");
    expect(() =>
      parseAdvancedIndexConfig(
        JSON.stringify({
          name: "ambiguous_sources",
          type: "embeddings",
          sources: [{ artifact: "dense_v1" }],
          field: "body",
        })
      )
    ).toThrow("cannot be combined with field");
    expect(() =>
      parseAdvancedIndexConfig(
        JSON.stringify({
          name: "orphaned_embedding_source",
          type: "embeddings",
          source_artifact_name: "document_chunks_v1",
        })
      )
    ).toThrow("Use sources on the index and source_artifact_name on its enrichment");
    expect(() =>
      parseAdvancedIndexConfig(
        JSON.stringify({
          name: "empty_embedding_artifact",
          type: "embeddings",
          embedding_name: " ",
        })
      )
    ).toThrow("Use sources on the index and source_artifact_name on its enrichment");
    expect(() =>
      parseAdvancedIndexConfig(
        JSON.stringify({
          name: "invalid_graph_source",
          type: "graph",
          sources: [{ artifact: "relations_v1", path: "relations[*]" }],
        })
      )
    ).toThrow("path must be");
  });

  it("preserves an external graph node model without custom templates", () => {
    expect(
      buildGraphSourceConfig({
        artifact: "external_relations_v1",
        path: "",
        format: "extraction_graph",
        mentionEdgeType: "",
        nodeModel: "external",
        targetNode: "",
        edgeType: "",
        contextFields: "",
      })
    ).toEqual({
      artifact: "external_relations_v1",
      format: "extraction_graph",
      nodes: { model: "external" },
    });
  });

  it("keeps live graph previews renderable while metadata JSON is incomplete", () => {
    expect(
      buildGraphSourceConfig({
        artifact: "relations_v1",
        path: "",
        format: "extraction_relation",
        nodeModel: "document",
        edgeMetadata: '{"evidence":',
      })
    ).toEqual({ artifact: "relations_v1", format: "extraction_relation" });
  });

  it("starts a graph index from artifacts only where the server builds from them", () => {
    expect(indexFormDefaults(true).graphSourceType).toBe("artifacts");
    expect(indexFormDefaults(false).graphSourceType).toBe("document_fields");
  });

  it("makes a full-text index over one field", () => {
    const form = {
      ...indexFormDefaults(false),
      name: "by_title",
      indexType: "full_text" as const,
      fullTextSourceType: "field" as const,
      fullTextField: " title ",
    };
    expect(indexConfigFromForm(form)).toEqual({
      name: "by_title",
      type: "full_text",
      field: "title",
    });
    expect(draftIndexConfig(form)).toMatchObject({ name: "by_title", type: "full_text" });
  });

  it("makes a vector index over a field or a template, never both", () => {
    const form = {
      ...indexFormDefaults(false),
      name: "by_meaning",
      field: "body",
      template: "{{title}}",
      dimension: 384,
      embedder: { provider: "ollama" as const, model: "all-minilm" },
    };
    expect(indexConfigFromForm({ ...form, sourceType: "field" })).toMatchObject({
      name: "by_meaning",
      type: "embeddings",
      dimension: 384,
      field: "body",
      template: undefined,
      embedder: { provider: "ollama", model: "all-minilm" },
    });
    expect(indexConfigFromForm({ ...form, sourceType: "template" })).toMatchObject({
      field: undefined,
      template: "{{title}}",
    });
  });
});
