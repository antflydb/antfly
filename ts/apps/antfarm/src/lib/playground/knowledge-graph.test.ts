import { afterEach, describe, expect, it } from "vitest";
import {
  addLabel,
  buildKnowledgeGraph,
  DEFAULT_ENTITY_LABELS,
  DEFAULT_RELATION_LABELS,
  defaultKnowledgeGraphForm,
  findsUntypedEntities,
  type KnowledgeGraphForm,
  knowledgeGraphJson,
  knowledgeGraphParams,
  knowledgeGraphRequest,
  readKnowledgeGraphForm,
  readThreshold,
  relationModels,
  splitDocuments,
  textNote,
  typeTones,
} from "./knowledge-graph";

afterEach(() => localStorage.clear());

function form(patch: Partial<KnowledgeGraphForm> = {}): KnowledgeGraphForm {
  return { ...defaultKnowledgeGraphForm(), model: "gliner", text: "Ada met Charles.", ...patch };
}

describe("the knowledge graph request", () => {
  it("splits the text into documents at blank lines", () => {
    expect(splitDocuments("one\n\ntwo\n \n\nthree\n")).toEqual(["one", "two", "three"]);
    expect(splitDocuments("  \n\n ")).toEqual([]);
    expect(textNote("one\n\ntwo")).toBe(
      "Blank lines split the text into documents. 2 documents, 8 characters."
    );
  });

  it("says what it needs before it is sent", () => {
    expect(knowledgeGraphRequest(form({ model: " " }), false).needs).toBe(
      "Choose a model that finds relations."
    );
    expect(knowledgeGraphRequest(form({ text: "\n\n" }), false).needs).toBe("Enter a text.");
    expect(knowledgeGraphRequest(form({ entities: [] }), false).needs).toBe(
      "Add at least one entity label."
    );
    expect(knowledgeGraphRequest(form({ threshold: "1.5" }), false).needs).toBe(
      "Enter a similarity threshold from 0 to 1."
    );
    expect(knowledgeGraphRequest(form({ entities: [] }), true).needs).toBeNull();
  });

  it("sends each document, the labels and the resolver settings", () => {
    const { request } = knowledgeGraphRequest(
      form({ text: "A.\n\nB.", threshold: "0.7", deduplicateRelations: false }),
      false
    );
    expect(request).toEqual({
      model: "gliner",
      inputs: [{ content: "A." }, { content: "B." }],
      schema: {
        relations: DEFAULT_RELATION_LABELS.map((type) => ({ type })),
        entities: DEFAULT_ENTITY_LABELS,
      },
      options: {
        include_confidence: true,
        include_spans: true,
        resolver: {
          similarity_threshold: 0.7,
          type_must_match: true,
          min_entity_confidence: 0,
          min_relation_confidence: 0,
          deduplicate_relations: false,
          track_provenance: true,
        },
      },
    });
  });

  it.each([
    ["Babelscape/rebel-large", ["relations"], true],
    ["custom/renamed-relations", ["relations", "untyped_entities"], true],
    ["custom/gliner-relations", ["relations"], false],
  ])("sends %s a schema it reads", (name, capabilities, untyped) => {
    const listed = [{ name, inputs: ["text"], capabilities }];
    expect(findsUntypedEntities(name, listed)).toBe(untyped);
    const { request } = knowledgeGraphRequest(
      form({
        model: name,
        entities: ["person", "organization"],
        relations: ["person::works_for::organization"],
      }),
      findsUntypedEntities(name, listed)
    );
    if (untyped) {
      expect(request?.schema.entities).toEqual(["ENTITY"]);
      expect(request?.schema.relations).toEqual([{ type: "works_for" }]);
    } else {
      expect(request?.schema.entities).toEqual(["person", "organization"]);
      expect(request?.schema.relations).toEqual([{ type: "person::works_for::organization" }]);
    }
  });

  it("offers the extractors that read text and find relations", () => {
    expect(
      relationModels([
        { name: "a", inputs: ["text"], capabilities: ["relations"] },
        { name: "b", inputs: ["text"], capabilities: ["named_entity_recognition"] },
        { name: "c", inputs: ["image"], capabilities: ["relations"] },
        { name: "d" },
      ])
    ).toEqual(["a", "d"]);
  });

  it("reads a threshold from 0 to 1", () => {
    expect(readThreshold("0.85")).toBe(0.85);
    expect(readThreshold("0")).toBe(0);
    expect(readThreshold("")).toBeNull();
    expect(readThreshold("-1")).toBeNull();
    expect(readThreshold("x")).toBeNull();
  });

  it("adds a label once, trimmed and lower case", () => {
    expect(addLabel(["person"], " Person ")).toEqual(["person"]);
    expect(addLabel(["person"], "Product")).toEqual(["person", "product"]);
    expect(addLabel(["person"], "  ")).toEqual(["person"]);
  });
});

describe("the knowledge graph address", () => {
  it("keeps the request and reads it back", () => {
    const kept = form({
      text: "A.\n\nB.",
      entities: ["person"],
      relations: [],
      threshold: "0.6",
      typeMustMatch: false,
      trackProvenance: false,
    });
    const params = knowledgeGraphParams(kept);
    params.set("model", "gliner");
    expect(params.get("type-must-match")).toBe("no");
    expect(params.has("deduplicate")).toBe(false);
    expect(readKnowledgeGraphForm(params, kept)).toEqual(kept);
  });

  it("takes the default labels when the address names none", () => {
    const read = readKnowledgeGraphForm(
      new URLSearchParams("threshold=0.5&model=m"),
      form({ text: "Ada", entities: [] })
    );
    expect(read?.entities).toEqual(DEFAULT_ENTITY_LABELS);
    expect(read?.relations).toEqual(DEFAULT_RELATION_LABELS);
    expect(read?.threshold).toBe("0.5");
    expect(read?.text).toBe("Ada");
  });

  it("never holds the text", () => {
    const params = knowledgeGraphParams(form({ text: "marker-graph-text" }));
    expect(params.toString()).not.toContain("marker-graph-text");
    expect(params.has("text")).toBe(false);
  });

  it("holds no request without settings, or without a form held", () => {
    const params = knowledgeGraphParams(form({ text: "Ada", threshold: "0.6" }));
    expect(
      readKnowledgeGraphForm(new URLSearchParams("model=m"), form({ text: "Ada" }))
    ).toBeNull();
    expect(readKnowledgeGraphForm(params, null)).toBeNull();
    expect(readKnowledgeGraphForm(params, form({ text: "" }))?.threshold).toBe("0.6");
  });

  it("ignores a text an older address held", () => {
    const params = new URLSearchParams("text=marker-old-text&threshold=0.85");
    expect(readKnowledgeGraphForm(params, null)).toBeNull();
    expect(readKnowledgeGraphForm(params, form({ text: "Ada" }))?.text).toBe("Ada");
  });
});

describe("the knowledge graph result", () => {
  const answer = {
    model: "gliner",
    data: [
      {
        entities: [
          { text: "Elon Musk", label: "person", score: 0.9 },
          { text: "SpaceX", label: "organization", score: 0.8 },
        ],
        relations: [
          { type: "founded", source: { entity_index: 0 }, target: { entity_index: 1 }, score: 0.7 },
          { type: "lost", source: { entity_index: 0 }, target: { entity_index: 5 } },
        ],
      },
      {
        entities: [
          { text: "SPACEX", label: "Organization", score: 0.95 },
          { text: "Hawthorne", label: "location", score: 0.6 },
        ],
        relations: [
          { type: "located_in", source: { entity_index: 0 }, target: { entity_index: 1 } },
        ],
      },
    ],
  };

  it("makes one node of an entity found in several documents, named as found with most confidence", () => {
    const graph = buildKnowledgeGraph(answer);
    expect(
      graph.nodes.map((node) => [node.name, node.type, node.confidence, node.documents])
    ).toEqual([
      ["Elon Musk", "person", 0.9, [1]],
      ["SPACEX", "organization", 0.95, [1, 2]],
      ["Hawthorne", "location", 0.6, [2]],
    ]);
  });

  it("joins relations to their nodes and leaves out one whose end is missing", () => {
    const graph = buildKnowledgeGraph(answer);
    expect(
      graph.edges.map((edge) => [
        edge.sourceName,
        edge.type,
        edge.targetName,
        edge.confidence,
        edge.document,
      ])
    ).toEqual([
      ["Elon Musk", "founded", "SPACEX", 0.7, 1],
      ["SPACEX", "located_in", "Hawthorne", 0, 2],
    ]);
    expect(JSON.parse(knowledgeGraphJson(graph)).edges[0]).toEqual({
      source: "node-0",
      target: "node-1",
      type: "founded",
      confidence: 0.7,
      document: 1,
    });
  });

  it("colors the first five types apart and the rest alike, named once", () => {
    const nodes = ["a", "b", "c", "d", "e", "f", "g"].map((type, at) => ({
      id: `n${at}`,
      name: type,
      type,
      confidence: 1,
      documents: [1],
    }));
    const tones = typeTones(nodes);
    expect(tones.a?.fill).toBe("fill-chart-1");
    expect(tones.f?.label).toBe("Other types");
    expect(tones.g?.label).toBe("");
    expect(tones.g?.fill).toBe(tones.f?.fill);
  });
});
