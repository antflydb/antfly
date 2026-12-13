import { type FakeAnswer, stubApi } from "@/test-support/console";

export interface FakeIndex {
  type: string;
  [key: string]: unknown;
}

export interface FakeTable {
  description?: string;
  /** The table's indexes, by name, as their create requests hold them. */
  indexes?: Record<string, FakeIndex>;
  schema?: Record<string, unknown>;
  documents?: Array<Record<string, unknown>>;
  shards?: number;
  migration?: Record<string, unknown>;
  /** What the server reports for each index, by name. */
  indexStatus?: Record<string, Record<string, unknown>>;
}

type Override = (request: {
  method: string;
  path: string;
  body: unknown;
}) => FakeAnswer | undefined;

/**
 * A server that keeps tables and their indexes in memory and answers as the
 * API does, for the pages of Tables and Indexes.
 */
export function fakeTablesServer(initial: Record<string, FakeTable> = {}) {
  const tables = new Map(
    Object.entries(initial).map(([name, table]) => [name, structuredClone(table)])
  );
  const overrides: Override[] = [];
  let artifactSources: Record<string, unknown> | null = {
    artifact_sources: true,
    artifact_sources_state: "available",
  };

  const tableBody = (name: string, table: FakeTable) => ({
    name,
    ...(table.description ? { description: table.description } : {}),
    indexes: Object.fromEntries(
      Object.entries(table.indexes ?? {}).map(([index, config]) => [
        index,
        { name: index, ...config },
      ])
    ),
    shards: Object.fromEntries(
      Array.from({ length: table.shards ?? 1 }, (_, shard) => [`shard-${shard}`, {}])
    ),
    ...(table.schema ? { schema: table.schema } : {}),
    ...(table.migration ? { migration: table.migration } : {}),
    storage_status: { empty: (table.documents ?? []).length === 0, disk_usage: 2048 },
  });
  const indexBody = (table: FakeTable, index: string) => ({
    config: { name: index, ...(table.indexes?.[index] ?? {}) },
    status: {
      index_type: table.indexes?.[index]?.type,
      total_indexed: (table.documents ?? []).length,
      ...(table.indexStatus?.[index] ?? {}),
    },
    shard_status: {},
  });

  const api = stubApi((request) => {
    for (const override of overrides) {
      const answer = override(request);
      if (answer) return answer;
    }
    const { method, body } = request;
    const url = new URL(request.path, "http://antfly.test");
    if (url.pathname === "/db/v1/status") {
      return {
        status: 200,
        body: artifactSources ? { index_capabilities: artifactSources } : {},
      };
    }
    if (url.pathname === "/db/v1/tables" && method === "GET") {
      return {
        status: 200,
        body: [...tables.entries()].map(([name, table]) => tableBody(name, table)),
      };
    }
    const match = url.pathname.match(
      /^\/db\/v1\/tables\/([^/]+)(?:\/(schema|query|indexes)(?:\/([^/]+))?)?$/
    );
    if (!match?.[1]) return undefined;
    const name = decodeURIComponent(match[1]);
    const table = tables.get(name);
    const [, , part, indexPart] = match;

    if (!part) {
      if (method === "POST") {
        if (table) return { status: 409, body: { error: "table already exists" } };
        const create = (body ?? {}) as {
          num_shards?: number;
          schema?: Record<string, unknown>;
          indexes?: Record<string, FakeIndex>;
        };
        const created: FakeTable = {
          shards: create.num_shards ?? 1,
          schema: create.schema ? { version: 0, ...create.schema } : undefined,
          indexes: { full_text_index_v0: { type: "full_text" }, ...(create.indexes ?? {}) },
        };
        tables.set(name, created);
        return { status: 200, body: tableBody(name, created) };
      }
      if (!table) return { status: 404, body: { error: "not found" } };
      if (method === "DELETE") {
        tables.delete(name);
        return { status: 204 };
      }
      return { status: 200, body: tableBody(name, table) };
    }
    if (!table) return { status: 404, body: { error: "not found" } };
    if (part === "schema" && method === "PUT") {
      const version = typeof table.schema?.version === "number" ? table.schema.version + 1 : 1;
      table.schema = { ...(body as Record<string, unknown>), version };
      return { status: 200, body: tableBody(name, table) };
    }
    if (part === "query" && method === "POST") {
      const query = (body ?? {}) as { limit?: number };
      const documents = table.documents ?? [];
      return {
        status: 200,
        body: {
          responses: [
            {
              hits: {
                total: { value: documents.length, relation: "exact" },
                hits: documents
                  .slice(0, query.limit ?? 10)
                  .map((source, at) => ({ _id: `doc-${at}`, _score: 1, _source: source })),
              },
            },
          ],
        },
      };
    }
    if (part === "indexes") {
      const indexes = table.indexes ?? {};
      if (!indexPart) {
        return {
          status: 200,
          body: Object.keys(indexes).map((index) => indexBody(table, index)),
        };
      }
      const index = decodeURIComponent(indexPart);
      if (method === "POST") {
        if (indexes[index]) return { status: 409, body: { error: "index already exists" } };
        table.indexes = { ...indexes, [index]: body as FakeIndex };
        return { status: 201, body: {} };
      }
      if (!indexes[index]) return { status: 404, body: { error: "not found" } };
      if (method === "DELETE") {
        const { [index]: _dropped, ...kept } = indexes;
        table.indexes = kept;
        return { status: 204 };
      }
      return { status: 200, body: indexBody(table, index) };
    }
    return undefined;
  });

  return {
    ...api,
    tables,
    /** Answers the requests it returns an answer for, in place of the server. */
    override: (answer: Override) => overrides.push(answer),
    /** What the server's status says about building indexes from artifacts. Null says nothing. */
    setArtifactSources: (value: Record<string, unknown> | null) => {
      artifactSources = value;
    },
    sent: (method: string, path: string) =>
      api.requests.filter(
        (request) =>
          request.method === method && new URL(request.path, "http://antfly.test").pathname === path
      ),
  };
}
