import type { Page } from "@playwright/test";

/**
 * A mocked API that keeps tables and their indexes in the test, for the specs
 * of Tables and Indexes. A change made on one page is there on the next.
 */

export interface TableEntry {
  description?: string;
  documents?: number;
  schema?: Record<string, unknown>;
  indexes: Record<string, Record<string, unknown>>;
}

export async function installTablesApi(page: Page, initial: Record<string, TableEntry> = {}) {
  const tables = new Map(Object.entries(initial));
  const errors: string[] = [];
  page.on("pageerror", (error) => errors.push(`pageerror: ${error.message}`));
  page.on("console", (message) => {
    if (message.type() === "error") errors.push(`console: ${message.text()}`);
  });
  page.on("dialog", (dialog) => {
    errors.push(`dialog: ${dialog.message()}`);
    void dialog.dismiss();
  });

  const tableBody = (name: string, table: TableEntry) => ({
    name,
    ...(table.description ? { description: table.description } : {}),
    indexes: Object.fromEntries(
      Object.entries(table.indexes).map(([index, config]) => [index, { name: index, ...config }])
    ),
    shards: { "shard-0": {} },
    ...(table.schema ? { schema: table.schema } : {}),
    storage_status: { empty: (table.documents ?? 0) === 0, disk_usage: 4096 },
  });
  const indexBody = (table: TableEntry, index: string) => ({
    config: { name: index, ...table.indexes[index] },
    status: { index_type: table.indexes[index]?.type, total_indexed: table.documents ?? 0 },
    shard_status: {},
  });

  await page.route("**/healthz", (route) => route.fulfill({ json: { status: "ok" } }));
  await page.route("**/ai/v1/**", (route) => route.fulfill({ json: { object: "list", data: [] } }));
  await page.route("**/db/v1/**", async (route) => {
    const request = route.request();
    const method = request.method();
    const url = new URL(request.url());
    const notFound = () => route.fulfill({ status: 404, json: { error: "not found" } });

    if (url.pathname === "/db/v1/status") {
      return route.fulfill({
        json: {
          health: "healthy",
          auth_enabled: false,
          index_capabilities: { artifact_sources: true, artifact_sources_state: "available" },
        },
      });
    }
    if (url.pathname === "/db/v1/connections/chatgpt/accounts") {
      return route.fulfill({ json: { accounts: [] } });
    }
    if (url.pathname === "/db/v1/connections") {
      return route.fulfill({ json: { connections: [] } });
    }
    if (url.pathname === "/db/v1/tables") {
      return route.fulfill({
        json: [...tables.entries()].map(([name, table]) => tableBody(name, table)),
      });
    }
    const match = url.pathname.match(
      /^\/db\/v1\/tables\/([^/]+)(?:\/(schema|query|indexes)(?:\/([^/]+))?)?$/
    );
    if (!match?.[1]) return route.fulfill({ json: {} });
    const name = decodeURIComponent(match[1]);
    const table = tables.get(name);
    const [, , part, indexPart] = match;

    if (!part) {
      if (method === "POST") {
        if (table) return route.fulfill({ status: 409, json: { error: "table already exists" } });
        const body = request.postDataJSON() as {
          schema?: Record<string, unknown>;
          indexes?: Record<string, Record<string, unknown>>;
        };
        const created: TableEntry = {
          schema: body.schema ? { version: 0, ...body.schema } : undefined,
          indexes: { full_text_index_v0: { type: "full_text" }, ...(body.indexes ?? {}) },
        };
        tables.set(name, created);
        return route.fulfill({ json: tableBody(name, created) });
      }
      if (!table) return notFound();
      if (method === "DELETE") {
        tables.delete(name);
        return route.fulfill({ status: 204, body: "" });
      }
      return route.fulfill({ json: tableBody(name, table) });
    }
    if (!table) return notFound();
    if (part === "schema" && method === "PUT") {
      const version = typeof table.schema?.version === "number" ? table.schema.version + 1 : 1;
      table.schema = { ...(request.postDataJSON() as Record<string, unknown>), version };
      return route.fulfill({ json: tableBody(name, table) });
    }
    if (part === "query") {
      return route.fulfill({
        json: {
          responses: [
            { hits: { total: { value: table.documents ?? 0, relation: "exact" }, hits: [] } },
          ],
        },
      });
    }
    if (part === "indexes") {
      if (!indexPart) {
        return route.fulfill({
          json: Object.keys(table.indexes).map((index) => indexBody(table, index)),
        });
      }
      const index = decodeURIComponent(indexPart);
      if (method === "POST") {
        if (table.indexes[index]) {
          return route.fulfill({ status: 409, json: { error: "index already exists" } });
        }
        table.indexes[index] = request.postDataJSON() as Record<string, unknown>;
        return route.fulfill({ status: 201, json: {} });
      }
      if (!table.indexes[index]) return notFound();
      if (method === "DELETE") {
        delete table.indexes[index];
        return route.fulfill({ status: 204, body: "" });
      }
      return route.fulfill({ json: indexBody(table, index) });
    }
    return route.fulfill({ json: {} });
  });
  return { tables, errors };
}

export function content(page: Page) {
  return page.locator('[data-slot="console-page"]');
}

export function breadcrumb(page: Page) {
  return page.getByRole("navigation", { name: "breadcrumb" });
}
