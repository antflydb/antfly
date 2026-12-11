import type { Page, Route } from "@playwright/test";
import { installTablesApi } from "./tables-api";

/**
 * A mocked API for the model tool specs: the server's own inference connection
 * and a second one, each listing the models given, and the operations each
 * spec answers itself. Every request a tool sends is kept, with its path.
 */

export type ToolModels = Partial<
  Record<
    | "embedders"
    | "rerankers"
    | "chunkers"
    | "extractors"
    | "readers"
    | "transcribers"
    | "generators",
    Array<{ name: string; inputs?: string[]; capabilities?: string[] }>
  >
>;

export interface ToolsApiOptions {
  /** The models of the server's own inference connection. */
  models: ToolModels;
  /** The models of the second connection, "Lab". */
  lab?: ToolModels;
  /** The answers of the operations, by the last part of their path: "rerank". */
  operations?: Record<
    string,
    (body: Record<string, unknown>, route: Route) => Promise<void> | void
  >;
}

function connection(id: string, name: string, models: ToolModels) {
  return {
    id,
    name: id,
    display_name: name,
    kind: "inference",
    status: "connected",
    inference: {
      provider: "antfly",
      configured_model_types: ["embedder", "reranker", "chunker", "extractor", "reader"],
      models,
    },
  };
}

export async function installToolsApi(page: Page, options: ToolsApiOptions) {
  const api = await installTablesApi(page);
  const sent: Array<{ connection: string; operation: string; body: Record<string, unknown> }> = [];
  const listed = {
    connections: [
      connection("local-inference", "Local inference", options.models),
      ...(options.lab ? [connection("lab", "Lab", options.lab)] : []),
    ],
    supported: true,
  };
  await page.route("**/db/v1/connections?**", (route) => route.fulfill({ json: listed }));
  await page.route("**/db/v1/connections", (route) => route.fulfill({ json: listed }));

  const answer = async (route: Route, connectionId: string, operation: string) => {
    const body = (route.request().postDataJSON() ?? {}) as Record<string, unknown>;
    sent.push({ connection: connectionId, operation, body });
    const handler = options.operations?.[operation];
    if (!handler) return route.fulfill({ status: 404, json: { error: "no such operation" } });
    return handler(body, route);
  };
  await page.route(/\/ai\/v1\/(rerank|embed|chunk|extract|read|transcribe)$/, (route) =>
    answer(route, "local-inference", new URL(route.request().url()).pathname.split("/").pop() ?? "")
  );
  await page.route(/\/db\/v1\/connections\/lab\/inference\/[a-z]+$/, (route) =>
    answer(route, "lab", new URL(route.request().url()).pathname.split("/").pop() ?? "")
  );
  return { ...api, sent };
}
