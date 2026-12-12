import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { type FakeAnswer, renderConsole, stubApi } from "@/test-support/console";
import { ClusterNodesPage } from "./ClusterNodesPage";
import { ClusterPage } from "./ClusterPage";
import { ClusterRangesPage } from "./ClusterRangesPage";

vi.mock("@/hooks/use-auth", () => ({ useAuth: () => ({ credentials: null }) }));
vi.mock("@/hooks/use-api-config", () => ({ useApiConfig: () => ({ apiUrl: "/db/v1" }) }));

beforeAll(() => {
  // Radix Select measures and scrolls, which jsdom does not do.
  Element.prototype.scrollIntoView ??= () => {};
  Element.prototype.hasPointerCapture ??= () => false;
  Element.prototype.releasePointerCapture ??= () => {};
  globalThis.ResizeObserver ??= class {
    observe() {}
    unobserve() {}
    disconnect() {}
  };
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

/** A cluster of two nodes and `tables` tables, each with one range held by both nodes. */
function clusterAnswer(tables: string[], extra: Record<string, unknown> = {}) {
  return {
    health: "healthy",
    deployment_mode: "distributed",
    data: {
      nodes: [
        { data_id: 1, api_url: "http://10.0.0.1:8080", state: "healthy", live: true },
        { data_id: 2, api_url: "http://10.0.0.2:8080", state: "unhealthy", live: true },
      ],
      ranges: tables.map((table, at) => ({
        group_id: at + 1,
        table_id: at + 1,
        table_name: table,
        start_key: "",
        end_key: null,
        state: "ready",
        leader_data_id: 1,
        disk_bytes: 1024,
      })),
      replicas: tables.flatMap((_table, at) => [
        { group_id: at + 1, data_id: 1 },
        { group_id: at + 1, data_id: 2 },
      ]),
    },
    metadata_info: { raft_status: { leader_id: "1", voters: ["1", "2"] } },
    ...extra,
  };
}

function fakeServer(answer: () => FakeAnswer) {
  return stubApi(({ method, path }) =>
    method === "GET" && path === "/db/v1/cluster" ? answer() : undefined
  );
}

const routes = {
  "/cluster": <ClusterPage />,
  "/cluster/nodes": <ClusterNodesPage />,
  "/cluster/ranges": <ClusterRangesPage />,
};

const address = () => screen.getByTestId("address").textContent;

describe("Cluster", () => {
  it("shows the status, the facts, the nodes and the ranges", async () => {
    fakeServer(() => ({
      status: 200,
      body: clusterAnswer(["orders", "docs"], { message: "all nodes report" }),
    }));
    renderConsole(routes, "/cluster");
    expect(await screen.findByRole("heading", { level: 1, name: "Cluster" })).toBeTruthy();
    expect(screen.getAllByText("Healthy").length).toBeGreaterThan(0);
    const facts = screen.getByText("Data nodes").closest("dl") as HTMLElement;
    expect(facts.textContent).toContain("Data nodes2");
    expect(facts.textContent).toContain("Tables2");
    expect(facts.textContent).toContain("Ranges2");
    expect(facts.textContent).toContain("Disk2.0 KiB");
    expect(facts.textContent).toContain("Metadata leader1");
    expect(facts.textContent).toContain("Metadata voters2");
    expect(facts.textContent).toContain("all nodes report");
    const nodes = screen.getByRole("table", { name: "Nodes" });
    expect(within(nodes).getByRole("row", { name: /10\.0\.0\.2:8080/ }).textContent).toContain(
      "Unhealthy"
    );
    const ranges = screen.getByRole("table", { name: "Ranges" });
    expect(within(ranges).getAllByRole("row")).toHaveLength(5);
    expect(within(ranges).getAllByText("Leader")).toHaveLength(2);
    expect(within(ranges).getAllByRole("link", { name: "orders" })[0]?.getAttribute("href")).toBe(
      "/tables/orders"
    );
    // Ten rows or fewer are shown whole, so nothing links to the full lists.
    expect(screen.queryByRole("link", { name: "All ranges" })).toBeNull();
  });

  it("offers the refresh interval beside Refresh cluster, and reads the cluster again when asked", async () => {
    const api = fakeServer(() => ({ status: 200, body: clusterAnswer(["orders"]) }));
    renderConsole(routes, "/cluster");
    await screen.findByRole("table", { name: "Nodes" });
    expect(screen.getByRole("combobox", { name: "Auto refresh" }).textContent).toBe(
      "Every 10 seconds"
    );
    fireEvent.click(screen.getByRole("button", { name: "Refresh cluster" }));
    await waitFor(() => expect(api.requests).toHaveLength(2));
  });

  it("reads the interval from the address", async () => {
    fakeServer(() => ({ status: 200, body: clusterAnswer(["orders"]) }));
    renderConsole(routes, "/cluster?refresh=off");
    await screen.findByRole("table", { name: "Nodes" });
    expect(screen.getByRole("combobox", { name: "Auto refresh" }).textContent).toBe("Off");
  });

  it("links to the full lists when a section has more than ten rows", async () => {
    const tables = Array.from({ length: 6 }, (_unused, at) => `t${at}`);
    fakeServer(() => ({ status: 200, body: clusterAnswer(tables) }));
    renderConsole(routes, "/cluster");
    const all = await screen.findByRole("link", { name: "All ranges" });
    expect(all.getAttribute("href")).toBe("/cluster/ranges");
    expect(within(screen.getByRole("table", { name: "Ranges" })).getAllByRole("row")).toHaveLength(
      11
    );
  });

  it("leaves out the metadata facts and the sections with nothing in a standalone server", async () => {
    fakeServer(() => ({
      status: 200,
      body: { health: "healthy", deployment_mode: "standalone", data: { nodes: [], ranges: [] } },
    }));
    renderConsole(routes, "/cluster");
    await screen.findByText("Data nodes");
    expect(screen.queryByText("Metadata leader")).toBeNull();
    expect(screen.queryByText("Disk")).toBeNull();
    expect(screen.queryByRole("table")).toBeNull();
  });

  it("shows one notice to a person who may not read the status", async () => {
    fakeServer(() => ({ status: 403, body: { error: "forbidden" } }));
    renderConsole(routes, "/cluster");
    expect(await screen.findByText(/may not read the status of this cluster/)).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Refresh cluster" })).toBeNull();
  });

  it("shows an error with a retry, in a sentence of its own", async () => {
    let fail = true;
    fakeServer(() =>
      fail
        ? { status: 400, body: { error: "raft exploded" } }
        : { status: 200, body: clusterAnswer(["orders"]) }
    );
    renderConsole(routes, "/cluster");
    expect(await screen.findByText(/could not be loaded/)).toBeTruthy();
    expect(screen.queryByText(/raft exploded/)).toBeNull();
    fail = false;
    fireEvent.click(screen.getByRole("button", { name: /Retry/ }));
    expect(await screen.findByRole("table", { name: "Nodes" })).toBeTruthy();
  });
});

describe("Nodes", () => {
  it("lists every node as a record", async () => {
    fakeServer(() => ({ status: 200, body: clusterAnswer(["orders"]) }));
    renderConsole(routes, "/cluster/nodes");
    const table = await screen.findByRole("table", { name: "Nodes" });
    expect(within(table).getAllByRole("row")).toHaveLength(3);
    expect(within(table).queryAllByRole("link")).toHaveLength(0);
    expect(within(table).getByRole("row", { name: /10\.0\.0\.1:8080/ }).textContent).toContain(
      "Just now"
    );
  });

  it("says what a node is when none is reported", async () => {
    fakeServer(() => ({ status: 200, body: { health: "healthy", data: {} } }));
    renderConsole(routes, "/cluster/nodes");
    expect(await screen.findByText(/No nodes reported/)).toBeTruthy();
  });
});

describe("Ranges", () => {
  it("lists every copy with its range and voters, and filters from the address", async () => {
    fakeServer(() => ({ status: 200, body: clusterAnswer(["orders", "docs"]) }));
    renderConsole(routes, "/cluster/ranges?table=orders&node=2");
    const table = await screen.findByRole("table", { name: "Ranges" });
    const rows = within(table).getAllByRole("row");
    expect(rows).toHaveLength(2);
    expect(rows[1]?.textContent).toContain("Follower");
    expect(rows[1]?.textContent).toContain("Every key");
    expect(within(table).getByRole("columnheader", { name: "Voters" })).toBeTruthy();
  });

  it("keeps the other filter when one changes", async () => {
    fakeServer(() => ({ status: 200, body: clusterAnswer(["orders", "docs"]) }));
    renderConsole(routes, "/cluster/ranges?table=orders");
    await screen.findByRole("table", { name: "Ranges" });
    fireEvent.click(screen.getByLabelText("Node"));
    fireEvent.click(await screen.findByRole("option", { name: "2" }));
    await waitFor(() => expect(address()).toBe("/cluster/ranges?table=orders&node=2"));
  });

  it("pages a long list in the address", async () => {
    const tables = Array.from({ length: 30 }, (_unused, at) => `t${String(at).padStart(2, "0")}`);
    fakeServer(() => ({ status: 200, body: clusterAnswer(tables) }));
    renderConsole(routes, "/cluster/ranges?page=2");
    const table = await screen.findByRole("table", { name: "Ranges" });
    expect(within(table).getAllByRole("row")).toHaveLength(11);
  });
});
