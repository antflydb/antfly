import { describe, expect, it } from "vitest";
import {
  clusterErrorMessage,
  clusterOfAnswer,
  clusterRangesPath,
  clusterStatus,
  isNamedTable,
  nodeStatus,
  parseKeepingLargeIntegers,
  rangeText,
} from "./cluster";

const answer = {
  health: "degraded",
  message: "one node is down",
  deployment_mode: "distributed",
  data: {
    nodes: [
      { data_id: 2, api_url: "http://10.0.0.2:8080", state: "healthy", live: false },
      { data_id: 1, api_url: "https://node-1.example", state: "healthy", live: true },
    ],
    ranges: [
      {
        group_id: 7,
        table_id: 70,
        table_name: "orders",
        start_key: "",
        end_key: "m",
        state: "ready",
        leader_data_id: 1,
        disk_bytes: 2048,
      },
      { group_id: 8, table_id: 80, start_key: "m", state: "unknown", disk_bytes: 1024 },
    ],
    replicas: [
      { group_id: 7, data_id: 1 },
      { group_id: 7, data_id: 2 },
    ],
  },
  metadata_info: { raft_status: { leader_id: "1", voters: ["1", "2", "3"] } },
};

describe("clusterOfAnswer", () => {
  const cluster = clusterOfAnswer(answer);

  it("reads the health as a status and keeps the server's message", () => {
    expect(cluster.status).toEqual({ kind: "warn", label: "Degraded" });
    expect(cluster.message).toBe("one node is down");
  });

  it("lists the nodes by ID with their address, health and number of copies", () => {
    expect(cluster.nodes).toEqual([
      { id: "1", healthy: true, address: "node-1.example:443", lastSeen: null, shards: 1 },
      { id: "2", healthy: false, address: "10.0.0.2:8080", lastSeen: null, shards: 1 },
    ]);
    expect(nodeStatus(cluster.nodes[1] as never).label).toBe("Unhealthy");
  });

  it("gives one row per copy of a range, and one row for a range no node holds", () => {
    expect(cluster.ranges.map((range) => [range.table, range.node, range.role])).toEqual([
      ["80", "", null],
      ["orders", "1", "Leader"],
      ["orders", "2", "Follower"],
    ]);
    expect(cluster.ranges[1]).toMatchObject({
      shard: "7",
      state: "Ready",
      range: "From the start to m",
      size: 2048,
      voters: 2,
    });
  });

  it("counts tables, ranges and disk once per range", () => {
    expect([cluster.tables, cluster.rangeCount, cluster.disk]).toEqual([2, 2, 3072]);
  });

  it("names the metadata leader and voters, and has none in a standalone server", () => {
    expect(cluster.metadata).toEqual({ leader: "1", voters: 3 });
    expect(clusterOfAnswer({ ...answer, deployment_mode: "standalone" }).metadata).toBeNull();
  });

  it("reads the shape that holds stores and shards by ID", () => {
    const older = clusterOfAnswer({
      health: "healthy",
      stores: {
        statuses: {
          a: {
            id: "a",
            api_url: "http://a:1",
            state: "Healthy",
            last_seen: "2024-01-09T16:00:00Z",
          },
          b: { id: "b", state: "Unhealthy" },
        },
      },
      shards: {
        statuses: {
          s1: {
            id: "s1",
            table: "docs",
            state: "ready",
            info: {
              byte_range: ["", ""],
              peers: ["a", "b"],
              raft_status: { leader_id: "a", voters: ["a"] },
              shard_stats: { storage: { disk_size: 10 } },
              splitting: true,
            },
          },
        },
      },
    });
    expect(older.nodes.map((node) => [node.id, node.healthy, node.lastSeen, node.shards])).toEqual([
      ["a", true, "2024-01-09T16:00:00Z", 1],
      ["b", false, null, 1],
    ]);
    expect(older.ranges.map((range) => [range.node, range.role, range.state, range.range])).toEqual(
      [
        ["a", "Leader", "Splitting", "Every key"],
        ["b", "Learner", "Splitting", "Every key"],
      ]
    );
  });

  it("reads an answer with nothing in it as an unknown, empty cluster", () => {
    const empty = clusterOfAnswer({});
    expect(empty.status.label).toBe("Unknown");
    expect([empty.nodes, empty.ranges, empty.message]).toEqual([[], [], null]);
  });
});

describe("words and addresses", () => {
  it("has one word for each health", () => {
    expect(clusterStatus("healthy").label).toBe("Healthy");
    expect(clusterStatus("error").label).toBe("Unhealthy");
    expect(clusterStatus(undefined).label).toBe("Unknown");
  });

  it("writes the keys of a range", () => {
    expect(rangeText("a", "m")).toBe("a to m");
    expect(rangeText("m", null)).toBe("m to the end");
    expect(rangeText("", "")).toBe("Every key");
  });

  it("knows a table name from an internal identifier", () => {
    expect(isNamedTable("orders")).toBe(true);
    expect(isNamedTable("table:c49491867d81")).toBe(false);
    expect(isNamedTable("8875385969472149981")).toBe(false);
  });

  it("keeps the filters of Ranges in the address", () => {
    expect(clusterRangesPath()).toBe("/cluster/ranges");
    expect(clusterRangesPath({ table: "orders", node: "2" })).toBe(
      "/cluster/ranges?table=orders&node=2"
    );
  });

  it("never shows the server's text for a failure", () => {
    const refusal = Object.assign(new Error("stack trace"), { status: 500 });
    expect(clusterErrorMessage(refusal)).toBe(
      "The cluster status could not be loaded. Retry in a moment."
    );
  });
});

describe("parseKeepingLargeIntegers", () => {
  it("keeps the digits of a whole number too large for a JavaScript number", () => {
    const parsed = parseKeepingLargeIntegers(
      '{"group_id":3020357500478786680,"data_id":1,"size":1.5,"name":"9007199254740993"}'
    );
    expect(parsed).toEqual({
      group_id: "3020357500478786680",
      data_id: 1,
      size: 1.5,
      name: "9007199254740993",
    });
  });
});
