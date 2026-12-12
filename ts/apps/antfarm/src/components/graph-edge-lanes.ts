export const graphIdentity = (value: { table: string; key: string }) =>
  JSON.stringify([value.table, value.key]);

/** Where one edge is drawn among the edges between the same two nodes. */
export interface EdgeLane {
  source: string;
  target: string;
  /** 1 or -1: which way the pair runs, so edges in both directions curve apart. */
  direction: number;
  /** Its place among the edges between the same two nodes, from 0, in the order they came. */
  lane: number;
  /** How many edges join the same two nodes. */
  count: number;
}

/** Lanes in the order the edges came, so a drawing keeps its curves when edges are added. */
export function edgeLanes(edges: ReadonlyArray<{ source: string; target: string }>): EdgeLane[] {
  const buckets = new Map<string, number[]>();
  const lanes = edges.map(({ source, target }, index) => {
    const direction = source < target ? 1 : -1;
    const pair = JSON.stringify(direction === 1 ? [source, target] : [target, source]);
    let bucket = buckets.get(pair);
    if (!bucket) {
      bucket = [];
      buckets.set(pair, bucket);
    }
    const lane = bucket.length;
    bucket.push(index);
    return { source, target, direction, lane, count: 0 };
  });
  for (const bucket of buckets.values())
    for (const index of bucket) lanes[index].count = bucket.length;
  return lanes;
}
