import { execFileSync } from "node:child_process";
import { mkdtempSync, readdirSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type {
  EnvFlagGate,
  KernelInventoryEntry,
  KernelRoute,
  SourceLink,
} from "../lib/schema/index.ts";
import { readRepoFile, repoRoot } from "./lib.ts";
import { requireUnique } from "./merge.ts";

const NODE_ZIG = "zig/lib/ml/src/graph/node.zig";
const SCHEDULE_ZIG = "zig/lib/tile/src/quant_kernel_schedule.zig";
const INFERENCE_PKG = "zig/pkg/inference";
const KERNELS_M = "zig/pkg/inference/src/backends/metal_kernels.m";
const GENERATED_DIR = "zig/pkg/inference/src/ops/metal/generated";
const INFERENCE_SRC = "zig/pkg/inference/src";

export interface OpKindEntry {
  name: string;
  group: "primitive" | "fused";
  source: SourceLink;
}

/** Parse PrimitiveOp + FusedOp enum members from node.zig. */
export function extractOpKinds(): OpKindEntry[] {
  const content = readRepoFile(NODE_ZIG);
  const out: OpKindEntry[] = [];
  for (const [enumName, group] of [
    ["PrimitiveOp", "primitive"],
    ["FusedOp", "fused"],
  ] as const) {
    const start = content.indexOf(`pub const ${enumName} = enum`);
    if (start < 0) throw new Error(`enum ${enumName} not found in ${NODE_ZIG}`);
    const bodyStart = content.indexOf("{", start);
    const bodyEnd = content.indexOf("\n};", bodyStart);
    if (bodyEnd < 0) throw new Error(`unterminated enum ${enumName}`);
    const body = content.slice(bodyStart, bodyEnd);
    const memberRe = /^[ \t]+([a-z][a-z0-9_]*),[ \t]*(?:\/\/[^\n]*)?$/gm;
    for (const m of body.matchAll(memberRe)) {
      out.push({
        name: m[1],
        group,
        source: { path: NODE_ZIG },
      });
    }
  }
  requireUnique(
    out.map((op) => `${op.group}/${op.name}`),
    "op vocabulary"
  );
  if (out.length < 50) throw new Error(`suspiciously few op kinds parsed: ${out.length}`);
  return out;
}

/** One `metal_routes` row of the `tile-kernel-codegen --inventory` export. */
export interface InventoryMetalRoute {
  format: string;
  row_bucket: string;
  epilogue: string;
  threads_per_threadgroup: number;
  cols_per_threadgroup: number;
  rows_per_threadgroup: number;
  reduction: string;
}

/**
 * The kernel ownership inventory, exported by the one kernel generator:
 * `zig build tile-kernel-codegen -- --inventory <path>`. Set KERNEL_INVENTORY
 * to reuse an export; otherwise this runs the generator (ZIG, default `zig`).
 */
export function readKernelInventory(): { metal_routes: InventoryMetalRoute[] } {
  const given = process.env.KERNEL_INVENTORY;
  if (given) return JSON.parse(readFileSync(given, "utf8"));
  const dir = mkdtempSync(join(tmpdir(), "model-explorer-inventory-"));
  try {
    const path = join(dir, "kernel-inventory.json");
    execFileSync(
      process.env.ZIG ?? "zig",
      ["build", "tile-kernel-codegen", "--", "--inventory", path],
      { cwd: join(repoRoot, INFERENCE_PKG), stdio: ["ignore", "ignore", "inherit"] }
    );
    return JSON.parse(readFileSync(path, "utf8"));
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

/** Metal small-batch quant routes and their dispatch schedules. */
export function extractSchedules(): KernelRoute[] {
  return parseSchedules(readKernelInventory());
}

export function parseSchedules(inventory: { metal_routes?: InventoryMetalRoute[] }): KernelRoute[] {
  const rows = inventory.metal_routes;
  if (!Array.isArray(rows) || rows.length === 0)
    throw new Error("kernel inventory has no metal_routes");
  const routes: KernelRoute[] = rows.map((row) => {
    for (const key of ["format", "row_bucket", "epilogue", "reduction"] as const)
      if (typeof row[key] !== "string") throw new Error(`metal route field ${key} is not a string`);
    for (const key of [
      "threads_per_threadgroup",
      "cols_per_threadgroup",
      "rows_per_threadgroup",
    ] as const)
      if (!Number.isInteger(row[key]))
        throw new Error(`metal route field ${key} is not an integer`);
    return {
      id: `${row.format}/${row.row_bucket}/${row.epilogue}`,
      format: row.format,
      rowBucket: row.row_bucket,
      epilogue: row.epilogue,
      schedule: {
        threadsPerThreadgroup: row.threads_per_threadgroup,
        colsPerThreadgroup: row.cols_per_threadgroup,
        rowsPerThreadgroup: row.rows_per_threadgroup,
        reduction: row.reduction,
      },
      generated: true,
      source: { path: SCHEDULE_ZIG },
    };
  });
  requireUnique(
    routes.map((route) => route.id),
    "kernel routes"
  );
  return routes;
}

const FAMILY_RULES: Array<[RegExp, KernelInventoryEntry["family"]]> = [
  [/(lora|adamw|training|_bwd|backward|bce|grad)/, "training"],
  [/moe/, "moe"],
  [/(gliner|deberta|disentangled)/, "gliner"],
  [/(florence|vision|conv2d|conv1d|window_pack|window_unpack|channel_scores)/, "vision"],
  [/(attention|sdpa|paged)/, "attention"],
  [/_mm(_|$)|_mm_sg/, "mm_sg"],
  [/(pair_activation|pair_linear|head_rms_rope|rms_norm_add|post_residual|pair_)/, "fusion"],
  [/(sample|argmax|top8|topk|lm_head)/, "sampling"],
  [/(kv|polar4|turbo3|compressed_attention|_key$|_key_)/, "kv"],
  [/(rms|norm|rope)/, "norm_rope"],
  [/(cpy|get_rows|set_rows|transpose|concat|slice|broadcast|convert|embed|dtype)/, "data_movement"],
  [/linear/, "matvec"],
];

function classifyKernel(name: string): KernelInventoryEntry["family"] {
  for (const [re, family] of FAMILY_RULES) if (re.test(name)) return family;
  return "other";
}

/**
 * Blank out `//` and `/* *\/` comments with spaces so declaration scans cannot
 * match commented-out code. Offsets and newlines are preserved.
 */
function blankComments(src: string): string {
  return src
    .replace(/\/\*[\s\S]*?\*\//g, (m) => m.replace(/[^\n]/g, " "))
    .replace(/\/\/[^\n]*/g, (m) => " ".repeat(m.length));
}

/** Source owners may nest within one generator, never across generators. */
export function generatedRegionSpans(source: string): Array<[number, number]> {
  const spans: Array<[number, number]> = [];
  const stack: Array<{ owner: string; start: number }> = [];
  for (const marker of source.matchAll(
    /^[ \t]*\/\/ (quant-kernel-codegen|tile-codegen):(begin|end)\b[^\n]*/gm
  )) {
    const owner = marker[1];
    if (marker[2] === "begin") {
      if (stack.length && stack.at(-1)!.owner !== owner)
        throw new Error("overlapping generator owners");
      stack.push({ owner, start: marker.index });
    } else {
      const open = stack.pop();
      if (!open || open.owner !== owner) throw new Error("unpaired generator markers");
      if (!stack.length) spans.push([open.start, marker.index]);
    }
  }
  if (stack.length) throw new Error("unclosed generator region");
  return spans;
}

/** Scan metal_kernels.m + generated/*.metal for `kernel void <name>`. */
export function extractKernelInventory(): KernelInventoryEntry[] {
  const seen = new Map<string, KernelInventoryEntry>();

  const mContent = readRepoFile(KERNELS_M);
  const regions = generatedRegionSpans(mContent);
  // Plain kernels, plus template instances (`template [[host_name("x")]]
  // kernel ...`); a templated definition is not itself a host function.
  const kernelRe =
    /(template\s*<[^>]*>\\n"\s*")?kernel void ([a-zA-Z0-9_]+)|host_name\(\\"([a-zA-Z0-9_]+)\\"\)|(?:ANTFLY_MSL_ABI_[A-Z0-9_]+\(|ANTFLY_PAGED_KV_SEED\([^,]+,\s*)(antfly_[a-zA-Z0-9_]+|antfly_[a-zA-Z0-9_]+)\)/g;
  for (const m of blankComments(mContent).matchAll(kernelRe)) {
    if (m[1]) continue;
    const name = m[2] ?? m[3] ?? m[4];
    if (seen.has(name)) continue;
    const inGenerated = regions.some(([start, end]) => m.index > start && m.index < end);
    seen.set(name, {
      name,
      family: classifyKernel(name),
      generated: inGenerated,
      source: { path: KERNELS_M },
    });
  }

  for (const file of readdirSync(join(repoRoot, GENERATED_DIR)).sort()) {
    if (!file.endsWith(".metal")) continue;
    const rel = `${GENERATED_DIR}/${file}`;
    const content = readRepoFile(rel);
    const re = /kernel void ([a-zA-Z0-9_]+)/g;
    for (const g of blankComments(content).matchAll(re)) {
      const name = g[1];
      const entry: KernelInventoryEntry = {
        name,
        family: classifyKernel(name),
        generated: true,
        source: { path: rel },
      };
      // Prefer the generated-file location for generated kernels.
      seen.set(name, entry);
    }
  }

  const inventory = [...seen.values()].sort((a, b) =>
    a.name < b.name ? -1 : a.name > b.name ? 1 : 0
  );
  if (inventory.length < 300)
    throw new Error(`suspiciously few kernels found: ${inventory.length}`);
  return inventory;
}

function inferFlagKind(name: string): EnvFlagGate["kind"] {
  if (/_MB$/.test(name)) return "mb";
  if (/_BYTES$/.test(name)) return "bytes";
  if (/_CAPACITY$/.test(name)) return "int";
  if (/(_COUNT|_THREADS|_CHUNK|_MIN_KV|_SIZE|_LIMIT|_MAX|_ROWS|_COLS)$/.test(name)) return "int";
  if (/(DISABLE|ENABLE|FORCE|STRICT|TRACE|DEBUG)/.test(name)) return "bool";
  return "unknown";
}

/** Textual ANTFLY_ references, including comments/tests; kinds are inferred from names. */
export function extractEnvFlags(): EnvFlagGate[] {
  const byName = new Map<string, { links: SourceLink[]; count: number }>();
  const walk = (relDir: string) => {
    for (const entry of readdirSync(join(repoRoot, relDir), { withFileTypes: true }).sort((a, b) =>
      a.name < b.name ? -1 : a.name > b.name ? 1 : 0
    )) {
      const rel = `${relDir}/${entry.name}`;
      if (entry.isDirectory()) {
        if (entry.name === "generated") continue;
        walk(rel);
      } else if (entry.name.endsWith(".zig") || entry.name.endsWith(".m")) {
        const content = readRepoFile(rel);
        // Both-side boundaries: prefix string literals like
        // "ANTFLY_METAL_DISABLE_" must not register (truncated or otherwise).
        const re = /(?<![A-Z0-9_])ANTFLY_[A-Z0-9][A-Z0-9_]{2,}[A-Z0-9](?![A-Z0-9_])/g;
        for (const m of content.matchAll(re)) {
          const name = m[0];
          const rec = byName.get(name) ?? { links: [], count: 0 };
          rec.count++;
          if (rec.links.length < 5 && !rec.links.some((link) => link.path === rel)) {
            rec.links.push({ path: rel });
          }
          byName.set(name, rec);
        }
      }
    }
  };
  walk(INFERENCE_SRC);
  const flags = [...byName.entries()]
    .map(([name, rec]) => ({
      name,
      kind: inferFlagKind(name),
      occurrences: rec.count,
      sources: rec.links,
    }))
    .sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
  if (flags.length < 200) throw new Error(`suspiciously few env flags found: ${flags.length}`);
  return flags;
}
