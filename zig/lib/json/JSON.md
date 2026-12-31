# JSON Library

`lib/json` is a local package that is source-compatible with the common
`std.json` API shape, with a dispatch seam for an in-progress SIMD-backed
parser for full-buffer parsing.

Use this file to answer:

- what "transparent" JSON compatibility means in this repo
- which `std.json` entry points have a SIMD backend today
- how the backend is staged so existing callers do not see behavior drift

## Goal

Callers switch imports from `std.json` to `@import("antfly-json")` and keep
`parseFromSlice`, `parseFromSliceLeaky`, `Value`, `Stringify`, and the common
parse/stringify helpers unchanged. Backend selection (`stdlib` vs `simd`)
happens without changing call sites.

## Non-Goals

- `lib/json` does not replace `std.json.Scanner` or `std.json.Reader` with a
  SIMD implementation.
- Stringification stays on `std.json.Stringify`.
- The custom backend does not change parsing semantics for existing callers;
  where it cannot yet cover a case, it falls back to `std.json` internally
  rather than changing the external API.
- It does not require C++ or an external `simdjson` checkout to build the
  repo.

## Compatibility Boundary

The compatibility target is:

- high-level full-buffer parsing: `parseFromSlice`, `parseFromSliceLeaky`
- common exported types and helpers: `Value`, `ObjectMap`, `Array`, `Parsed`,
  `ParseOptions`, `Stringify`, `fmt`

The intentionally non-transparent area is low-level token streaming through
`Scanner` and `Reader`, and exact internal diagnostics/token-lifetime behavior
for the SIMD path. Those low-level APIs stay re-exported for compatibility but
continue to route through `std.json`.

## Current Backend

`lib/json/src/mod.zig` re-exports the `std.json` surface needed by existing
callers and wraps `parseFromSlice`/`parseFromSliceLeaky` behind backend
selection, with backend-selection metadata exposed so tests can assert
dispatch logic. A standalone `lib-json-test` step in `build.zig` covers this.

A real SIMD stage-1 structural scanner exists under `lib/json`:

- on little-endian targets, stage 1 uses 16-byte masks and quote parity to
  skip punctuation inside strings. Blocks with backslashes, pending escapes
  and trailing partial blocks use the scalar state machine
- stage 1 records quote delimiters
  separately, and records whether the input contains any raw control bytes
  inside strings (so plain-string fast paths can skip repeated per-string
  control-byte rescans when the whole input is already known clean)
- explicit `.simd` requests use a partial SIMD backend built on top of that
  scanner
- that backend includes a `std.json.Value` parser with escape and Unicode
  decoding; both custom parsers use the stage-1 quote index for direct string
  extraction when the current string segment has no escapes
- typed struct parsing matches plain field names directly from the input
  slice without allocating temporary key strings, and typed unknown-field
  skipping validates and skips nested strings without allocating discarded
  string values
- native typed parsing honors `allocate = .alloc_if_needed` for plain
  `[]const u8` string slices and still allocates when escapes force decoding
- typed `.simd` parsing has a native parser for a bounded but useful subset:
  scalars, enums, tagged unions, optionals, arrays, vectors, slices, pointers,
  tuple structs, and non-tuple structs; custom `jsonParse` types stay inside
  the typed `.simd` path via subtree fallback instead of forcing the whole
  containing parse back through `Value`
- escaped-string decoding reserves bounded output capacity up front and
  avoids extra direct-path scans
- everything the native parser does not cover falls back to `std.json`
  parsing

That gives `lib/json` an actual parser component to build on, but not yet a
standalone SIMD DOM/on-demand parser (that is [Open work](#open-work)).

A dedicated `json-bench` executable (`lib/json/bench/json_bench.zig`) compares
`std.json`, `antfly-json` auto-selection, and explicit `.simd` on
representative typed and `Value` payloads; see
[Benchmark Findings](#benchmark-findings) below.

## Backend Contract

Backend selection is explicit and testable. The public contract includes:

- `PreferredBackend = .auto | .stdlib | .simd`
- `Backend = .stdlib | .simd`
- `BackendConfig`
- `BackendSelection`

Rules:

- `parseFromSlice*` uses backend selection
- `parseFromTokenSource*` stays a straight pass-through to `std.json`
- small inputs and documents larger than the 32-bit index range use the scalar path
- unsupported targets always fall back to `stdlib`
- explicit `.simd` and eligible large-slice `.auto` use the partial SIMD backend
- typed objects containing dynamic `Value` fields reuse the outer structural
  index and quote cursor. The dynamic parser consumes exactly one field
- automatic parsing with `ignore_unknown_fields` validates skipped escapes
  and decoded names on SIMD. Explicit value-length limits retain the scanner
- the SIMD path validates non-ASCII input as UTF-8 and uses the standard
  scanner at 128 levels of nesting to bound recursive parser stack use
- a `jsonParseFromSliceLeaky` hook can consume one indexed subtree. Opaque
  scanner-only hooks retain the standard path where detected
- when the custom backend cannot yet cover a case, it falls back internally to
  `std.json` rather than changing the external API

## Validation

Each backend change keeps these checks in place:

- standalone unit tests for backend selection
- parse compatibility tests against representative typed structs
- `Value` parse compatibility tests
- stringify compatibility tests for callers importing `antfly-json`
- benchmark coverage for tiny payloads, medium API payloads, and large
  document arrays

## Open work

- Add an internal SIMD parser implementation for complete input slices only
  (the current native parser does not yet stand fully alone as a SIMD
  DOM/on-demand parser). Requirements once this lands: no source-level change
  for high-level callers; preserve `Parsed(T)` ownership semantics; preserve
  `ParseOptions.allocate` and `max_value_len` behavior where possible; fall
  back to `stdlib` when the SIMD path cannot preserve semantics. First
  realistic target: `parseFromSlice(Value, ...)` and `parseFromSlice` for
  plain structs, arrays, strings, booleans, integers, and floats. Streaming
  token APIs, every corner of number-formatting diagnostics, and full error-path
  parity are explicitly not required for the first version.
- Migrate opt-in call sites that want a local JSON facade onto
  `antfly-json`.
- Add microbenchmarks and payload fixtures that represent real request
  bodies, beyond the current representative `json-bench` payloads.
- Expand compatibility coverage before switching any hot-path call sites to
  the SIMD backend by default.
- String decoding is still the most obvious remaining bottleneck for
  escaped-string-heavy payloads (see Benchmark Findings).
- Keep measuring ignored composite fields. Earlier attempts to build a
  skip tape or validate subtrees separately cost more than recursive skips.

## Risks

- "Transparent" is only honest for high-level full-buffer parsing.
- Future SIMD parsing may not match every `std.json` diagnostic exactly.
- Tiny payloads may regress if backend selection becomes too eager.
- Cross-target support needs explicit fallback behavior (already handled by
  falling back to `stdlib` on unsupported targets).

## Benchmark Findings

The benchmark also compares typed dynamic fields. For changes to the auto
policy, compare the same inputs on the same machine with the same
optimization mode and allocator.

### Historical baseline

The first `zig build json-bench && ./zig-out/bin/json_bench` run on local
`aarch64-macos` showed:

- tiny typed payloads should stay on `stdlib`; explicit `.simd` is slower
  there
- medium typed payloads already benefit from the custom backend, though the
  win is still modest and workload-sensitive
- escaped-string-heavy payloads improved from near parity to a modest win on
  the auto backend, but string decoding is still an obvious remaining
  bottleneck
- the original custom hook benchmark used scanner-only `jsonParse` subtrees
- ignored-unknown typed payloads regress on explicit `.simd` for both plain
  and escape-heavy inputs, pointing more at composite traversal/skip overhead
  than at escape decoding alone
- large `Value` payloads show the clearest upside so far, at roughly `1.3x`
- the stage-1 string-control flag improves plain-string workloads without
  changing behavior, but does not materially fix the ignored-unknown
  regression

That is enough signal to justify the current architecture; further parser work
should be driven by benchmark deltas rather than only by API coverage.

The unconfigured slice functions select their parser at compile time
when possible. In Debug, typed records and x86_64 dynamic trees use the
standard scanner. AArch64 dynamic trees retain automatic dispatch. This
keeps the second implementation out of Debug units that only need the
scanner. `defaultSliceConfig(T)` reports this policy. Configured calls
honor the supplied backend in all modes, so differential tests can force
SIMD. Automatic dispatch starts at 512 bytes on x86_64 and 256 bytes on
AArch64 unless `simd_min_input_len` overrides it.

## Measuring JSON changes without the server

From `zig/`, choose a Git commit with compatible generated OpenAPI types
and JSON sources. Run a single comparison or the complete matrix with

```sh
python3 tools/measure_json_wire.py origin/main --quick --mode debug --operation corpus
python3 tools/measure_json_wire.py origin/main --rounds 7
```

The standalone build uses Git, Zig and Python. Use the pinned Nix Zig on
Linux. The **Zig JSON wire measurements** workflow runs on relevant parser,
benchmark and generator changes. It also accepts a baseline SHA manually.
Use `--summary report.md` to append comparison tables to a local report.

Each JSON line compares two stripped native executables. The five
operations separate migration overhead from changes to existing callers.

| Operation | Reference and workload |
|---|---|
| `read` | Direct `std.json` versus the current default parser for admin requests, a response and a dynamic batch |
| `existing` | The reference revision's `antfly-json` versus the same current reader, reused when running the matrix |
| `write` | Four admin serializers through `std.json.Stringify` |
| `corpus` | All OpenAI object types with field metadata and custom serializers, currently 337. Compile-time fixtures populate scalar optionals and use empty collections. Time is per record |
| `components` | SIMD index construction with heap and fixed storage, then separate decoding on a prebuilt index for ordered and reversed fields, borrowed and copied strings, and escaped text |

Reader fixtures check decoded fields before timing. Writer timings include
allocation, hashing the bytes and freeing them. A checksum mismatch fails
the run. Lower median nanoseconds per operation means higher throughput.

Use `--quick` to reuse local outputs and skip the forced rebuild. Cached
steps are labeled and excluded from compiler comparisons. By default,
the first build uses an empty local cache with the global toolchain cache
retained. The second forces recompilation by editing an options module
with warm dependencies. This measures a one-shot rebuild, distinct from
incremental watch mode. Each entry reports wrapper wall time, compiler
duration and compiler peak RSS. The probes share `zig-out/bin/json-wire`,
so run comparisons serially. The driver removes isolated caches on exit.

These sizes include the benchmark driver and any standard library paths
linked into that executable. They measure the marginal cost of using a
backend in a small program. Avoid extrapolating them to server size or
end-to-end HTTP latency.

### Generated object writers

The OpenAPI generator specializes simple objects with at least three
fields and a strict optional property. It reuses the existing ordered
field metadata to derive static offsets, prequoted ASCII keys and writer
functions shared by field type. Nested values use the standard writer,
including its escaping, number formatting and array handling. Required
nullable properties retain explicit null. Strict optional nulls are
omitted even if the writer would normally print them. Presence unions,
composed schemas and names needing escaping keep their dedicated writers.
