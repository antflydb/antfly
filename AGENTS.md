# AGENTS.md

Guidance for coding agents (Claude Code, Codex, and others) working in this repository. Project layout, commands, and testing live in `CLAUDE.md`.

## Worktrees

- Do branch work in a git worktree under `.worktrees/` at the repository root, never in `/tmp`, `~/.cache`, or a sibling directory:

  ```bash
  git fetch origin
  git worktree add -b <branch> .worktrees/<name> origin/main
  ```

- Name the directory after the branch (`fix/foo-bar` → `.worktrees/fix-foo-bar`).
- When the branch is merged or abandoned, run `git worktree remove .worktrees/<name>` and `git worktree prune`.

## Build caches

- Use Nix Zig from `scripts/ci/toolchain-policy.json` for release archives (including Darwin) and Linux benchmarks.
- Use the worktree's own caches: `.zig-cache/` and `zig-out/` for Zig, `rs/target/` for Rust. Never point `--cache-dir`, `ZIG_LOCAL_CACHE_DIR`, or `CARGO_TARGET_DIR` outside the worktree.
- Never create a temporary cache directory (`mktemp`, `~/.cache/antfly-*`, `/tmp/...`) for builds or tests. If a task needs an isolated cache, put it inside the worktree and delete it before finishing.
- Reuse one `zig-out` prefix instead of accumulating `zig-out-<variant>` directories.
- For memory-bounded one-shot Zig builds and tests, run `python3 tools/run_bounded_zig_build.py -- build <step> [flags]` from `zig/`. For standalone inference builds run `python3 ../../tools/run_bounded_zig_build.py -- build <step> [flags]` from `zig/pkg/inference/`. Both `make -C zig build` and `make -C zig test` use this wrapper from the repository root.
- Prefer the default local cache. The wrapper also recognizes private worktree caches selected with `--cache-dir` or `ZIG_LOCAL_CACHE_DIR`. With Zig 0.17.0 on macOS and Linux, the graph records completed compiler steps. The wrapper retires superseded outputs after a successful rebuild. It also limits untracked compiler outputs to a soft 8 GiB per cache, protecting recent files and referenced inputs. Failed builds record completed dependencies without deleting files. Plain `zig build` from `zig/` or `zig/pkg/inference/` automatically processes the preceding build’s completed compiler steps before the next compilation. Watch mode skips cleanup. See [cache behavior and exceptions](zig/README.md#reusing-local-build-outputs).
- For an edit-and-test loop, run `make -C zig watch WATCH_STEP=<step> WATCH_FILTER="<test name>"` (default step: `antfly-storage-db-test`). On Linux, measured incremental storage edits rebuilt in about 5 seconds instead of over 2 minutes. macOS defaults to ordinary watch because Zig 0.17's incremental Mach-O linker panics on linked archives; `WATCH_INCREMENTAL=true` opts in when testing newer compilers. Incremental state lives in the watching process; a one-shot `-fincremental` build does not retain it. Stop watch when done.
- External conformance and recall fixtures are the one shared exception: they are immutable, hash-verified downloads cached once under `~/.cache/antfly/conformance-fixtures` (the `-Dconformance-fixtures` default). Don't redirect them into `/tmp` or a per-task directory.

## Native kernel work

For changes under `zig/pkg/inference`, follow the shared native program rules in
`zig/pkg/inference/src/ops/AGENTS.md` and the owner/workflow map in
`docs/design/inference/kernel-authoring.md`. These rules also apply to numerical
sources under `src/backends`, `src/tile` and `zig/lib/tile`.

`zig/pkg/inference/AGENTS.md` lists the tier 1 models and the rule that models
run on the `ComputeBackend` ops path.
