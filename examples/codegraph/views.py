#!/usr/bin/env python3
"""Branch and commit views of the code graph.

A snapshot is a full table of one or more repositories at fixed commits. A
view is an overlay table that holds only the documents that differ between a
snapshot and another commit, branch or working tree of each repository, plus
tombstones for documents that no longer exist. Document keys are the same in
every layer, so an edge stored in the snapshot reaches the overlay's version
of its target, and readers resolve a key in the overlay first.

  views.py snapshot <table> name=/path/to/git/checkout@commit ...
  views.py create <view> <repo> <ref> [--base <table>] [--git <checkout>]
                    [--and <repo> <ref> [--git <checkout>]]...
                                           ref: commit, branch, or WORKTREE;
                                           the nearest snapshot unless --base
  views.py merge <view>                    fold the view into its snapshot
  views.py delete <view>
  views.py list

Environment: ANTFLY_URL (default http://127.0.0.1:8080), CODEGRAPH_STATE
(default ./.codegraph-state) for exported trees and extraction caches.
"""

import hashlib
import json
import os
import subprocess
import sys
import time
from concurrent.futures import ProcessPoolExecutor

import extract
import httpx
import load

URL = os.environ.get("ANTFLY_URL", "http://127.0.0.1:8080").rstrip("/") + "/db/v1"
STATE = os.path.abspath(os.environ.get("CODEGRAPH_STATE", ".codegraph-state"))
REGISTRY = "codegraph_views"
client = httpx.Client(base_url=URL, timeout=600)


def git(repo_dir: str, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", repo_dir, *args], check=True, capture_output=True, text=True
    ).stdout


def log(msg: str):
    print(msg, file=sys.stderr)


# ---- registry ---------------------------------------------------------------


def registry_get(key: str) -> dict | None:
    r = client.post(
        f"/tables/{REGISTRY}/query", json={"filter_query": {"ids": [key]}, "limit": 1}
    )
    if r.status_code >= 300:
        return None
    found = r.json()["responses"][0]["hits"]["hits"]
    return json.loads(found[0]["_source"]["record"]) if found else None


def registry_all() -> dict:
    r = client.post(f"/tables/{REGISTRY}/query", json={"limit": 1000})
    if r.status_code >= 300:
        return {}
    return {
        h["_id"]: json.loads(h["_source"]["record"])
        for h in r.json()["responses"][0]["hits"]["hits"]
    }


def registry_put(key: str, record: dict):
    r = client.post(f"/tables/{REGISTRY}", json={"num_shards": 1})
    if r.status_code >= 300 and "exist" not in r.text:
        raise SystemExit(f"create registry failed: {r.status_code} {r.text[:200]}")
    load.send_batches(
        client,
        REGISTRY,
        [(key, {"record": json.dumps(record), "type": record["type"]})],
    )


def registry_delete(key: str):
    load.send_batches(client, REGISTRY, [], [key])


# ---- trees and extraction ---------------------------------------------------


def export_tree(repo_dir: str, commit: str, dest: str):
    """A clean copy of the tracked files at a commit."""
    if os.path.isdir(dest):
        return
    os.makedirs(dest + ".tmp", exist_ok=True)
    archive = subprocess.Popen(
        ["git", "-C", repo_dir, "archive", commit], stdout=subprocess.PIPE
    )
    subprocess.run(["tar", "-x", "-C", dest + ".tmp"], stdin=archive.stdout, check=True)
    if archive.wait() != 0:
        raise SystemExit(f"git archive {commit} failed")
    os.rename(dest + ".tmp", dest)


def indexable(path: str) -> bool:
    """The same files extract.source_files walks to."""
    parts = path.split("/")
    if any(d in extract.SKIP_DIRS or d.startswith(".") for d in parts[:-1]):
        return False
    return os.path.splitext(path)[
        1
    ] in extract.EXT_LANG and not extract.SKIP_FILE.search(path)


def extract_paths(root: str, paths: list[str]) -> list[dict]:
    wanted = [
        p for p in paths if indexable(p) and os.path.isfile(os.path.join(root, p))
    ]
    if not wanted:
        return []
    with ProcessPoolExecutor(max_workers=os.cpu_count()) as pool:
        found = [
            rec
            for rec in pool.map(
                extract.extract_file, [(root, p) for p in wanted], chunksize=16
            )
            if rec is not None
        ]
    # The loader reads the JSON form, where a receiver reference is a list.
    return json.loads(json.dumps(found))


def read_jsonl(path: str) -> list[dict]:
    with open(path) as fh:
        return [json.loads(line) for line in fh]


def write_jsonl(path: str, records: list[dict]):
    with open(path + ".tmp", "w") as fh:
        fh.writelines(json.dumps(rec) + "\n" for rec in records)
    os.replace(path + ".tmp", path)


def digest(doc: dict) -> str:
    return hashlib.sha1(json.dumps(doc, sort_keys=True).encode()).hexdigest()


def digests(docs: list) -> dict:
    return {key: digest(doc) for key, doc in docs}


def state_dir(table: str, repo: str) -> str:
    d = os.path.join(STATE, table, repo)
    os.makedirs(d, exist_ok=True)
    return d


# ---- snapshot ---------------------------------------------------------------


def snapshot(table: str, specs: list[str]):
    load.create_table(client, table)
    load.create_graph(client, table, table)
    record = registry_get(f"snapshot:{table}") or {
        "type": "snapshot",
        "table": table,
        "repos": {},
    }
    for spec in specs:
        name, rest = spec.split("=", 1)
        repo_dir, ref = rest.rsplit("@", 1)
        commit = git(repo_dir, "rev-parse", ref).strip()
        d = state_dir(table, name)
        tree = os.path.join(d, f"tree-{commit[:12]}")
        export_tree(repo_dir, commit, tree)
        t0 = time.time()
        records = extract_paths(tree, list(extract.source_files(tree)))
        log(
            f"{name}@{commit[:10]}: extracted {len(records)} files in {time.time() - t0:.0f}s"
        )
        docs = load.resolve(name, records, tree)
        t0 = time.time()
        load.send_batches(client, table, docs, label=name)
        log(f"{name}: loaded {len(docs)} docs in {time.time() - t0:.0f}s")
        write_jsonl(os.path.join(d, "base.jsonl"), records)
        with open(os.path.join(d, "base.digests.json"), "w") as fh:
            json.dump(digests(docs), fh)
        record["repos"][name] = {
            "git": os.path.abspath(repo_dir),
            "commit": commit,
            "tree": tree,
        }
    registry_put(f"snapshot:{table}", record)


# ---- views ------------------------------------------------------------------


def nearest_snapshot(
    repo: str, repo_dir: str | None, commit: str | None, only: str | None = None
) -> tuple[dict, dict]:
    """The snapshot holding `repo` whose commit is the fewest commits away."""
    best = None
    for record in registry_all().values():
        if (
            record["type"] != "snapshot"
            or repo not in record["repos"]
            or (only and record["table"] != only)
        ):
            continue
        base = record["repos"][repo]
        distance = 0
        if commit:
            try:
                left, right = git(
                    repo_dir or base["git"],
                    "rev-list",
                    "--left-right",
                    "--count",
                    f"{base['commit']}...{commit}",
                ).split()
                distance = int(left) + int(right)
            except subprocess.CalledProcessError:
                distance = 1 << 30
        if best is None or distance < best[0]:
            best = (distance, record, base)
    if best is None:
        raise SystemExit(f"no snapshot holds repository {repo}")
    log(f"snapshot {best[1]['table']} is {best[0]} commits from the target")
    return best[1], best[2]


def changed_paths(
    repo_dir: str, base_commit: str, commit: str | None
) -> tuple[list[str], list[str]]:
    """(present, deleted) paths that differ from the base. No commit: working tree."""
    spec = [base_commit, commit] if commit else [base_commit]
    out = git(repo_dir, "diff", "--name-status", "--no-renames", "-z", *spec).split(
        "\0"
    )
    present, deleted = [], []
    for status, path in zip(out[0::2], out[1::2]):
        (deleted if status == "D" else present).append(path)
    if not commit:
        present += [
            p
            for p in git(
                repo_dir, "ls-files", "--others", "--exclude-standard", "-z"
            ).split("\0")
            if p
        ]
    return present, deleted


def repo_changes(
    view: str,
    repo: str,
    ref: str,
    repo_dir: str | None,
    base_table: str | None,
) -> tuple[list, list, dict]:
    """One repository's part of a view: documents, tombstones, registry entry."""
    worktree = ref == "WORKTREE"
    probe = repo_dir
    if probe is None:
        probe = next(
            r["repos"][repo]["git"]
            for r in registry_all().values()
            if r["type"] == "snapshot" and repo in r["repos"]
        )
    commit = None if worktree else git(probe, "rev-parse", ref).strip()
    # A working tree is nearest to the snapshot nearest its checked-out commit.
    snap, base = nearest_snapshot(
        repo, probe, commit or git(probe, "rev-parse", "HEAD").strip(), base_table
    )
    repo_dir = repo_dir or base["git"]
    table = snap["table"]
    d = state_dir(table, repo)
    if worktree:
        tree = repo_dir
    else:
        tree = os.path.join(d, f"tree-{commit[:12]}")
        export_tree(repo_dir, commit, tree)
    present, deleted = changed_paths(repo_dir, base["commit"], commit)
    t0 = time.time()
    changed = extract_paths(tree, present)
    gone = set(present) | set(deleted)
    records = [
        f for f in read_jsonl(os.path.join(d, "base.jsonl")) if f["path"] not in gone
    ] + changed
    log(
        f"{view}: {repo}: {len(present)} changed and {len(deleted)} deleted paths, {len(changed)} indexed, extracted in {time.time() - t0:.1f}s"
    )
    docs = load.resolve(repo, records, tree)
    with open(os.path.join(d, "base.digests.json")) as fh:
        base_digests = json.load(fh)
    # The overlay is exactly the documents that differ, wherever the
    # difference comes from: an edited file, or an unchanged caller whose
    # call now resolves to a different symbol.
    keys = {key for key, _ in docs}
    upserts = [(key, doc) for key, doc in docs if base_digests.get(key) != digest(doc)]
    tombstones = [
        (key, {"repo": repo, "kind": "tombstone", "deleted": True, **load.no_edges()})
        for key in base_digests
        if key not in keys
    ]
    write_jsonl(os.path.join(d, f"view-{view}.jsonl"), records)
    entry = {
        "ref": ref, "git": os.path.abspath(repo_dir), "commit": commit, "tree": tree,
        "base_table": table, "base_commit": base["commit"], "total": len(docs),
    }  # fmt: skip
    return upserts, tombstones, entry


def build_view(
    view: str, parts: list[tuple[str, str, str | None]], base_table: str | None = None
) -> dict:
    """`parts` is (repository, ref, checkout) for each repository of the view.

    Every repository's changes go into the one overlay table, so they must
    share a snapshot table: the first repository's nearest one, or `--base`.
    """
    upserts, tombstones, repos = [], [], {}
    for repo, ref, repo_dir in parts:
        more, gone, entry = repo_changes(view, repo, ref, repo_dir, base_table)
        base_table = entry.pop("base_table")
        upserts += more
        tombstones += gone
        repos[repo] = entry
    table = base_table
    overlay = f"{table}__{view}"
    client.delete(f"/graphs/{overlay}")
    client.delete(f"/tables/{overlay}")
    for _ in range(30):
        if (
            client.post(f"/tables/{overlay}/query", json={"limit": 0}).status_code
            >= 300
        ):
            break
        time.sleep(1)
    load.create_table(client, overlay)
    t0 = time.time()
    load.send_batches(client, overlay, upserts + tombstones)
    # Needs a server with overlay labels; the MCP tools merge layers either way.
    graph = overlay if load.create_graph(client, overlay, table, overlay) else None
    record = {
        "type": "view", "view": view, "repos": repos, "base_table": table, "overlay": overlay,
        "documents": len(upserts), "tombstones": len(tombstones), "graph": graph,
    }  # fmt: skip
    registry_put(f"view:{view}", record)
    log(
        f"{view}: overlay {overlay} holds {len(upserts)} documents and {len(tombstones)} tombstones of {sum(r['total'] for r in repos.values())}, written in {time.time() - t0:.1f}s"
    )
    return record


def delete_view(view: str):
    record = registry_get(f"view:{view}")
    if record is None:
        raise SystemExit(f"no view {view}")
    client.delete(f"/graphs/{record['overlay']}")
    client.delete(f"/tables/{record['overlay']}")
    registry_delete(f"view:{view}")
    for repo in record["repos"]:
        path = os.path.join(state_dir(record["base_table"], repo), f"view-{view}.jsonl")
        if os.path.exists(path):
            os.remove(path)
    log(f"{view}: deleted")


def merge_view(view: str):
    """The branch merged: its overlay becomes part of the snapshot."""
    record = registry_get(f"view:{view}")
    if record is None:
        raise SystemExit(f"no view {view}")
    table = record["base_table"]
    snap = registry_get(f"snapshot:{table}")
    for repo, part in record["repos"].items():
        if part["commit"] is None:
            raise SystemExit("a working-tree view has no commit to merge")
        if snap["repos"][repo]["commit"] != part["base_commit"]:
            raise SystemExit(
                f"{view} was built on {repo}@{part['base_commit'][:10]} but the snapshot moved; recreate the view first"
            )
    for repo, part in record["repos"].items():
        d = state_dir(table, repo)
        records = read_jsonl(os.path.join(d, f"view-{view}.jsonl"))
        docs = load.resolve(repo, records, part["tree"])
        with open(os.path.join(d, "base.digests.json")) as fh:
            base_digests = json.load(fh)
        keys = {key for key, _ in docs}
        upserts = [
            (key, doc) for key, doc in docs if base_digests.get(key) != digest(doc)
        ]
        deletes = [key for key in base_digests if key not in keys]
        load.send_batches(client, table, upserts, deletes)
        write_jsonl(os.path.join(d, "base.jsonl"), records)
        with open(os.path.join(d, "base.digests.json"), "w") as fh:
            json.dump(digests(docs), fh)
        snap["repos"][repo].update(commit=part["commit"], tree=part["tree"])
        log(
            f"{view}: merged {len(upserts)} documents and {len(deletes)} deletions of {repo} into {table}"
        )
    registry_put(f"snapshot:{table}", snap)
    delete_view(view)
    # Every other view of these repositories was a diff against the old commits.
    for other in registry_all().values():
        if (
            other["type"] == "view"
            and other["base_table"] == table
            and set(other["repos"]) & set(record["repos"])
        ):
            log(f"{other['view']}: rebuilding on the new snapshot commits")
            build_view(
                other["view"],
                [
                    (repo, part["ref"], part["git"])
                    for repo, part in other["repos"].items()
                ],
                table,
            )


def main():
    cmd, args = sys.argv[1], sys.argv[2:]
    if cmd == "snapshot":
        snapshot(args[0], args[1:])
    elif cmd == "create":
        # create <view> <repo> <ref> [--git d] [--base t] [--and <repo> <ref> [--git d]]...
        groups, base = [[]], None
        for arg in args[1:]:
            if arg == "--and":
                groups.append([])
            else:
                groups[-1].append(arg)
        parts = []
        for group in groups:
            options = dict(zip(group[2::2], group[3::2]))
            base = options.get("--base", base)
            parts.append((group[0], group[1], options.get("--git")))
        build_view(args[0], parts, base)
    elif cmd == "merge":
        merge_view(args[0])
    elif cmd == "delete":
        delete_view(args[0])
    elif cmd == "list":
        for key, record in sorted(registry_all().items()):
            if record["type"] == "snapshot":
                print(
                    key, {name: r["commit"][:10] for name, r in record["repos"].items()}
                )
            else:
                refs = ", ".join(
                    f"{repo}@{(part['commit'] or 'WORKTREE')[:10]} over {part['base_commit'][:10]}"
                    for repo, part in record["repos"].items()
                )
                print(
                    key,
                    f"{refs} in {record['base_table']}: {record['documents']} documents, {record['tombstones']} tombstones",
                )
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main()
