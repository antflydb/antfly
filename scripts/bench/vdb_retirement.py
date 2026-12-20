# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Bounded Linux posting lifecycle observation for the two-table seeded fixture."""

import json
import time

from passage_write_stall import summary

# Keep paths inside the disposable guest. Count hard links once and report
# unlinked files held by descriptors or mappings separately from visible files.
INVENTORY = r"""
import os, stat, json
seen=set()
posting_seen=set()
segments={}
allocated=postings=deleted=0
unstable=False
def account(path):
    global unstable,allocated,postings
    try: st=os.stat(path,follow_symlinks=False)
    except FileNotFoundError:
        unstable=True
        return
    key=st.st_dev,st.st_ino
    if not stat.S_ISREG(st.st_mode):return
    if key not in seen:
        seen.add(key)
        allocated+=st.st_blocks*512
    if '/posting-segments/' in path:
        if key not in posting_seen:
            posting_seen.add(key)
            postings+=st.st_blocks*512
        if path.endswith('.afps'):
            segments.setdefault(os.path.dirname(path),[]).append(os.path.basename(path))
def fail(err):
    global unstable
    if isinstance(err,FileNotFoundError):unstable=True
    else:raise err
for root,dirs,files in os.walk('/data/db',onerror=fail):
    for f in files:account(os.path.join(root,f))
for fd in os.scandir('/proc/1/fd'):
    try:target=os.readlink(fd.path)
    except FileNotFoundError:continue
    if target.startswith('/data/db/') and target.endswith(' (deleted)'):
        try:st=os.stat(fd.path)
        except FileNotFoundError:
            unstable=True
            continue
        key=st.st_dev,st.st_ino
        if st.st_nlink:
            unstable=True
        elif key not in seen:
            seen.add(key)
            deleted+=st.st_blocks*512
mapped=any('/data/db/' in line and line.rstrip().endswith(' (deleted)') for line in open('/proc/1/maps'))
print(json.dumps(dict(linked_bytes=allocated,posting_bytes=postings,deleted_open_bytes=deleted,
    deleted_mapping=mapped,unstable=unstable,
    segment_sets=sorted(sorted(v) for v in segments.values()))))
"""


def inventory(run, name):
    return json.loads(run("exec", name, "python3", "-S", "-c", INVENTORY, timeout=60))


def retired(view, files):
    layout = view.get("layout") or {}
    generation = layout.get("checkpoint_generation")
    # Only call retirement for the single-segment case. Coverage alone
    # does not show that old segments or mappings have disappeared.
    groups = files["segment_sets"]
    return (
        type(view["target"]) is int
        and view["target"] > 0
        and view["target"] == view["searchable"] == view["consolidated"]
        and type(generation) is int
        and generation > 0
        and layout.get("overlay_depth") == 0
        and layout.get("segments") == 1
        and all(layout.get(k) == 0 for k in ("debt_leaves", "debt_runs", "debt_chunks"))
        and sum(f"segment-{generation}.afps" in g for g in groups) == 1
        and [f"segment-{generation}.afps"] in groups
        and not any(
            files[k] for k in ("unstable", "deleted_mapping", "deleted_open_bytes")
        )
    )


def observe_lifecycle(
    view,
    files,
    query,
    sample,
    difference,
    save,
    result,
    *,
    clock=time.monotonic,
    sleep=time.sleep,
    limit=300,
    digest=None,
):
    start = clock()
    first = sample()
    result["sampled_peak_bytes"] = max(
        (
            f["linked_bytes"] + f["deleted_open_bytes"]
            for f in [result["initial"], *(x["files"] for x in result["samples"])]
        ),
        default=0,
    )
    previous = None
    settled_windows = 0
    ranks = []
    result["rankings"] = ranks
    times = {}
    result.update(outcome="pending", windows=[], changed=0)
    while True:
        # Saving and sleeping can consume the remainder of the budget.
        # Never start a fresh inventory and query wave after the deadline.
        if clock() - start >= limit:
            result["outcome"] = "deadline"
            break
        before = view()
        footprint = files()
        readings = []
        for i in range(8):
            began = clock()
            rank = query(i)
            readings.append((clock() - began) * 1000)
            if digest is not None:
                rank = digest(rank)
            if i == len(ranks):
                ranks.append(rank)
            elif ranks[i] != rank:
                result["changed"] += 1
        after = view()
        elapsed = clock() - start
        stable = before == after and retired(after, footprint)
        key = (after, footprint["segment_sets"]) if stable else None
        settled = stable and previous == key
        phase = "settled" if settled else "transition" if before != after else "pending"
        times.setdefault(phase, []).extend(readings)
        result["windows"].append(
            dict(
                elapsed_s=elapsed,
                before=before,
                after=after,
                files=footprint,
                phase=phase,
                ms=readings,
            )
        )
        result["sampled_peak_bytes"] = max(
            result.get("sampled_peak_bytes", 0),
            footprint["linked_bytes"] + footprint["deleted_open_bytes"],
        )
        save()
        if elapsed >= limit:
            result["outcome"] = "deadline"
            break
        settled_windows = settled_windows + 1 if settled else 0
        if settled_windows >= 4:
            result.update(
                outcome="observed",
                settled_s=result["windows"][-4]["elapsed_s"],
                retained=footprint,
            )
            break
        previous = key
        sleep(max(0, min(5, limit - (clock() - start))))
    result["latency_ms"] = {k: summary(v) for k, v in times.items()}
    result["io"] = difference(first, sample())
    save()


def check_validation(result, rankings):
    """Include the handoff from the last probe wave to the recall sweep."""
    baseline = result["rankings"]
    result["changed"] += sum(
        x != y for x, y in zip(baseline, rankings[: len(baseline)], strict=True)
    )
