#!/usr/bin/env python3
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

"""Exercise the real campaign -> validate -> retain -> restore -> campaign boundary."""

import argparse
import itertools
import json
import shutil
from pathlib import Path

import zig_vopr_soak as soak


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def stable_id(namespace, name):
    """Compute the stable ID independently of the CLI's registry."""
    value = 0xCBF29CE484222325
    for byte in f"{namespace}\0{name}".encode("ascii"):
        value = ((value ^ byte) * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return value


def backend_id(name):
    return stable_id("backend", name)


def consensus_id(engine):
    return backend_id(f"{engine}.memory")


def record_and_replay(binary, output, scenario, workload, timeout=120, *, seed=42):
    trace = output / f"{scenario}.voprtrace"
    with (output / f"{scenario}.log").open("w") as log:
        for args in (
            (
                "run",
                "--scenario",
                scenario,
                "--seed",
                str(seed),
                "--trace-out",
                str(trace),
            ),
            ("replay", "--trace", str(trace)),
        ):
            result = soak.run_process([str(binary), *args], stdout=log, timeout=timeout)
            require(result.returncode == 0, f"{scenario} seed {seed} {args[0]} failed")
    records = [json.loads(line) for line in trace.read_text().splitlines()]
    transitions = sum(row["type"] == "transition" for row in records)
    require(
        transitions > 0
        and records[0]["type"] == "header"
        and records[0]["scenario"] == workload
        and records[1]["type"] == "config"
        and records[1]["seed"] == seed
        and records[-1]["type"] == "summary"
        and records[-1]["transitions"] == transitions
        and records[-1]["property_failures"] == 0
        and all(item["type"] != "failure" for item in records),
        f"{scenario} seed {seed} did not complete a clean history",
    )
    return records


def application_records(records, workload):
    """Exact replay owns the protocol proof. Compare all application records."""
    count = records[-1]["transitions"]
    if workload == "replicated-topology":
        # The three preceding transitions choose the fault schedule.
        require(count == 4, "expected a complete split and merge history")
        required = {4}
    else:
        required = set(range(1, count + 1))
    seen = set()
    result = []
    for record in records:
        if record["type"] == "event":
            index = record["index"]
            if record["name"] == "replicated.protocol":
                require(
                    index in required
                    and index not in seen
                    and record["ordinal"] == 0
                    and record["id"] == stable_id("event", record["name"])
                    and record["kind"] == "domain"
                    and record["actor_id"] is None
                    and record["resource_id"] is None
                    and record["payload_digest"] != 0,
                    "invalid replication protocol evidence",
                )
                seen.add(index)
                continue
            if index in required:
                require(
                    index in seen and record["ordinal"] > 0,
                    "application event preceded protocol evidence",
                )
                record = dict(record, ordinal=record["ordinal"] - 1)
        result.append(record)
    require(seen == required, "missing replication protocol evidence")
    return result


def qualify_replicated(binary, output, *, seed=42, topology_only=False):
    """Replay in fresh processes and compare all application records."""
    output.mkdir(parents=True, exist_ok=False)
    pairs = {}
    for scenario in soak.REPLICATED_SCENARIOS:
        workload, engine = scenario.rsplit("-", 1)
        if topology_only and workload != "replicated-topology":
            continue
        records = record_and_replay(binary, output, scenario, workload, seed=seed)
        ids = records[1]["backend_ids"]
        expected = consensus_id(engine)
        require(
            ids == sorted(set(ids))
            and set(ids) & {consensus_id("raft"), consensus_id("quepaxa")}
            == {expected},
            f"{scenario} did not identify its requested consensus engine",
        )
        ids.remove(expected)
        group = pairs.setdefault(workload, {})
        require(engine not in group, f"duplicate scenario {scenario}")
        group[engine] = application_records(records, workload)
    required = {"replicated-topology"}
    if not topology_only:
        required.update(
            {"replicated-worker", "replicated-recovery", "replicated-transaction"}
        )
    require(set(pairs) == required, "missing replicated VOPR campaign")
    for workload, engines in pairs.items():
        require(set(engines) == {"raft", "quepaxa"}, f"incomplete pair for {workload}")
        require(
            engines["raft"] == engines["quepaxa"],
            f"{workload} seed {seed} diverged across engines",
        )
    return pairs["replicated-topology"]["raft"]


def verify_public_topology(reference, hosted):
    # Keep the shared schedule and assertions identical. The HTTP fixture
    # additionally records its internal scheduler before the final response.
    # The CLI checks that evidence on exact replay in a fresh process.
    def history(records, *, public=False):
        scheduler = False
        for record in records[2:]:
            if record["type"] == "choice":
                record = record.copy()
                record.pop("site_id")
                record.pop("site_name")
            elif public and record["type"] == "event" and record["index"] == 4:
                if record["name"] == "distributed_data.scheduler":
                    require(
                        not scheduler
                        and record["ordinal"] == 0
                        and record["kind"] == "domain"
                        and record["id"] == stable_id("event", record["name"])
                        and record["actor_id"] is None
                        and record["resource_id"] is None
                        and record["payload_digest"] != 0,
                        "invalid hosted scheduler evidence",
                    )
                    scheduler = True
                    continue
                record = dict(record, ordinal=record["ordinal"] - 1)
            yield record
        require(scheduler == public, "missing hosted scheduler evidence")

    expected = sorted(
        reference[1]["backend_ids"]
        + [backend_id("raft.file_image"), backend_id("storage.vopr_files")]
    )
    require(
        hosted[1]["backend_ids"] == expected
        and hosted[-1]["transitions"] == 4
        and list(history(hosted, public=True)) == list(history(reference)),
        "distributed-data diverged from the paired split and merge campaign",
    )


# One reproducible seed per cell. The actual recorded transitions determine
# coverage so a PRNG or enumeration change cannot silently shrink the gate.
TOPOLOGY_SEEDS = (
    42,
    3,
    947,
    7,
    0,
    0xD157_71B0_7ED0_0001,
    2709476608,
    2709476096,
    2709476097,
    2709476098,
    2709476103,
    2709476105,
    2709476108,
    2709476109,
    2709476118,
    2709476119,
    2709476122,
    2709476124,
    2709476132,
    2709476175,
    2709476177,
    2709476234,
    2709476254,
    2709476258,
)


def topology_cases():
    return set(
        itertools.product(
            ("immediate", "delayed"),
            (
                "restart_metadata_leader",
                "restart_source_leader",
                "partition_metadata_leader",
            ),
            (
                "no_additional_fault",
                "restart_metadata_leader",
                "restart_donor_leader",
                "partition_metadata_leader",
            ),
        )
    )


def qualify_schedules(binary, output, *, all_schedules):
    required = topology_cases()
    schedules = {}
    seeds = TOPOLOGY_SEEDS if all_schedules else (42,)
    for seed in seeds:
        directory = output if seed == 42 else output / "topology" / str(seed)
        reference = qualify_replicated(
            binary, directory / "replicated", seed=seed, topology_only=seed != 42
        )
        transitions = [r["name"] for r in reference if r["type"] == "transition"]
        require(
            len(transitions) == 4
            and all(
                transition.rpartition(".")[0] == f"distributed_data.{stage}"
                for transition, stage in zip(
                    transitions, ("transport", "split", "merge")
                )
            )
            and transitions[-1] == "distributed_data.execute_split_merge_history",
            f"incomplete topology history for seed {seed}",
        )
        case = tuple(step.rsplit(".", 1)[-1] for step in transitions[:3])
        require(
            case in required and case not in schedules,
            f"unexpected or duplicate topology schedule for seed {seed} {case}",
        )
        hosted = record_and_replay(
            binary,
            directory,
            "distributed-data",
            "distributed-data-vopr",
            timeout=180,
            seed=seed,
        )
        verify_public_topology(reference, hosted)
        schedules[case] = seed
        print(f"topology seed {seed} passed {' '.join(case)}", flush=True)
    if all_schedules:
        require(set(schedules) == required, "incomplete topology schedule coverage")
    soak.write_json(
        output / "topology-schedules.json",
        [
            {"seed": seed, "transport": transport, "split": split, "merge": merge}
            for (transport, split, merge), seed in sorted(schedules.items())
        ],
    )
    return len(schedules)


def reject_altered_evidence(binary, original, proof, output):
    """The CLI must verify the schedule even when all application results agree."""
    records = [json.loads(line) for line in original.read_text().splitlines()]
    evidence = [r for r in records if r["type"] == "event" and r["name"] == proof]
    require(evidence, f"missing {proof} in {original.name}")
    # Change only the last digest. A prefix check or a normalized comparison
    # with the other engine must not count as replay of this engine.
    evidence[-1]["payload_digest"] ^= 1
    changed = output / f"{original.stem}.invalid"
    changed.write_text(
        "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in records)
    )
    log = changed.with_suffix(".log")
    with log.open("w") as stream:
        result = soak.run_process(
            [str(binary), "replay", "--trace", str(changed)],
            stdout=stream,
            timeout=180,
        )
    require(
        result.status == "exited"
        and result.returncode == 1
        and b"VOPR command failed: ReplayArtifactDiverged"
        in log.read_bytes().splitlines(),
        f"{original.name} did not reject altered {proof} by exact replay",
    )


def qualify_proof_checks(binary, output):
    rejected = output / "altered-evidence"
    rejected.mkdir()
    for scenario in soak.REPLICATED_SCENARIOS:
        reject_altered_evidence(
            binary,
            output / "replicated" / f"{scenario}.voprtrace",
            "replicated.protocol",
            rejected,
        )
    reject_altered_evidence(
        binary,
        output / "distributed-data.voprtrace",
        "distributed_data.scheduler",
        rejected,
    )
    return len(soak.REPLICATED_SCENARIOS) + 1


def qualify_replicated_corpora(binary, output):
    """Run both mutation policies and restore a replayed corpus per engine."""
    for scenario in soak.REPLICATED_SCENARIOS:
        root = output / scenario
        first = root / "first"
        merged = root / "merged"
        retained = root / "retained"
        require(
            soak.run_shard(binary, scenario, 42, 4, root / "empty", first, timeout=120)
            == 0,
            f"{scenario} initial campaign failed",
        )
        require(
            soak.merge_corpus(binary, first, merged, retained, timeout=120) == 0,
            f"{scenario} corpus merge failed",
        )
        manifest = json.loads((merged / "index.json").read_text())
        workload, engine = scenario.rsplit("-", 1)
        traces = soak.traces(retained)
        require(
            manifest["scenario"] == workload
            and manifest["exact_replays"] > 0
            and not manifest["quarantine"]
            and traces,
            f"{scenario} failed to produce a clean replayed corpus",
        )
        for trace in traces:
            with trace.open() as stream:
                header = json.loads(next(stream))
                config = json.loads(next(stream))
            require(
                header["scenario"] == workload
                and set(config["backend_ids"])
                & {consensus_id("raft"), consensus_id("quepaxa")}
                == {consensus_id(engine)},
                f"{scenario} retained an incompatible history",
            )
        require(
            soak.run_shard(
                binary,
                scenario,
                43,
                4,
                retained,
                root / "restored",
                timeout=120,
                policy="adversarial",
                require_seed=True,
            )
            == 0,
            f"{scenario} did not resume its replayed corpus",
        )
        print(f"{scenario} corpus replay and reuse passed", flush=True)


def qualify(binary, output, *, all_schedules=False):
    output.mkdir(parents=True, exist_ok=False)
    schedule_count = qualify_schedules(binary, output, all_schedules=all_schedules)
    rejected_digests = qualify_proof_checks(binary, output)
    qualify_replicated_corpora(binary, output / "replicated-corpora")
    first, merged, retained = (
        output / name for name in ("first", "merged", "retained")
    )
    require(
        soak.run_shard(binary, "raft", 42, 2, output / "empty", first, timeout=120)
        == 0,
        "first campaign failed",
    )
    phases = [
        json.loads(path.read_text()) for path in first.glob("history-*.progress.json")
    ]
    require(
        len(phases) == 2
        and all(item["phase"].startswith("completed_") for item in phases),
        "campaign did not retain a completed progress record for every history",
    )
    runner_digest = json.loads((first / "run.json").read_text())["binary_sha256"]
    require(
        all(
            json.loads(path.read_text())["binary_sha256"] == runner_digest
            for path in first.glob("history-*.schedule.json")
        ),
        "scheduling provenance lost the producing executable",
    )
    require(
        soak.merge_corpus(binary, first, merged, retained, timeout=120) == 0,
        "first corpus merge failed",
    )
    manifest = json.loads((merged / "index.json").read_text())
    require(
        manifest["exact_replays"] == len(soak.traces(first)),
        "merge replayed an input more than once",
    )
    require(soak.traces(retained), "no working corpus was retained")
    require(
        list(retained.glob("*.schedule.json")), "retention lost scheduling provenance"
    )

    restored = output / "restored"
    shutil.copytree(retained, restored)
    second = output / "second"
    require(
        soak.run_shard(
            binary,
            "raft",
            43,
            2,
            restored,
            second,
            timeout=120,
            policy="adversarial",
            require_seed=True,
        )
        == 0,
        "restored campaign failed",
    )
    consumed = json.loads((second / "run.json").read_text())
    require(
        consumed["seeded_entries_consumed"] > 0,
        "second campaign did not consume the corpus",
    )
    require(
        soak.merge_corpus(
            binary,
            second,
            output / "merged-second",
            output / "retained-second",
            timeout=120,
        )
        == 0,
        "second corpus merge failed",
    )

    # Exercise authority selection with real incompatible, malformed, duplicate
    # and divergent bytes. The first candidate is deliberately not authority.
    cases = output / "cases"
    cases.mkdir()
    original = soak.traces(retained)[0].read_bytes()
    records = [json.loads(line) for line in original.splitlines()]
    for record in records:
        if record["type"] == "property":
            record["condition"] = not record["condition"]
            break
    (cases / "history-0-diverged.voprtrace").write_text(
        "".join(json.dumps(record, separators=(",", ":")) + "\n" for record in records)
    )
    (cases / "history-1-valid.voprtrace").write_bytes(original)
    (cases / "seed-duplicate.voprtrace").write_bytes(original)
    records = [json.loads(line) for line in original.splitlines()]
    records[0]["scenario_version"] += 1
    (cases / "seed-incompatible.voprtrace").write_text(
        "".join(json.dumps(record, separators=(",", ":")) + "\n" for record in records)
    )
    (cases / "seed-malformed.voprtrace").write_text("incomplete trace\n")
    reviewed = output / "reviewed"
    require(
        soak.merge_corpus(binary, cases, reviewed, timeout=120) != 0,
        "replay divergence was hidden",
    )
    review = json.loads((reviewed / "index.json").read_text())
    require(
        review["exact_replays"] == 2, "duplicate or incompatible traces were replayed"
    )
    require(len(review["artifacts"]) == 1, "valid authority was lost")
    require(
        {item["reason"] for item in review["quarantine"]}
        == {"replay_diverged", "scenario_version_changed", "invalid_trace"},
        "quarantine misclassified rejected inputs",
    )

    invalid = output / "invalid-only"
    invalid.mkdir()
    shutil.copyfile(
        cases / "history-0-diverged.voprtrace", invalid / "history-0.voprtrace"
    )
    rejected = output / "rejected"
    require(
        soak.merge_corpus(binary, invalid, rejected, timeout=120) != 0,
        "invalid-only corpus passed",
    )
    require(
        not (rejected / "index.json").exists(),
        "invalid-only corpus published a completion marker",
    )
    require(
        list((rejected / "quarantine").glob("*.voprquarantine")),
        "rejected authority lost its evidence",
    )
    limited = output / "validation-cutoff"
    limited.mkdir()
    with (limited / "merge.log").open("w") as log:
        result = soak.run_process(
            [
                str(binary),
                "corpus-merge",
                "--trace",
                str(cases / "history-1-valid.voprtrace"),
                "--out-dir",
                str(limited),
                "--max-replay-transitions",
                "0",
            ],
            stdout=log,
            timeout=120,
        )
    require(result.returncode != 0, "validation ignored its transition budget")
    require(
        not (limited / "index.json").exists(),
        "interrupted validation published a completed corpus",
    )
    progress = json.loads((limited / "validation.json").read_text())
    require(
        progress["status"] == "transition_budget_exhausted"
        and progress["exact_replays"] == 0,
        "validation cutoff lost its progress evidence",
    )
    # Early cuts cover cancellation before deployment admission; the larger
    # cut also cancels active Raft/HTTP owners, timers and external waits.
    for budget in (1, 2, 4, 8, 16, 32, 8192):
        cutoff = output / f"startup-cutoff-{budget}"
        cutoff.mkdir()
        command = [
            str(binary),
            "campaign",
            "--scenario",
            "standby-scaling",
            "--histories",
            "1",
            "--seed",
            "42",
            "--transitions",
            str(budget),
            "--fail-on-findings",
            "--defer-diagnostics",
            "--artifact-dir",
            str(cutoff),
        ]
        with (cutoff / "campaign.log").open("w") as log:
            result = soak.run_process(command, stdout=log, timeout=120)
        require(result.returncode != 0, "incomplete startup history passed")
        report = json.loads((cutoff / "results.json").read_text())
        require(
            report["histories"]["exact_replays"] == 1, "startup cutoff did not replay"
        )
        properties = {item["name"]: item["status"] for item in report["properties"]}
        require(
            properties["production-standby-scaling.owners-quiesce"] == "pass",
            "startup cancellation leaked owners",
        )
        require(
            properties["production-standby-scaling.history-completes"] == "fail",
            "incomplete startup was hidden",
        )

    soak.write_json(
        output / "qualification.json",
        {
            "passed": True,
            "topology_schedules": schedule_count,
            "altered_evidence_rejected": rejected_digests,
            "replicated_corpora": sorted(soak.REPLICATED_SCENARIOS),
            "binary_sha256": soak.trace_digest(binary),
            "seeded_entries_consumed": consumed["seeded_entries_consumed"],
        },
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--all-topology-schedules",
        action="store_true",
        help="Require all 24 split/merge schedules on both engines and the public HTTP fixture.",
    )
    args = parser.parse_args()
    qualify(
        args.binary.resolve(strict=True),
        args.output,
        all_schedules=args.all_topology_schedules,
    )


if __name__ == "__main__":
    main()
