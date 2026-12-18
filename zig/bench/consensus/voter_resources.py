# SPDX-License-Identifier: Apache-2.0
"""Sample only the data and catalog processes in a hosted workload."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Event
from time import monotonic_ns


class VoterSamples:
    def __init__(self):
        self.initial = {}
        self.latest = {}
        self.peak = {}
        self.samples = 0

    def record(self, readings):
        total_rss = 0
        for role, voters in readings.items():
            rss = 0
            for pid, (cpu, resident) in voters.items():
                key = (role, pid)
                self.initial.setdefault(key, cpu)
                self.latest[key] = cpu
                rss += resident
            self.peak[role] = max(self.peak.get(role, 0), rss)
            total_rss += rss
        self.peak["cluster"] = max(self.peak.get("cluster", 0), total_rss)
        self.samples += 1

    def summary(self, elapsed):
        result = {}
        for role, peak in self.peak.items():
            cpu = sum(
                value - self.initial[key]
                for key, value in self.latest.items()
                if role == "cluster" or role == key[0]
            )
            result[role] = {
                "sampled_cpu_s": round(cpu, 6),
                "sampled_peak_rss_bytes": peak,
            }
        return {"samples": self.samples, "elapsed_ns": elapsed, **result}


@contextmanager
def sample_voters(groups):
    if not groups:
        yield {}
        return

    import psutil

    # Keep stable process handles even when the failure injector removes
    # a voter from the live map. Never measure a process reusing its PID.
    handles = {
        role: [psutil.Process(child.pid) for child in group.values()]
        for role, group in groups.items()
    }
    samples = VoterSamples()

    def sample():
        readings = {}
        for role, voters in handles.items():
            readings[role] = {}
            for proc in voters:
                try:
                    cpu = proc.cpu_times()
                    rss = proc.memory_info().rss
                    if proc.is_running():
                        readings[role][proc.pid] = (cpu.user + cpu.system, rss)
                except psutil.NoSuchProcess:
                    pass
        samples.record(readings)

    done = Event()

    def poll():
        while not done.wait(0.05):
            sample()

    result = {}
    begin = monotonic_ns()
    sample()
    if len(samples.initial) != sum(map(len, handles.values())):
        raise RuntimeError("Expected every voter to be live before measurement")
    with ThreadPoolExecutor(max_workers=1) as pool:
        monitor = pool.submit(poll)
        try:
            yield result
        finally:
            done.set()
        monitor.result()
    sample()
    result["voter_resources"] = samples.summary(monotonic_ns() - begin)
