# SPDX-License-Identifier: Apache-2.0
"""Sample only the data and catalog processes in a hosted workload."""

import json
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Event
from time import monotonic_ns


def disk_reader(psutil):
    """Return OS counters for a process, or None where unavailable."""
    if sys.platform == "darwin":
        import ctypes

        # sys/resource.h rusage_info_v2 ends with two disk byte counters.
        # The preceding fields are a UUID and sixteen 64-bit counters.
        class Usage(ctypes.Structure):
            _fields_ = [
                ("uuid", ctypes.c_uint8 * 16),
                ("counters", ctypes.c_uint64 * 16),
                ("read", ctypes.c_uint64),
                ("written", ctypes.c_uint64),
            ]

        usage = ctypes.CDLL("/usr/lib/libproc.dylib").proc_pid_rusage
        usage.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.POINTER(Usage)]
        usage.restype = ctypes.c_int

        def read_mac(proc):
            result = Usage()
            if usage(proc.pid, 2, ctypes.byref(result)) == 0:  # RUSAGE_INFO_V2
                return result.read, result.written
            return None

        return read_mac

    def read_linux(proc):
        try:
            counters = proc.io_counters()
        except psutil.AccessDenied:
            return None
        return counters.read_bytes, counters.write_bytes

    if sys.platform == "linux":
        return read_linux
    return lambda proc: None


class VoterSamples:
    def __init__(self):
        self.initial = {}
        self.latest = {}
        self.start = {}
        self.end = {}
        self.peak = {}
        self.peak_threads = {}
        self.threads_at_peak_rss = {}
        self.samples = 0
        self.first_io = {}
        self.last_io = {}
        self.missing_io = set()

    def record_totals(self, role, rss, threads, voters):
        # Compare the same role at both workload boundaries. A lower final
        # RSS after a voter exits does not establish that memory was freed
        # on the surviving processes.
        current = {"rss_bytes": rss, "threads": threads, "live_voters": voters}
        if not self.samples:
            self.start[role] = current
        self.end[role] = current
        if role not in self.peak or rss > self.peak[role]:
            self.peak[role] = rss
            self.threads_at_peak_rss[role] = threads
        self.peak_threads[role] = max(self.peak_threads.get(role, 0), threads)

    def record(self, readings):
        total_rss = 0
        total_threads = 0
        for role, voters in readings.items():
            rss = 0
            threads = 0
            for pid, (cpu, resident, disk, count) in voters.items():
                key = (role, pid)
                self.initial.setdefault(key, cpu)
                self.latest[key] = cpu
                if disk is None or any(
                    new < old for old, new in zip(self.last_io.get(key, (0, 0)), disk)
                ):
                    self.missing_io.add(key)
                else:
                    self.first_io.setdefault(key, disk)
                    self.last_io[key] = disk
                rss += resident
                threads += count
            self.record_totals(role, rss, threads, len(voters))
            total_rss += rss
            total_threads += threads
        self.record_totals(
            "cluster", total_rss, total_threads, sum(map(len, readings.values()))
        )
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
                "initial": self.start.get(role),
                "final": self.end[role],
                "sampled_cpu_s": round(cpu, 6),
                "sampled_peak_rss_bytes": peak,
                "sampled_peak_threads": self.peak_threads[role],
                "threads_at_peak_rss": self.threads_at_peak_rss[role],
            }
            keys = [key for key in self.initial if role == "cluster" or role == key[0]]
            if keys and self.missing_io.isdisjoint(keys):
                for index, kind in enumerate(("read", "write")):
                    result[role][f"sampled_disk_{kind}_bytes"] = sum(
                        self.last_io[key][index] - self.first_io[key][index]
                        for key in keys
                    )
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
    read_disk = disk_reader(psutil)
    samples = VoterSamples()

    def sample():
        readings = {}
        for role, voters in handles.items():
            readings[role] = {}
            for proc in voters:
                try:
                    cpu = proc.cpu_times()
                    rss = proc.memory_info().rss
                    disk = read_disk(proc)
                    threads = proc.num_threads()
                    if proc.is_running():
                        readings[role][proc.pid] = (
                            cpu.user + cpu.system,
                            rss,
                            disk,
                            threads,
                        )
                except psutil.NoSuchProcess:
                    pass
        samples.record(readings)

    done = Event()

    def poll():
        while not done.wait(0.05):
            sample()

    result = {}
    # psutil keeps a separate baseline per calling thread.
    psutil.cpu_percent()
    begin = monotonic_ns()
    sample()
    if len(samples.initial) != sum(map(len, handles.values())):
        raise RuntimeError("Expected every voter to be live before measurement")
    failed = True
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            monitor = pool.submit(poll)
            try:
                yield result
            finally:
                done.set()
            monitor.result()
        failed = False
    finally:
        sample()
        summary = samples.summary(monotonic_ns() - begin)
        summary["host_busy_percent"] = psutil.cpu_percent()
        summary["host_logical_cpus"] = psutil.cpu_count()
        result["voter_resources"] = summary
        if failed:
            print("Interrupted workload:", json.dumps(summary), file=sys.stderr)
