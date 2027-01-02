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

"""Move Gemma 4 A4B envelope and stage settings from a command line into the
environment variables `antfly inference generate` reads (the old --a4b-*
flags are gone)."""

FLAG_ENV = {
    "--a4b-residency-mode": "ANTFLY_A4B_RESIDENCY",
    "--a4b-memory-budget-mb": "ANTFLY_A4B_MEMORY_BUDGET_MB",
    "--a4b-kv-budget-mb": "ANTFLY_A4B_KV_BUDGET_MB",
    "--a4b-scratch-reserve-mb": "ANTFLY_A4B_SCRATCH_RESERVE_MB",
    "--a4b-load-strategy": "ANTFLY_A4B_LOAD_STRATEGY",
    "--a4b-load-workers": "ANTFLY_A4B_LOAD_WORKERS",
    "--a4b-load-staging-mb": "ANTFLY_A4B_LOAD_STAGING_MB",
    "--a4b-prepared-pack": "ANTFLY_A4B_PREPARED_PACK",
    "--a4b-pipeline-stage": "ANTFLY_A4B_PIPELINE_STAGE",
}
SWITCH_ENV = {
    "--a4b-drop-host-cache-after-load": "ANTFLY_A4B_DROP_HOST_CACHE_AFTER_LOAD"
}
# The long-prefill lane now runs wherever it qualifies.
DROPPED = {"--a4b-metal-long-prefill"}


def schedule(env):
    """Fold the old per-feature A4B rollbacks (`ANTFLY_METAL_DISABLE_A4B_X=1`,
    `ANTFLY_INFERENCE_CUDA_DISABLE_A4B_X=1`) into `ANTFLY_A4B_SCHEDULE_OFF`."""
    settings = dict(env or {})
    off = [
        name for name in settings.get("ANTFLY_A4B_SCHEDULE_OFF", "").split(",") if name
    ]
    for key in list(settings):
        for prefix in (
            "ANTFLY_METAL_DISABLE_A4B_",
            "ANTFLY_INFERENCE_CUDA_DISABLE_A4B_",
        ):
            if (
                key.startswith(prefix)
                and key != "ANTFLY_METAL_DISABLE_A4B_HIGH_MEMORY_FAST_PATH"
            ):
                if settings.pop(key) not in ("", "0", "false"):
                    off.append(key[len(prefix) :].lower())
    if off:
        settings["ANTFLY_A4B_SCHEDULE_OFF"] = ",".join(dict.fromkeys(off))
    return settings


def split(command, env=None):
    """Return (command without the flags, env with their settings)."""
    out = []
    settings = schedule(env)
    args = [str(arg) for arg in command]
    i = 0
    while i < len(args):
        arg = args[i]
        if arg in FLAG_ENV and i + 1 < len(args):
            settings[FLAG_ENV[arg]] = args[i + 1]
            i += 2
            continue
        if arg in SWITCH_ENV:
            settings[SWITCH_ENV[arg]] = "1"
        elif arg not in DROPPED:
            out.append(arg)
        i += 1
    return out, settings
