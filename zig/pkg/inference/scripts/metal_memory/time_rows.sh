#!/usr/bin/env bash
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

# Time every phase of the given models on two builds and the reference, both orders.
#
# usage: time_rows.sh <tag> <base binary> <new binary> <case>...
#
# Per case runs mem.sh six times: base, new, reference, reference, new, base,
# each with REPS=13 (three warm-ups, ten timed). The reference is llama-server
# for e2b, e4b and a4b and whisper-server for whisper; other cases have a
# PyTorch reference that is not a server (see the plan execution doc) and get
# only the four runs of ours. Summarize with: summary.py <tag> <case>...
# LOCK=<dir> names a mkdir lock to hold while measuring on a shared host.
set -u
tag=$1; BASE=$2; NEW=$3; shift 3
here=$(cd "$(dirname "$0")" && pwd)
ENC_ROOT=${ENC_ROOT:-$HOME/t1enc}
if [ -n "${LOCK:-}" ]; then until mkdir "$LOCK" 2>/dev/null; do sleep 30; done; fi
ours() { rm -rf "$ENC_ROOT/models/.antfly-speaker-plans"; BIN=$2 bash "$here/mem.sh" $tag-$1 ours $c REPS=13 ${ph:+PHASES=$ph}; }
for c in "$@"; do
  case $c in e2b|e4b|a4b) ph=short,long,image; ref=llama;; whisper) ph=5s,30s; ref=wcpp;; *) ph=""; ref="";; esac
  ours b1 "$BASE"; ours n1 "$NEW"
  if [ -n "$ref" ]; then for r in r1 r2; do bash "$here/mem.sh" $tag-$r $ref $c REPS=13 PHASES=$ph; done; fi
  ours n2 "$NEW"; ours b2 "$BASE"
done
rm -rf "$ENC_ROOT/models/.antfly-speaker-plans"
if [ -n "${LOCK:-}" ]; then rmdir "$LOCK"; fi
