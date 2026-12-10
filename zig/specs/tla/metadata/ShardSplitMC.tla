\* Copyright 2026 Antfly, Inc.
\*
\* Licensed under the Apache License, Version 2.0 (the "License");
\* you may not use this file except in compliance with the License.
\* You may obtain a copy of the License at
\*
\*     http://www.apache.org/licenses/LICENSE-2.0
\*
\* Unless required by applicable law or agreed to in writing, software
\* distributed under the License is distributed on an "AS IS" BASIS,
\* WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
\* See the License for the specific language governing permissions and
\* limitations under the License.

----------------------------- MODULE ShardSplitMC -----------------------------
(*
  Model-value wrapper for AntflyShardSplit: one doc that stays on the parent
  (l) and one or two split-off docs (r1, r2).  Bounds (MaxWrites, MaxAttempts,
  MaxFaults, MaxAborts) and the Buggy* switches are set per check in
  AntflyShardSplit.cfgs.
*)

EXTENDS AntflyShardSplit

CONSTANTS l, r1, r2

MCLeftKey == l
MCRightKeys1 == {r1}
MCRightKeys2 == {r1, r2}

=============================================================================
