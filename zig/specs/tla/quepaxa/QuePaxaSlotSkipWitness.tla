------------------------ MODULE QuePaxaSlotSkipWitness ------------------------
(*
  One scripted schedule of QuePaxaSlot, showing why Recorder.after clears the
  prior-step aggregate when a recorder skips steps (Algorithm 3; the
  conditional at lib/quepaxa/src/root.zig `next.previous = if (req.step -
  before.step == 1) before.current else .{}`). The schedule was hand-derived
  by the omp critic; exhaustive search at these bounds (High = 3, two
  rounds) did not reach its depth in 15 minutes.

  Recorders a, b, c; proposer 0 is preferred (proposal H = <<3, 0, 0>>),
  proposer 1 is the backup, offered value 1, drawing priority 2 for a and 1
  for b and c, so it sends X = <<2, 1, 1>> to a and Y = <<1, 1, 1>> to b, c.

    step 4  backup's request is first at a, b, c (firsts X, Y, Y); backup
            counts a, b and adopts X. The preferred request reaches b and c
            after the backup's; preferred counts b, c (firsts Y, Y) and
            adopts Y. c's aggregate is now H.
    step 5  both spread to a, b; both aggregates become X. c stays at 4.
    step 6  backup counts a, b: previous X equals its proposal, it decides
            value 1. Preferred counts a, b: previous X is not Y, it advances.
    step 7  preferred counts a and c. c jumps from step 4 to 7. With the
            reset it reports an empty previous and the preferred adopts X;
            without it, c reports H and the preferred adopts H.
    8 to 10 the preferred alone drives round 2 on a and c and decides the
            value of whatever it adopted: 0 without the reset.

  Every step is an action of QuePaxaSlot; the script only chooses which
  request moves next. The priority vector drawn at step 8 is left
  nondeterministic.
*)
EXTENDS QuePaxaSlot, Sequences

CONSTANTS a, b, c

VARIABLE k
wvars == <<vars, k>>

Script ==
    << [x |-> TRUE,  from |-> 1, to |-> a, step |-> 4],
       [x |-> TRUE,  from |-> 1, to |-> b, step |-> 4],
       [x |-> FALSE, from |-> 1, to |-> c, step |-> 4],
       [x |-> TRUE,  from |-> 0, to |-> b, step |-> 4],
       [x |-> TRUE,  from |-> 0, to |-> c, step |-> 4],
       [x |-> TRUE,  from |-> 1, to |-> a, step |-> 5],
       [x |-> TRUE,  from |-> 1, to |-> b, step |-> 5],
       [x |-> TRUE,  from |-> 0, to |-> a, step |-> 5],
       [x |-> TRUE,  from |-> 0, to |-> b, step |-> 5],
       [x |-> TRUE,  from |-> 1, to |-> a, step |-> 6],
       [x |-> TRUE,  from |-> 1, to |-> b, step |-> 6],
       [x |-> TRUE,  from |-> 0, to |-> a, step |-> 6],
       [x |-> TRUE,  from |-> 0, to |-> b, step |-> 6],
       [x |-> TRUE,  from |-> 0, to |-> a, step |-> 7],
       [x |-> TRUE,  from |-> 0, to |-> c, step |-> 7],
       [x |-> TRUE,  from |-> 0, to |-> a, step |-> 8],
       [x |-> TRUE,  from |-> 0, to |-> c, step |-> 8],
       [x |-> TRUE,  from |-> 0, to |-> a, step |-> 9],
       [x |-> TRUE,  from |-> 0, to |-> c, step |-> 9],
       [x |-> TRUE,  from |-> 0, to |-> a, step |-> 10],
       [x |-> TRUE,  from |-> 0, to |-> c, step |-> 10] >>

WitnessInit ==
    /\ Init
    /\ prop[1].prio = (a :> 2 @@ b :> 1 @@ c :> 1)
    /\ k = 1

(* Take the next scripted request: the one the named proposer sent to the
   named recorder at the named step in its current incarnation. *)
WitnessNext ==
    /\ k <= Len(Script)
    /\ LET sc == Script[k]
       IN \E req \in sent :
            /\ req.from = sc.from /\ req.to = sc.to /\ req.step = sc.step
            /\ req.proposal = [prop[sc.from].proposal EXCEPT !.pri = prop[sc.from].prio[sc.to]]
               \/ ~sc.x
            /\ IF sc.x THEN \E tie \in BOOLEAN : Exchange(req, tie)
                       ELSE Deliver(req, FALSE)
    /\ k' = k + 1

WitnessSpec == WitnessInit /\ [][WitnessNext]_wvars
WitnessFairSpec == WitnessSpec /\ WF_wvars(WitnessNext)

(* The schedule runs to its end on every branch, so a passing check is not
   vacuous: each scripted request was enabled when its turn came. *)
ScriptCompletes == <>(k > Len(Script))

=============================================================================
\* Copyright 2026 Antfly, Inc.
\* SPDX-License-Identifier: Apache-2.0
