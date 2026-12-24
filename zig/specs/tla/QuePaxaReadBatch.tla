------------------------ MODULE QuePaxaReadBatch ------------------------
(*
   Model the queued read probes in QuePaxaPeer.readQuorum. A ticket records
   the decided prefix at invocation. The mutex holder closes membership
   before sending any probe. Later readers may queue while replies arrive.
   The latest completed batch can supersede a proof before a waiter gets
   the mutex. Each reader separately applies its observed bound.
*)
EXTENDS QuePaxaRead, Sequences

CONSTANT MaxReaders
VARIABLES starts, batchEnd, through, bound, observations
queue == <<starts, batchEnd, through, bound, observations>>
allVars == <<vars, queue>>

BatchInit ==
    /\ Init
    /\ starts = <<>> /\ batchEnd = 0 /\ through = 0 /\ bound = -1
    /\ observations = [r \in 1..MaxReaders |-> -1]

Register ==
    /\ Len(starts) < MaxReaders
    /\ starts' = Append(starts, Prefix(chosen))
    /\ UNCHANGED <<vars, batchEnd, through, bound, observations>>

CloseBatch ==
    /\ Len(starts) > through
    /\ BeginRead
    /\ batchEnd' = Len(starts)
    /\ UNCHANGED <<starts, through, bound, observations>>

(* A canceled probe leaves the previous result alone. A failed quorum
   publishes no usable bound, even if an earlier probe succeeded. *)
Finish ==
    /\ phase \in {"probing", "applying"}
    /\ IF phase = "applying"
          THEN /\ through' = batchEnd /\ bound' = target
          ELSE \/ UNCHANGED <<through, bound>>
               \/ /\ through' = batchEnd /\ bound' = -1
    /\ phase' = "idle" /\ floor' = 0 /\ target' = 0
    /\ replies' = [n \in Members |-> -1]
    /\ UNCHANGED <<votes, chosen, learned, cursor, starts, batchEnd, observations>>

TakeProof(r) ==
    /\ phase = "idle" /\ r <= through /\ bound >= 0
    /\ observations[r] = -1
    /\ observations' = [observations EXCEPT ![r] = bound]
    /\ UNCHANGED <<vars, starts, batchEnd, through, bound>>

BatchNext ==
    \/ /\ \/ \E n \in Members, i \in Slots : Vote(n, i)
          \/ \E i \in Slots : Decide(i) \/ Learn(i)
          \/ \E n \in Members : Probe(n)
          \/ Apply \/ Seal
       /\ UNCHANGED queue
    \/ Register \/ CloseBatch \/ Finish
    \/ \E r \in 1..MaxReaders : TakeProof(r)

BatchSpec == BatchInit /\ [][BatchNext]_allVars

BatchCoversInvocations ==
    /\ through <= batchEnd /\ batchEnd <= Len(starts)
    /\ bound >= 0 => \A r \in 1..through : bound >= starts[r]

ReaderCanServeFreshPrefix ==
    \A r \in 1..Len(starts) :
        observations[r] >= 0 /\ cursor >= observations[r] =>
            cursor >= starts[r] /\ (1..cursor) \subseteq chosen
=========================================================================
