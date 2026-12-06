------------------------ MODULE QuePaxaRound ------------------------
(*
 Concrete first-round safety, algorithms 3 and 4 of Tennage et al. Two
 proposers compete at three durable recorders. A send can update a recorder
 without counting its response. Responses that count are sampled at the
 recorder and may be separated by arbitrary other actions. Lagging proposers
 can jump to a newer recorder step. This scope ends after phase 2 of round 1.
 Requests from earlier steps may still reach a recorder after a decision.
 Proposers retain their state throughout this bounded round.
*)
EXTENDS Naturals, FiniteSets
CONSTANTS Need, FastAll
Voters == 1..3
Proposers == 0..1
ASSUME Need \in {1,2}
Max(a,b) == IF a > b THEN a ELSE b
(* Packed priority, author and binary value in the same lexicographic order
   as the wire triple. H = 4. Recorder identities are interchangeable in
   this slot, so sorting the three backup priorities covers every possible
   ordering and tie without enumerating equivalent voter permutations. *)
High(v) == v \div 4 = 4
Value(v) == v % 2
EmptyRec == [s |-> 0, first |-> 0, best |-> 0, prev |-> 0]
Reply(r) == [s |-> r.s, first |-> r.first, prev |-> r.prev]
Clear(s,v) == [s |-> s, v |-> v, seen |-> {}, reply |-> Reply(EmptyRec)]
VARIABLES ranks, rec, prop, issued, decisions
vars == <<ranks, rec, prop, issued, decisions>>
Init ==
    /\ ranks \in {<<1,1,1>>, <<1,1,2>>, <<1,2,2>>, <<1,2,3>>}
    /\ rec = [j \in Voters |-> EmptyRec]
    /\ prop = [i \in Proposers |-> Clear(4,IF i = 0 THEN 16 ELSE 19)]
    /\ issued = [i \in Proposers |-> [s \in 4..6 |-> IF s = 4 THEN prop[i].v ELSE 0]]
    /\ decisions = {}

Request(i,j,s) ==
    IF s = 4 /\ i # 0
    THEN 4 * ranks[j] + (issued[i][s] % 4)
    ELSE issued[i][s]
Record(r,s,v) ==
    IF s > r.s THEN [s |-> s, first |-> v, best |-> v,
                      prev |-> IF s = r.s+1 THEN r.best ELSE 0]
    ELSE IF s = r.s THEN [r EXCEPT !.best = Max(@,v)] ELSE r

(* Repetition covers lost responses, including delivery to a third recorder
   whose response never enters the proposer's chosen quorum. *)
Post(i,j,s) ==
    /\ issued[i][s] # 0
    /\ LET r == Record(rec[j],s,Request(i,j,s))
       IN /\ r # rec[j] /\ rec' = [rec EXCEPT ![j] = r]
    /\ UNCHANGED <<prop,issued,decisions>>

Count(i,j,tie) ==
    LET p == prop[i]
        r == Record(rec[j],p.s,Request(i,j,p.s))
        prev == IF p.seen = {} THEN Reply(r) ELSE p.reply
        first == Max(prev.first,r.first)
        best == Max(prev.prev,r.prev)
        (* Returned responses can arrive in either order. The implementation
           uses the last response at a tied maximum step for catch-up. *)
        newest == IF r.s > prev.s \/ (r.s = prev.s /\ tie) THEN Reply(r) ELSE prev
        fast == IF FastAll THEN High(prev.first) /\ High(r.first)
                           ELSE High(prev.first) \/ High(r.first)
        decide == newest.s = p.s /\
                  ((p.s = 4 /\ fast) \/ (p.s = 6 /\ p.v = best))
    IN /\ p.s <= 6 /\ j \notin p.seen
       /\ rec' = [rec EXCEPT ![j] = r]
       /\ IF Cardinality(p.seen) + 1 < Need
          THEN /\ prop' = [prop EXCEPT ![i].seen = @ \cup {j}, ![i].reply = Reply(r)]
               /\ UNCHANGED <<issued,decisions>>
          ELSE /\ prop' = [prop EXCEPT ![i] =
                   IF decide THEN Clear(7,0)
                   ELSE IF newest.s > p.s THEN Clear(newest.s,newest.first)
                   ELSE Clear(p.s+1,IF p.s = 4 THEN first ELSE p.v)]
               /\ issued' = IF prop'[i].s <= 6
                            THEN [issued EXCEPT ![i][prop'[i].s] = prop'[i].v]
                            ELSE issued
               /\ decisions' = IF decide THEN decisions \cup {Value(IF p.s = 4 THEN first ELSE p.v)}
                               ELSE decisions

Next == /\ UNCHANGED ranks
        /\ \E i \in Proposers, j \in Voters :
             (\E s \in 4..6 : Post(i,j,s)) \/ (\E tie \in BOOLEAN : Count(i,j,tie))
Spec == Init /\ [][Next]_vars
Agreement == Cardinality(decisions) <= 1
=============================================================================
