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

---------------------- MODULE AntflyServerlessPublication ----------------------
(*
  Serverless object-store publication: two fenced publishers, one retention
  (vacuum) worker and one pinned reader over one namespace.

  CODE ANCHORS (zig/pkg/antfly/src/serverless/)
    head_coordination.zig      Record{head_version, owner_id, fencing_token,
                               expires_at_unix_ns, released}; payloadAlloc
                               (body fingerprint so metadata-only changes move
                               body-derived ETags)              -> rec, Write
    build/object_work_lease_store.zig
                               acquire / renew / release (compareAndPut on the
                               HEAD object with the read revision);
                               reserveFencingToken (HEAD_FENCE floor)
                                                    -> AcqRead/AcqPut, Prepare,
                                                       Release, nextTok
    build/work_lease.zig       HeldLease.preparePublication (renew, then fence)
                               uploadFence                      -> Prepare
    catalog/object_progress_store.zig
                               compareAndSwapHeadMaybeFenced: read HEAD, check
                               expected head, owner, token, !released, then
                               compareAndPut(revision of that read)
                                                    -> CasRead, CasPut
    build/builder.zig          publishNamespaceWithMetricAndPlanGuardedUntil,
                               putManifestForPublication (create-only put,
                               bump past an existing version), stampPublicationFence,
                               compareAndSwapHeadGuarded         -> PutManifest
    artifacts/ scoped uploads  UploadScope.forPublication(fencing token, nonce)
                                                                 -> ascope
    build/retention.zig        Pruner.pruneNamespaceAdmitted: lease barrier
                               (acquireHeld + release), read HEAD, keep lineage,
                               compareAndSwapManifestGcFloor, then read pins,
                               mark retained, delete unretained artifacts,
                               sweepScopedUploads(retired_before), delete
                               manifests (deleteRetiredCandidate)
                                                    -> Vac* actions
    manifest/object_store.zig  deleteRetiredCandidate (token < cutoff, not HEAD,
                               compareAndDelete)                 -> VacDeleteManifest
    manifest/read_lease.zig    acquireAt: publish pin, THEN check the floor;
                               protects() grace                  -> RPinStep/RCheckStep
    query/runtime.zig          openHeadSession / openVersionSession
                                                    -> RReadHead/RReadManifest
    catalog/service.zig        enrichmentCompletionAlloc pins HEAD through
                               read_lease.Cache.acquire          -> FactsPin

  WHAT IT CHECKS
    Q1 HeadManifestDurable, AdoptableManifestDurable: HEAD, and any manifest
       whose writer still holds the fence, reference only present artifacts
       (artifacts before manifest before HEAD).
    Q2 FencedHeadWrites: every successful HEAD CAS was made under the fencing
       token that the HEAD record held at the moment of the write.
    Q3 NoForkedCommit, CommittedManifestImmutable: HEAD never forks (no lost
       commit) and a committed manifest at or above the GC floor is never
       replaced or removed.
    Q4 ReaderSnapshotIntact, NeverAdoptedAndCollected: vacuum never deletes
       what HEAD or a floor-admitted pinned reader uses; a crashed/uncertain
       publication is either adopted (HEAD) or collected, never both.
    Q5 ReaderSeesCommittedSnapshot: an admitted reader reads exactly one
       committed manifest.
    Liveness (FairSpec, section "liveness"): LeaseHolderCommits (a publisher
    whose lease is not disturbed by crash or expiry commits);
    OrphansEventuallyCollected (garbage artifacts are eventually deleted).

  OBJECT-STORE ASSUMPTIONS (constants; TRUE in every positive check)
    StoreAtomicConditionalPut  compareAndPut checks the revision and writes
                               atomically (objectstore Client.compareAndPut).
    StoreReadAfterWrite        a read of HEAD returns the latest committed write.
    HeadEtagCoversLeaseFields  code property: every HEAD record change moves the
                               revision (head_coordination payload fingerprint).
    ReaderStopsBeforePinExpiry bounded clock skew: a reader stops using a pin
                               before GC treats it as expired (read_lease grace).

  DELIBERATE OMISSIONS
    - Absolute time: lease and pin expiry are environment events. Publisher
      safety does not depend on time (fencing is token + revision).
    - Burned fencing tokens (reserveFencingToken before a lost CAS) are gaps
      only; a token is allocated on a successful acquire.
    - keep_latest_versions=1, so lineage is {HEAD}. The barrier is acquire
      then release (VacBarrierPut, VacBarrierRelease); LIST is its own step
      right after the HEAD read (VacList); manifests are deleted one version
      at a time (VacDeleteManifest).
    - One publication per lease (compaction takes its own lease, so it is
      another attempt); checkpoint renewals are Heartbeat; a build that ends
      before its manifest (nothing to publish, HeadChanged, lost renewal) is
      Abandon. WAL, enrichment, graph page DAGs and builder source protection
      (GraphSourceProtection) are omitted.
    - Each attempt uploads one scoped artifact; a manifest may carry forward the
      base manifest's refs (shared artifacts).
    - Ambiguous (late) lease replies and recordMatches read-back are not modeled.
    - Unscoped/global content IDs and unfenced (token 0) manifests are omitted,
      except the admin route below.
    - IncludeAdminHeadPublish (FALSE in positive checks) adds the unfenced
      HttpHandler.handlePublishHead path (compareAndSwapHead without a fence,
      allowed whenever the HEAD record is released).
    - OtherPinners (FALSE under FairSpec, where an unfair re-pin cycle would
      starve collection) adds FactsPin: catalog pins from worker processes.
    - ReaderPinsSnapshot=FALSE lets each read skip the pin, as
      openVersionSession does for manifests without document_facts / paged
      graph roots (no pin, no floor check). acquireAt's early floor check
      before the pin is RPreCheck.

  BOUNDS: Pubs={p1,p2}; MaxAttempts publisher acquisitions (= artifacts = max
  manifest version); MaxBarriers vacuum runs; tokens <= MaxAttempts+MaxBarriers.
  positive (2,1) 1.25M states; see the cfgs for the other sections.

  CHECKS (from zig/: bash ../scripts/tla-check.sh run <id>)
    AntflyServerlessPublication            safety, positive
    AntflyServerlessPublication-liveness   FairSpec liveness
    AntflyServerlessPublication-heavy-attempts / -heavy-runs   larger bounds
    AntflyServerlessPublicationBad*        one mutant per named invariant/property
    AntflyServerlessPublicationBadLead*    code paths that violate a property

  CORRESPONDENCE TIER: hand-modeled from code. Related tests: retention.zig and
  read_lease.zig unit tests, object_progress_store.zig tests,
  builder.zig "serverless publication advances past a conflicting orphan
  manifest"; serverless workflow/object-store VOPR covers publish + HEAD CAS.

  TRACE CONFORMANCE: TraceAntflyServerlessPublication.tla validates real
    histories of the VOPR scenario "serverless-publication-race"
    (vopr/serverless_publication.zig: production publishers, retention and
    reader over one object store, crash and lease-expiry faults) exported
    with `vopr tla --domain serverless`. Event vocabulary and its mapping to
    these actions are in that module's header. Run:
    make tla-conformance SCENARIO=serverless-publication DOMAIN=serverless
      TRACE_MODEL_CONFORMANCE=TraceAntflyServerlessPublication
*)

EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    MaxAttempts,
    MaxBarriers,
    \* Object-store assumptions and code properties (TRUE = as implemented).
    StoreAtomicConditionalPut,
    StoreReadAfterWrite,
    HeadEtagCoversLeaseFields,
    ReaderStopsBeforePinExpiry,
    ReaderPinsSnapshot,
    \* Environment / scheduling knobs.
    VacuumMayCrash,
    VacuumOnDemand,
    IncludeAdminHeadPublish,
    BarrierMayExpire,
    OtherPinners,
    \* Code mutants.
    BuggyManifestBeforeArtifacts,
    BuggySkipFenceCheck,
    BuggyManifestOverwrite,
    BuggyRenewAfterFenceRead,
    BuggyFloorCheckBeforePin,
    BuggyVacuumIgnoresPins,
    BuggyReaderUsesLatestManifest,
    BuggyCollectUnfencedCandidates,
    BuggyIgnoreRetained,
    BuggySweepSkipsUnmanifested

ASSUME MaxAttempts \in Nat \ {0} /\ MaxBarriers \in Nat
ASSUME \A b \in {StoreAtomicConditionalPut, StoreReadAfterWrite,
                 HeadEtagCoversLeaseFields, ReaderStopsBeforePinExpiry,
                 ReaderPinsSnapshot, VacuumMayCrash, VacuumOnDemand,
                 IncludeAdminHeadPublish, BarrierMayExpire,
                 OtherPinners} : b \in BOOLEAN

Pubs == {"p1", "p2"}
Vac == "vac"
Procs == Pubs \cup {Vac}
NoOwner == "none"
MaxTok == MaxAttempts + MaxBarriers
Atts == 1..MaxAttempts
Vers == 1..MaxAttempts
Toks == 0..MaxTok

PubPcs == {"idle", "acq", "upload", "manifest", "prepare", "casread", "renew",
           "casput", "casapply", "release"}
VacPcs == {"idle", "barrier", "vrelease", "head", "list", "floor", "pins", "mark",
           "sweep", "manifests"}
ReaderPcs == {"idle", "gothead", "pin", "check", "reading"}

NoM == [att |-> 0, tok |-> 0, parent |-> 0, refs |-> {}]

Max(S) == CHOOSE x \in S : \A y \in S : y <= x

VARIABLES
    rec,        \* HEAD object: head_coordination.Record (+ expired = time passed)
    snap,       \* snap[q]: revision q captured on its last HEAD read still matches
    nextTok,    \* HEAD_FENCE floor: last issued fencing token
    nextAtt,    \* last issued publication attempt (= artifact id)
    pc, ptok, patt, pbase, pver,
    art,        \* artifact object state: none / present / deleted
    ascope,     \* upload scope fencing token of each attempt's artifact
    mv,         \* immutable manifest objects by version
    floor,      \* MANIFEST_GC_FLOOR
    pins,       \* READ_PINS/<version> with a live deadline
    rpc, rv, ratt, rrefs,
    vpc, vT, vhead, vlisted, vkept, vretained, vdel, vcands, vprune, vbarriers,
    commitLog,  \* history: successful HEAD CAS records
    adopted,    \* history: attempts that became HEAD
    collected,  \* history: attempts deleted as retired candidates
    disturbed   \* history: attempts whose publisher crashed or lease expired

leaseVars == <<rec, snap, nextTok>>
pubVars == <<pc, ptok, patt, pbase, pver, nextAtt>>
storeVars == <<art, ascope, mv, floor, pins>>
readerVars == <<rpc, rv, ratt, rrefs>>
vacVars == <<vpc, vT, vhead, vlisted, vkept, vretained, vdel, vcands, vprune, vbarriers>>
ghostVars == <<commitLog, adopted, collected, disturbed>>
vars == <<leaseVars, pubVars, storeVars, readerVars, vacVars, ghostVars>>

Present(v) == mv[v].att # 0
Listed == {v \in Vers : Present(v)}
HeadRefs == IF rec.head # 0 /\ Present(rec.head) THEN mv[rec.head].refs ELSE {}
Holder(p) == rec.owner = p /\ rec.tok = ptok[p] /\ ~rec.released

\* Every conditional write to the HEAD object moves its revision. Without the
\* body fingerprint, a body-derived ETag moves only when head_version moves.
Write(new) ==
    /\ rec' = new
    /\ snap' = [q \in Procs |-> snap[q] /\ ~HeadEtagCoversLeaseFields
                                       /\ new.head = rec.head]

Init ==
    /\ rec = [head |-> 0, owner |-> NoOwner, tok |-> 0, released |-> TRUE, expired |-> FALSE]
    /\ snap = [q \in Procs |-> FALSE]
    /\ nextTok = 0
    /\ nextAtt = 0
    /\ pc = [p \in Pubs |-> "idle"]
    /\ ptok = [p \in Pubs |-> 0]
    /\ patt = [p \in Pubs |-> 0]
    /\ pbase = [p \in Pubs |-> 0]
    /\ pver = [p \in Pubs |-> 0]
    /\ art = [a \in Atts |-> "none"]
    /\ ascope = [a \in Atts |-> 0]
    /\ mv = [v \in Vers |-> NoM]
    /\ floor = 0
    /\ pins = {}
    /\ rpc = "idle" /\ rv = 0 /\ ratt = 0 /\ rrefs = {}
    /\ vpc = "idle" /\ vT = 0 /\ vhead = 0 /\ vlisted = {} /\ vkept = {} /\ vretained = {}
    /\ vdel = {} /\ vcands = {} /\ vprune = {} /\ vbarriers = 0
    /\ commitLog = {}
    /\ adopted = {}
    /\ collected = {}
    /\ disturbed = {}

-----------------------------------------------------------------------------
(* Publishers *)

SetPc(p, s) == pc' = [pc EXCEPT ![p] = s]

ResetPub(p) ==
    /\ pc' = [pc EXCEPT ![p] = "idle"]
    /\ ptok' = [ptok EXCEPT ![p] = 0]
    /\ patt' = [patt EXCEPT ![p] = 0]
    /\ pbase' = [pbase EXCEPT ![p] = 0]
    /\ pver' = [pver EXCEPT ![p] = 0]

\* acquire also derives expires_at from an earlier clock read, so a new lease
\* may land already expired after time passed (an expiry folded into the
\* acquisition). The vacuum barrier only where BarrierMayExpire.
AcqExpired(o) == IF o = Vac /\ ~BarrierMayExpire THEN {FALSE} ELSE BOOLEAN

\* ObjectWorkLeaseStore.acquire: read the record; only a released or expired
\* lease may be taken.
AcqRead(p) ==
    /\ pc[p] = "idle"
    /\ nextAtt < MaxAttempts
    /\ rec.released \/ rec.expired
    /\ SetPc(p, "acq")
    /\ snap' = [snap EXCEPT ![p] = TRUE]
    /\ UNCHANGED <<rec, nextTok, ptok, patt, pbase, pver, nextAtt, storeVars,
                   readerVars, vacVars, ghostVars>>

\* compareAndPut(revision of the read) with a fresh token from HEAD_FENCE.
AcqPut(p) ==
    /\ pc[p] = "acq"
    /\ IF snap[p] /\ nextAtt < MaxAttempts   \* second conjunct: model bound only
         THEN LET t == nextTok + 1
                  a == nextAtt + 1
              IN /\ \E e \in AcqExpired(p) :
                      /\ Write([head |-> rec.head, owner |-> p, tok |-> t,
                                released |-> FALSE, expired |-> e])
                      /\ disturbed' = IF e THEN disturbed \cup {a} ELSE disturbed
                 /\ nextTok' = t
                 /\ nextAtt' = a
                 /\ ptok' = [ptok EXCEPT ![p] = t]
                 /\ patt' = [patt EXCEPT ![p] = a]
                 /\ pbase' = [pbase EXCEPT ![p] = rec.head]
                 /\ ascope' = [ascope EXCEPT ![a] = t]
                 /\ SetPc(p, IF BuggyManifestBeforeArtifacts THEN "manifest" ELSE "upload")
         ELSE /\ SetPc(p, "idle")
              /\ UNCHANGED <<rec, snap, nextTok, nextAtt, ptok, patt, pbase, ascope,
                             disturbed>>
    /\ UNCHANGED <<pver, art, mv, floor, pins, readerVars, vacVars, commitLog,
                   adopted, collected>>

\* Scoped artifact upload (may land after a sweep: "late upload").
Upload(p) ==
    /\ pc[p] = "upload"
    /\ art' = [art EXCEPT ![patt[p]] = "present"]
    /\ SetPc(p, IF BuggyManifestBeforeArtifacts THEN "prepare" ELSE "manifest")
    /\ UNCHANGED <<leaseVars, ptok, patt, pbase, pver, nextAtt, ascope, mv,
                   floor, pins, readerVars, vacVars, ghostVars>>

\* putManifestForPublication: create-only put at base+1, bumping past any
\* existing version. The manifest may carry forward the base's artifacts.
PutManifest(p) ==
    /\ pc[p] = "manifest"
    /\ LET b == pbase[p]
           target == IF BuggyManifestOverwrite \/ ~(b + 1 \in Vers) \/ ~Present(b + 1)
                       THEN b + 1
                       ELSE Max(Listed \cup {b + 1}) + 1
       IN IF (b = 0 \/ Present(b)) /\ target \in Vers
            THEN \E carry \in BOOLEAN :
                   /\ mv' = [mv EXCEPT ![target] =
                               [att |-> patt[p], tok |-> ptok[p], parent |-> b,
                                refs |-> {patt[p]} \cup
                                         (IF carry /\ b # 0 THEN mv[b].refs ELSE {})]]
                   /\ pver' = [pver EXCEPT ![p] = target]
                   /\ SetPc(p, IF BuggyManifestBeforeArtifacts THEN "upload" ELSE "prepare")
            ELSE /\ SetPc(p, "release")
                 /\ UNCHANGED <<mv, pver>>
    /\ UNCHANGED <<leaseVars, ptok, patt, pbase, nextAtt, art, ascope, floor,
                   pins, readerVars, vacVars, ghostVars>>

\* ObjectWorkLeaseStore.renew computes expires_at from a clock read taken
\* before its HEAD read and compareAndPut; if the old deadline passes in
\* between, the renewal lands already expired (never fresher than "now").
\* A renewal whose bytes equal the stored record (same expires_at: the clock
\* did not move since the last write) leaves the content-derived revision
\* unchanged, so it is a no-op for every conditional writer.
RenewWrite ==
    \/ \E e \in {FALSE, rec.expired} : Write([rec EXCEPT !.expired = e])
    \/ UNCHANGED <<rec, snap>>

\* HeldLease.preparePublication renews before the fenced CAS reads HEAD.
Prepare(p) ==
    /\ pc[p] = "prepare"
    /\ IF BuggyRenewAfterFenceRead
         THEN /\ SetPc(p, "casread") /\ UNCHANGED <<rec, snap>>
         ELSE IF Holder(p)
                THEN RenewWrite /\ SetPc(p, "casread")
                ELSE SetPc(p, "release") /\ UNCHANGED <<rec, snap>>
    /\ UNCHANGED <<nextTok, ptok, patt, pbase, pver, nextAtt, storeVars,
                   readerVars, vacVars, ghostVars>>

\* compareAndSwapHeadMaybeFenced, first half: read and validate.
CasRead(p) ==
    /\ pc[p] = "casread"
    /\ IF rec.head # pbase[p]
         THEN SetPc(p, "release") /\ UNCHANGED snap                 \* HeadChanged
         ELSE IF ~Holder(p) /\ ~BuggySkipFenceCheck
                THEN SetPc(p, "release") /\ UNCHANGED snap          \* WorkLeaseLost
                ELSE /\ SetPc(p, IF BuggyRenewAfterFenceRead THEN "renew" ELSE "casput")
                     /\ snap' = [snap EXCEPT ![p] = TRUE]
    /\ UNCHANGED <<rec, nextTok, ptok, patt, pbase, pver, nextAtt, storeVars,
                   readerVars, vacVars, ghostVars>>

\* Mutant only: the renew lands between the fenced read and the put.
LateRenew(p) ==
    /\ pc[p] = "renew"
    /\ IF Holder(p)
         THEN RenewWrite /\ SetPc(p, "casput")
         ELSE SetPc(p, "release") /\ UNCHANGED <<rec, snap>>
    /\ UNCHANGED <<nextTok, ptok, patt, pbase, pver, nextAtt, storeVars,
                   readerVars, vacVars, ghostVars>>

Commit(p) ==
    /\ Write([head |-> pver[p], owner |-> p, tok |-> ptok[p],
              released |-> FALSE, expired |-> rec.expired])
    /\ commitLog' = commitLog \cup
                    {[att |-> patt[p], ver |-> pver[p], parent |-> pbase[p],
                      wtok |-> ptok[p], rtok |-> rec.tok]}
    /\ adopted' = adopted \cup {patt[p]}

\* compareAndSwapHeadMaybeFenced, second half: compareAndPut(revision).
CasPut(p) ==
    /\ pc[p] = "casput"
    /\ IF ~snap[p]
         THEN SetPc(p, "release") /\ UNCHANGED <<rec, snap, commitLog, adopted>>
         ELSE IF StoreAtomicConditionalPut
                THEN Commit(p) /\ SetPc(p, "release")
                ELSE SetPc(p, "casapply") /\ UNCHANGED <<rec, snap, commitLog, adopted>>
    /\ UNCHANGED <<nextTok, ptok, patt, pbase, pver, nextAtt, storeVars,
                   readerVars, vacVars, collected, disturbed>>

\* Non-atomic conditional put (assumption weakened): the write lands later.
CasApply(p) ==
    /\ pc[p] = "casapply"
    /\ Commit(p)
    /\ SetPc(p, "release")
    /\ UNCHANGED <<nextTok, ptok, patt, pbase, pver, nextAtt, storeVars,
                   readerVars, vacVars, collected, disturbed>>

\* HeldLease.release (deferred on every exit path).
Release(p) ==
    /\ pc[p] = "release"
    /\ IF Holder(p)
         THEN Write([rec EXCEPT !.released = TRUE, !.expired = FALSE])
         ELSE UNCHANGED <<rec, snap>>
    /\ ResetPub(p)
    /\ UNCHANGED <<nextTok, nextAtt, storeVars, readerVars, vacVars, ghostVars>>

\* HeldLease.renewIfNeeded at a build checkpoint (guard.check, uploadFence,
\* cancellation checkpoints): renew the exact owner/token. Not part of
\* PubStep, so fairness never forces it.
Heartbeat(p) ==
    /\ pc[p] \in {"upload", "manifest", "prepare"}
    /\ Holder(p)
    /\ RenewWrite
    /\ UNCHANGED <<nextTok, pubVars, storeVars, readerVars, vacVars, ghostVars>>

\* The build ends before its manifest: nothing left to publish (another
\* publisher won after buildStatus), HeadChanged at build start, a lost
\* renewal (WorkLeaseLost) or a missing base. The deferred release follows.
Abandon(p) ==
    /\ pc[p] \in {"upload", "manifest"}
    /\ SetPc(p, "release")
    /\ UNCHANGED <<leaseVars, ptok, patt, pbase, pver, nextAtt, storeVars,
                   readerVars, vacVars, ghostVars>>

Crash(p) ==
    /\ pc[p] # "idle"
    /\ ResetPub(p)
    /\ disturbed' = disturbed \cup ({patt[p]} \ {0})
    /\ UNCHANGED <<leaseVars, nextAtt, storeVars, readerVars, vacVars,
                   commitLog, adopted, collected>>

\* Time passes beyond expires_at_unix_ns (no object write).
LeaseExpire ==
    /\ ~rec.released
    /\ ~rec.expired
    \* Liveness sections assume the vacuum releases its barrier within the
    \* barrier TTL (30 s); safety sections let it expire.
    /\ BarrierMayExpire \/ rec.owner # Vac
    /\ rec' = [rec EXCEPT !.expired = TRUE]
    /\ disturbed' = disturbed \cup
         {patt[q] : q \in {r \in Pubs : pc[r] # "idle" /\ ptok[r] = rec.tok /\ patt[r] # 0}}
    /\ UNCHANGED <<snap, nextTok, pubVars, storeVars, readerVars, vacVars,
                   commitLog, adopted, collected>>

\* HttpHandler.handlePublishHead: unfenced compareAndSwapHead, permitted
\* whenever the HEAD record is released (lead; off in positive checks).
AdminPublish ==
    /\ IncludeAdminHeadPublish
    /\ rec.released
    /\ \E v \in Listed :
         /\ v > rec.head
         /\ Write([rec EXCEPT !.head = v])
         /\ commitLog' = commitLog \cup
              {[att |-> mv[v].att, ver |-> v, parent |-> rec.head,
                wtok |-> rec.tok, rtok |-> rec.tok]}
         /\ adopted' = adopted \cup {mv[v].att}
    /\ UNCHANGED <<nextTok, pubVars, storeVars, readerVars, vacVars,
                   collected, disturbed>>

-----------------------------------------------------------------------------
(* Reader (QueryRuntime.openHeadSession + read_lease.acquireAt) *)

ResetReader ==
    /\ rpc' = "idle" /\ rv' = 0 /\ ratt' = 0 /\ rrefs' = {}

RReadHead ==
    /\ rpc = "idle"
    /\ rec.head # 0
    /\ rpc' = "gothead"
    /\ rv' = IF BuggyReaderUsesLatestManifest /\ Listed # {} THEN Max(Listed) ELSE rec.head
    /\ UNCHANGED <<ratt, rrefs, leaseVars, pubVars, storeVars, vacVars, ghostVars>>

RReadManifest ==
    /\ rpc = "gothead"
    /\ IF Present(rv)
         THEN /\ ratt' = mv[rv].att
              /\ rrefs' = mv[rv].refs
              \* openVersionSession pins only manifests with document_facts or
              \* paged graph roots; ReaderPinsSnapshot=TRUE assumes every one does.
              /\ rpc' \in IF ReaderPinsSnapshot THEN {"pin"} ELSE {"pin", "reading"}
              /\ UNCHANGED rv
         ELSE ResetReader
    /\ UNCHANGED <<leaseVars, pubVars, storeVars, vacVars, ghostVars>>

\* Publish the pin, then check the floor (the order acquireAt requires).
RPinStep ==
    /\ rpc = "pin"
    /\ IF BuggyFloorCheckBeforePin
         THEN /\ IF rv < floor THEN ResetReader
                 ELSE rpc' = "check" /\ UNCHANGED <<rv, ratt, rrefs>>
              /\ UNCHANGED pins
         ELSE /\ pins' = pins \cup {rv}
              /\ rpc' = "check"
              /\ UNCHANGED <<rv, ratt, rrefs>>
    /\ UNCHANGED <<leaseVars, pubVars, art, ascope, mv, floor, vacVars, ghostVars>>

\* acquireAt also checks the floor before publishing the pin (early exit).
RPreCheck ==
    /\ rpc = "pin"
    /\ ~BuggyFloorCheckBeforePin
    /\ rv < floor
    /\ ResetReader
    /\ UNCHANGED <<leaseVars, pubVars, storeVars, vacVars, ghostVars>>

RCheckStep ==
    /\ rpc = "check"
    /\ IF BuggyFloorCheckBeforePin
         THEN /\ pins' = pins \cup {rv}
              /\ rpc' = "reading"
              /\ UNCHANGED <<rv, ratt, rrefs>>
         ELSE /\ IF rv < floor THEN ResetReader     \* ManifestVersionRetired
                 ELSE rpc' = "reading" /\ UNCHANGED <<rv, ratt, rrefs>>
              /\ UNCHANGED pins
    /\ UNCHANGED <<leaseVars, pubVars, art, ascope, mv, floor, vacVars, ghostVars>>

RClose ==
    /\ rpc = "reading"
    /\ ResetReader
    /\ UNCHANGED <<leaseVars, pubVars, storeVars, vacVars, ghostVars>>

PinExpire(v) ==
    /\ v \in pins
    /\ ReaderStopsBeforePinExpiry => ~(rpc \in {"check", "reading"} /\ rv = v)
    /\ pins' = pins \ {v}
    /\ UNCHANGED <<leaseVars, pubVars, art, ascope, mv, floor, readerVars,
                   vacVars, ghostVars>>

\* Another pinner (catalog enrichmentCompletionAlloc in a worker process, via
\* read_lease.Cache.acquire): acquireAt's floor check, then the pin write.
\* Its later reads are not modeled; it only adds a pin.
FactsPin(v) ==
    /\ OtherPinners
    /\ ~(v < floor)
    /\ pins' = pins \cup {v}
    /\ UNCHANGED <<leaseVars, pubVars, art, ascope, mv, floor, readerVars,
                   vacVars, ghostVars>>

-----------------------------------------------------------------------------
(* Vacuum (retention Pruner.pruneNamespaceAdmitted) *)

ResetVac ==
    /\ vpc' = "idle" /\ vT' = 0 /\ vhead' = 0 /\ vlisted' = {} /\ vkept' = {} /\ vretained' = {}
    /\ vdel' = {} /\ vcands' = {} /\ vprune' = {}

\* Artifact a is garbage: present, unreachable from HEAD, a reader, a live
\* pin, or a still-running fence holder. Liveness/scheduling oracle only.
Orphan(a) ==
    /\ art[a] = "present"
    /\ a \notin HeadRefs
    /\ ~(rpc = "gothead" /\ Present(rv) /\ a \in mv[rv].refs)
    /\ ~(rpc \in {"pin", "check", "reading"} /\ a \in rrefs)
    /\ \A v \in pins : Present(v) => a \notin mv[v].refs
    /\ ~\E p \in Pubs : pc[p] # "idle" /\ patt[p] = a /\ ptok[p] = rec.tok /\ ~rec.released

VacBarrierRead ==
    /\ vpc = "idle"
    /\ vbarriers < MaxBarriers
    /\ rec.released \/ rec.expired
    /\ VacuumOnDemand => \E a \in Atts : Orphan(a)
    /\ vpc' = "barrier"
    /\ snap' = [snap EXCEPT ![Vac] = TRUE]
    /\ UNCHANGED <<rec, nextTok, vT, vhead, vlisted, vkept, vretained, vdel, vcands,
                   vprune, vbarriers, pubVars, storeVars, readerVars, ghostVars>>

\* acquireHeld: retired_before = the barrier token.
VacBarrierPut ==
    /\ vpc = "barrier"
    /\ IF snap[Vac]
         THEN LET t == nextTok + 1 IN
              /\ \E e \in AcqExpired(Vac) :
                   Write([head |-> rec.head, owner |-> Vac, tok |-> t,
                          released |-> FALSE, expired |-> e])
              /\ nextTok' = t
              /\ vT' = t
              /\ vbarriers' = vbarriers + 1
              /\ vpc' = "vrelease"
              /\ UNCHANGED <<vhead, vlisted, vkept, vretained, vdel, vcands, vprune>>
         ELSE /\ ResetVac
              /\ UNCHANGED <<rec, snap, nextTok, vbarriers>>
    /\ UNCHANGED <<pubVars, storeVars, readerVars, ghostVars>>

\* barrier.release() right away; a takeover in between (expiry) makes the
\* release fail and the pass ends (WorkLeaseLost).
VacBarrierRelease ==
    /\ vpc = "vrelease"
    /\ IF rec.owner = Vac /\ rec.tok = vT /\ ~rec.released
         THEN /\ Write([rec EXCEPT !.released = TRUE, !.expired = FALSE])
              /\ vpc' = "head"
              /\ UNCHANGED <<vT, vhead, vlisted, vkept, vretained, vdel, vcands, vprune>>
         ELSE /\ ResetVac
              /\ UNCHANGED <<rec, snap>>
    /\ UNCHANGED <<nextTok, vbarriers, pubVars, storeVars, readerVars, ghostVars>>

PastHeads == {0} \cup {c.ver : c \in commitLog}

VacReadHead ==
    /\ vpc = "head"
    /\ \E h \in (IF StoreReadAfterWrite THEN {rec.head}
                 ELSE {x \in PastHeads : x <= rec.head}) :
         IF h < floor \/ (h # 0 /\ ~Present(h))
           THEN ResetVac /\ UNCHANGED vbarriers
           ELSE /\ vhead' = h
                /\ vpc' = "list"
                /\ UNCHANGED <<vT, vlisted, vkept, vretained, vdel, vcands, vprune, vbarriers>>
    /\ UNCHANGED <<leaseVars, pubVars, storeVars, readerVars, ghostVars>>

\* listVersionsAlloc right after the HEAD read: the snapshot every later
\* retention decision iterates.
VacList ==
    /\ vpc = "list"
    /\ vlisted' = Listed
    /\ vpc' = "floor"
    /\ UNCHANGED <<vT, vhead, vkept, vretained, vdel, vcands, vprune, vbarriers,
                   leaseVars, pubVars, storeVars, readerVars, ghostVars>>

\* Commit the retirement floor before reading any pin.
VacAdvanceFloor ==
    /\ vpc = "floor"
    /\ vkept' = IF vhead = 0 THEN {} ELSE {vhead}
    /\ floor' = IF vhead > floor THEN vhead ELSE floor
    /\ vpc' = "pins"
    /\ UNCHANGED <<vT, vhead, vlisted, vretained, vdel, vcands, vprune, vbarriers,
                   leaseVars, pubVars, art, ascope, mv, pins, readerVars, ghostVars>>

VacReadPins ==
    /\ vpc = "pins"
    /\ vkept' = IF BuggyVacuumIgnoresPins THEN vkept
                ELSE vkept \cup {v \in pins : v <= vhead}
    /\ vpc' = "mark"
    /\ UNCHANGED <<vT, vhead, vlisted, vretained, vdel, vcands, vprune, vbarriers,
                   leaseVars, pubVars, storeVars, readerVars, ghostVars>>

\* Mark: kept versions and above-HEAD candidates of newer (unretired) tokens
\* are roots; old versions and retired candidates are pruned.
VacMark ==
    /\ vpc = "mark"
    /\ LET snap0 == vlisted \cap Listed
           cands == {v \in snap0 : v > vhead /\
                         (BuggyCollectUnfencedCandidates \/ mv[v].tok < vT)}
           keepVers == (vkept \cap snap0) \cup {v \in snap0 : v > vhead /\ v \notin cands}
           retained == UNION {mv[v].refs : v \in keepVers}
           oldVers == {v \in snap0 : v <= vhead /\ v \notin vkept}
           pruned == UNION {mv[v].refs : v \in oldVers \cup cands}
       IN /\ vretained' = retained
          /\ vdel' = IF BuggyIgnoreRetained THEN pruned ELSE pruned \ retained
          /\ vcands' = cands
          /\ vprune' = oldVers
    /\ vpc' = "sweep"
    /\ UNCHANGED <<vT, vhead, vlisted, vkept, vbarriers, leaseVars, pubVars, storeVars,
                   readerVars, ghostVars>>

Deletable(a) ==
    \/ a \in vdel
    \/ ~BuggySweepSkipsUnmanifested /\ ascope[a] < vT /\ a \notin vretained

VacDeleteArtifact(a) ==
    /\ vpc = "sweep"
    /\ art[a] = "present"
    /\ Deletable(a)
    /\ art' = [art EXCEPT ![a] = "deleted"]
    /\ UNCHANGED <<ascope, mv, floor, pins, leaseVars, pubVars, readerVars,
                   vacVars, ghostVars>>

VacSweepDone ==
    /\ vpc = "sweep"
    /\ ~\E a \in Atts : art[a] = "present" /\ Deletable(a)
    /\ vpc' = "manifests"
    /\ UNCHANGED <<vT, vhead, vlisted, vkept, vretained, vdel, vcands, vprune, vbarriers,
                   leaseVars, pubVars, storeVars, readerVars, ghostVars>>

\* One version at a time, in listing order: deleteVersion for old versions;
\* deleteRetiredCandidate (re-read token, refuse HEAD, compareAndDelete)
\* for candidates.
DropCand(v) == v \in vcands /\ Present(v) /\ rec.head # v /\
               (BuggyCollectUnfencedCandidates \/ mv[v].tok < vT)
DropOld(v) == v \in vprune /\ Present(v)

VacDeleteManifest(v) ==
    /\ vpc = "manifests"
    /\ DropOld(v) \/ DropCand(v)
    /\ \A w \in vprune \cup vcands : w < v => ~(DropOld(w) \/ DropCand(w))
    /\ mv' = [mv EXCEPT ![v] = NoM]
    /\ collected' = IF DropCand(v) THEN collected \cup {mv[v].att} ELSE collected
    /\ vprune' = vprune \ {v}
    /\ vcands' = vcands \ {v}
    /\ UNCHANGED <<vpc, vT, vhead, vlisted, vkept, vretained, vdel, vbarriers,
                   leaseVars, pubVars, art, ascope, floor, pins, readerVars,
                   commitLog, adopted, disturbed>>

VacManifestsDone ==
    /\ vpc = "manifests"
    /\ ~\E v \in Vers : DropOld(v) \/ DropCand(v)
    /\ ResetVac
    /\ UNCHANGED <<vbarriers, leaseVars, pubVars, storeVars, readerVars, ghostVars>>

VacCrash ==
    /\ VacuumMayCrash
    /\ vpc # "idle"
    /\ ResetVac
    /\ UNCHANGED <<vbarriers, leaseVars, pubVars, storeVars, readerVars, ghostVars>>

-----------------------------------------------------------------------------

PubStep(p) ==
    \/ AcqRead(p) \/ AcqPut(p) \/ Upload(p) \/ PutManifest(p) \/ Prepare(p)
    \/ CasRead(p) \/ LateRenew(p) \/ CasPut(p) \/ CasApply(p) \/ Release(p)

VacStep ==
    \/ VacBarrierRead \/ VacBarrierPut \/ VacBarrierRelease \/ VacReadHead
    \/ VacList \/ VacAdvanceFloor \/ VacReadPins \/ VacMark \/ VacSweepDone
    \/ \E v \in Vers : VacDeleteManifest(v)
    \/ VacManifestsDone
    \/ \E a \in Atts : VacDeleteArtifact(a)

ReaderStep == RReadHead \/ RReadManifest \/ RPreCheck \/ RPinStep \/ RCheckStep \/ RClose

Next ==
    \/ \E p \in Pubs : PubStep(p) \/ Heartbeat(p) \/ Abandon(p) \/ Crash(p)
    \/ LeaseExpire
    \/ AdminPublish
    \/ VacStep
    \/ VacCrash
    \/ ReaderStep
    \/ \E v \in Vers : PinExpire(v)
    \/ \E v \in Vers : FactsPin(v)

Spec == Init /\ [][Next]_vars

FairSpec ==
    /\ Spec
    /\ \A p \in Pubs : WF_vars(PubStep(p))
    /\ WF_vars(VacStep)
    /\ WF_vars(ReaderStep)
    /\ WF_vars(LeaseExpire)
    /\ \A v \in Vers : WF_vars(PinExpire(v))

-----------------------------------------------------------------------------
(* Properties *)

TypeOK ==
    /\ rec \in [head : 0..MaxAttempts, owner : Procs \cup {NoOwner}, tok : Toks,
                released : BOOLEAN, expired : BOOLEAN]
    /\ snap \in [Procs -> BOOLEAN]
    /\ nextTok \in Toks /\ nextAtt \in 0..MaxAttempts
    /\ pc \in [Pubs -> PubPcs]
    /\ ptok \in [Pubs -> Toks] /\ patt \in [Pubs -> 0..MaxAttempts]
    /\ pbase \in [Pubs -> 0..MaxAttempts] /\ pver \in [Pubs -> 0..MaxAttempts]
    /\ art \in [Atts -> {"none", "present", "deleted"}]
    /\ ascope \in [Atts -> Toks]
    /\ \A v \in Vers : mv[v] = NoM \/
         mv[v] \in [att : Atts, tok : Toks, parent : 0..MaxAttempts, refs : SUBSET Atts]
    /\ floor \in 0..MaxAttempts /\ pins \subseteq Vers
    /\ rpc \in ReaderPcs /\ rv \in 0..MaxAttempts /\ ratt \in 0..MaxAttempts
    /\ rrefs \subseteq Atts
    /\ vpc \in VacPcs /\ vT \in Toks /\ vhead \in 0..MaxAttempts
    /\ vlisted \subseteq Vers
    /\ vkept \subseteq Vers /\ vretained \subseteq Atts /\ vdel \subseteq Atts
    /\ vcands \subseteq Vers /\ vprune \subseteq Vers /\ vbarriers \in 0..MaxBarriers
    /\ adopted \subseteq Atts /\ collected \subseteq Atts /\ disturbed \subseteq Atts

\* Q1: HEAD names a present manifest whose artifacts are all present.
HeadManifestDurable ==
    rec.head # 0 =>
        /\ Present(rec.head)
        /\ \A a \in mv[rec.head].refs : art[a] = "present"

\* Q1: a manifest that its writer can still publish references only present
\* artifacts (artifacts before manifest).
AdoptableManifestDurable ==
    \A p \in Pubs :
        (pc[p] # "idle" /\ pver[p] # 0 /\ Holder(p) /\ mv[pver[p]].att = patt[p])
            => \A a \in mv[pver[p]].refs : art[a] = "present"

\* Q2: every HEAD CAS was made under the token the record held at that moment.
FencedHeadWrites ==
    \A c \in commitLog : c.wtok = c.rtok

\* Q3: no two commits share a parent (a lost or overwritten commit forks HEAD).
NoForkedCommit ==
    \A c1, c2 \in commitLog : c1.parent = c2.parent => c1 = c2

\* Q3: a committed manifest at or above the GC floor stays the committed one.
CommittedManifestImmutable ==
    \A c \in commitLog :
        c.ver >= floor => (Present(c.ver) /\ mv[c.ver].att = c.att)

\* Q4/Q5: an admitted reader's manifest and artifacts stay intact.
ReaderSnapshotIntact ==
    rpc = "reading" =>
        /\ Present(rv)
        /\ mv[rv].att = ratt
        /\ \A a \in rrefs : art[a] = "present"

\* Q5: an admitted reader reads a committed manifest.
ReaderSeesCommittedSnapshot ==
    rpc = "reading" => ratt \in adopted

\* Q4: an uncertain publication is adopted or collected, never both.
NeverAdoptedAndCollected ==
    adopted \cap collected = {}

\* Liveness: an undisturbed lease holder that wrote its manifest commits.
LeaseHolderCommits ==
    \A p \in Pubs, a \in Atts :
        (pc[p] = "prepare" /\ patt[p] = a) ~> (a \in adopted \/ a \in disturbed)

\* Liveness: garbage artifacts are eventually deleted.
OrphansEventuallyCollected ==
    \A a \in Atts : Orphan(a) ~> (art[a] = "deleted")

=============================================================================
