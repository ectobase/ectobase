----------------------------- MODULE Delegation -----------------------------
(***************************************************************************)
(* M5: central delegates to a cell a range of epochs of each subject of a  *)
(* Machine, and the cell alone moves the Machine inside the range (the     *)
(* M5 plan, 2026-12-23, sections 3A, 4 and 10; the contracts note of the   *)
(* same day).                                                              *)
(*                                                                         *)
(* An ASSIGNMENT a (its index is its UID, never used twice) has a base     *)
(* epoch v_b at each backend b, and hands v_b+1..v_b+W to a cell. The cell *)
(* runs EXECUTIONS k = 1..W, one after the other, at v_b+k. Two backends   *)
(* hold one subject each and the durable truth about it:                   *)
(*   storage   a volume, with a counter of its own; never unfenced;        *)
(*   network   Unfence exists, and may land any time after a Fence was let *)
(*             go.                                                         *)
(* They fail independently: a call lands at each on its own.               *)
(*                                                                         *)
(* Messages. A request may land at any time after it was first sent, any   *)
(* number of times: so every *Land action is enabled by a history variable *)
(* (asked, fsent, rq, rmv, req) and not by what its sender believes now. A *)
(* request that lands without its answer reaching the sender is the same   *)
(* action with reply = FALSE. A backend, a controller or a link that is    *)
(* down is one that takes no step. Everything a backend knows is durable,  *)
(* so its restart is a stuttering step.                                    *)
(*                                                                         *)
(* ACCESS is what counts, not execution: B[b].holders are the executions   *)
(* whose access the backend granted and has not cut off. A higher epoch    *)
(* does not cut a lower one off (Ceph: only a Fence or a release does), so *)
(* a missing Fence shows as two holders.                                   *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, Sequences

CONSTANTS
    MaxA,        \* assignments ever issued
    W,           \* the length of a range
    Gaps,        \* {0}, or {0, 1}: epochs that a subject's counter skips, each its
                 \* own, so that they run apart
    Kinds,       \* subset of {"delegated", "plain"}: plain is an undelegated
                 \* Machine of today, whose grant central's own call holds
    Hosts,       \* the hosts of a cell, e.g. {1}
    Rules,       \* rules that this model found to be needed (README)
    FaultKinds,  \* subset of FaultSet
    Rogue,       \* cells that send any call at any epoch
    Mutation     \* "none", or one check dropped (README, mutations)

RuleSet == {"unfenceKeeps",      \* 10.11.1: Unfence lowers no watermark
            "fenceRecords",      \* 10.11.2: a full-range Fence or release leaves an
                                 \* ended record also where none was known
            "delegateNeedsFree", \* 10.11.3: Delegate is refused while a holder is not
                                 \* cut off, and at or below the active epoch
            "cellNeedsFree"}     \* 10.13.8: a cell's authorization is IN_USE while a
                                 \* lower epoch's holder is not cut off
\* volume: subjects come and go. The volume is added and removed while the
\* assignment is Active, and the subjects of an execution are recorded, frozen
\* and fenced in separate steps (10.12).
\* calm: a host is lost at most once before and once after the restore of a cell,
\* so that the range is not used up, and nobody revokes the assignment or
\* removes the volume (RestoredCellRecovers).
\* again: a removed volume comes back in the same assignment, with a range of its own:
\* once, or twice if central may be restored and there is one assignment only.
\* interface: with "volume". What comes and goes is not the volume but an interface, at the
\* network. All that is said of the volume below then holds for it.
FaultSet == {"centralDown", "restore", "lateWrite", "cellRestore", "volume", "calm", "again", "interface"}
MutationSet == {"none",
    "unfenceLowers", "neverRecorded", "fenceBelowEnd", "nextEpochIgnoresRange",
    "startBeforeAll", "replaceBeforeAll", "fenceOnlyAcked", "releaseNoWatermark",
    "releaseAnswersBlindly", "releaseIgnoresIdentity", "secondDelegate",
    "delayedDelegate", "delegateBesideHolder", "recordCollected", "notFoundIsDone",
    "noRecordAccepted", "cellIgnored", "rangeIgnored", "centralPastDelegation",
    "lateWriteUnconditional", "lateActivate", "localMoveBeforeAll", "machineEpochForVolume",
    "noFreeze", "grantBeforeRecord", "addAfterFreeze", "unrecordBeforeRelease",
    "addUnrecorded", "addAfterRevoking", "unrecordBeforeCentralRelease", "inUseIgnored",
    "fenceOwnGrants", "fenceBaseGrants", "fenceFirstRange", "answerOfFirstRange"}
ASSUME /\ Rules \subseteq RuleSet /\ FaultKinds \subseteq FaultSet /\ Gaps \in {{0}, {0, 1}}
       /\ Mutation \in MutationSet /\ Kinds \subseteq {"delegated", "plain"}
       /\ {"again", "interface"} \cap FaultKinds # {} => "volume" \in FaultKinds

Backends == {"storage", "network"}
Cells == {"c1", "c2"}
Ids == 1..MaxA
\* How often a volume can come back in one assignment.
Times == IF "again" \notin FaultKinds THEN 0 ELSE IF "restore" \in FaultKinds /\ MaxA = 1 THEN 2 ELSE 1
MaxEpoch == MaxA * (W + Cardinality(Gaps)) * (1 + Times)
Max(x, y) == IF x > y THEN x ELSE y
Mut(m) == Mutation = m
Rule(r) == /\ r \in Rules
           /\ ~(Mut("neverRecorded") /\ r \in {"unfenceKeeps", "fenceRecords"})
           /\ ~(Mut("delegateBesideHolder") /\ r = "delegateNeedsFree")
Volume == "volume" \in FaultKinds
Later == IF "interface" \in FaultKinds THEN "network" ELSE "storage"
First == IF Volume THEN Backends \ {Later} ELSE Backends  \* the subjects from the start

VARIABLES
    asg,       \* the assignments ever issued: [base, end (per backend), cell, kind, prev,
               \* again: the bases of the volume's later ranges]
    C,         \* central's etcd: [epoch, upTo (per backend), a, nth, phase, need, ack, fenced]
               \* need: the subjects recorded on assignment a, beside its phase; nth: which
               \* range the volume has there, 0 for that of a
    up,        \* central: 2 up, 0 down, 1 up again (it goes down once)
    snap,      \* the backup of central's etcd: [st, c]
    cw,        \* a central write "a is Active", admitted, not yet committed
    B,         \* per backend: [rec, st, wm, act, holders, rel]
    X,         \* per assignment, its cell's etcd: [e, h, need, nth, fl, f, fen, auth, run]
    lw,        \* a write of a cell's controller, admitted, not yet committed
    crest,     \* a cell's etcd was restored: 1 (calm: + the epoch it went back to), or 0
    \* history: what was sent or answered; never restored. A range is named as Ranges says.
    asked,     \* per backend: the ranges whose base grant is recorded: it may
               \* be created, and its Delegate sent, at any time from then on
    activated, \* the assignments that were ever Active (their cell knows them)
    fsent,     \* per backend: the up_to epochs of every Fence central sent
    rq,        \* the assignments whose revocation was ever requested
    rmv,       \* <<r, b>>: the base grants removed from a running Machine
    req,       \* per range: <<k, h, b>>: the authorizations it asked for
    acc,       \* per backend: the ranges it ever accepted
    dead       \* per backend: the ranges it answered as revoked

central == <<C, up, snap, cw>>
cellv == <<X, lw, crest>>
hist == <<asked, activated, fsent, rq, rmv, req, acc, dead>>
vars == <<asg, central, B, cellv, hist>>

Zero == [b \in Backends |-> 0]
None == [b \in Backends |-> {}]
C0 == [epoch |-> Zero, upTo |-> Zero, a |-> 0, nth |-> 0, phase |-> "none", need |-> {}, ack |-> {}, fenced |-> {}]
\* Of the current execution, k = e, on host h: need is the record of its
\* subjects, one object with e. fl: the freeze ("fencing begins"), as the list
\* of subjects the Fence is built from; f: the Fence object's enforcers, fixed;
\* fen: those that reported. {} is "not yet". A Fence may begin at any time, so
\* where the subjects are fixed (not Volume) it always has. nth: the range at which the
\* volume is recorded.
X0 == [e |-> 0, h |-> 0, need |-> First, nth |-> 0,
       fl |-> IF Volume THEN {} ELSE Backends, f |-> IF Volume THEN {} ELSE Backends,
       fen |-> {}, auth |-> {}, run |-> FALSE]
NoWrite == [k |-> "none", a |-> 0, e |-> 0, h |-> 0, b |-> "none", r |-> 0]

\* An assignment a has one range at each backend, and names it: a. A volume that was removed
\* and comes back has a second one, above all that its counter gave out as far as central
\* knows: MaxA + a, and then 2 * MaxA + a. It is the UID of the base grant.
Range(a, n) == n * MaxA + a
Of(r) == ((r - 1) % MaxA) + 1
Nth(r) == (r - 1) \div MaxA
RangeIds == 1..((1 + Times) * MaxA)

Init ==
    /\ asg = <<>> /\ C = C0 /\ up = 2 /\ snap = [st |-> "none", c |-> C0] /\ cw = 0
    /\ B = [b \in Backends |-> [rec |-> 0, st |-> "none", wm |-> 0, act |-> 0, holders |-> {}, rel |-> {}]]
    /\ X = [a \in Ids |-> X0] /\ lw = NoWrite /\ crest = 0
    /\ asked = None /\ activated = {} /\ fsent = None /\ rq = {} /\ rmv = {}
    /\ req = [r \in RangeIds |-> {}] /\ acc = None /\ dead = None

Issued == 1..Len(asg)
Delegated(r) == asg[Of(r)].kind = "delegated"
Base(r, b) == IF Nth(r) > 0 THEN asg[Of(r)].again[Nth(r)] ELSE asg[r].base[b]
End(r, b) == IF Nth(r) > 0 THEN asg[Of(r)].again[Nth(r)] + W ELSE asg[r].end[b]
\* The ranges that a was given at b, the last of them, and all of them.
Ranges(a, b) == {Range(a, n) : n \in 0..(IF b = Later THEN Len(asg[a].again) ELSE 0)}
Last(a, b) == Range(a, IF b = Later THEN Len(asg[a].again) ELSE 0)
\* The one that central knows C.a to have.
Now(b) == IF b = Later THEN Range(C.a, C.nth) ELSE C.a
AllRanges(b) == UNION {Ranges(a, b) : a \in Issued}
Active(b) == B[b].st = "active"
RecEnd(b) == End(B[b].rec, b)
Above(hs, u) == {x \in hs : x.epoch > u}

-----------------------------------------------------------------------------
(* Central's controllers. Each step is found from C alone, so a crash is    *)
(* no step at all, and the next leader goes on from C.                      *)

Next1(b) == IF Mut("nextEpochIgnoresRange") THEN C.epoch[b] + 1 ELSE Max(C.epoch[b], C.upTo[b]) + 1

\* The first assignment, or a replacement, in either cell: only after the
\* revocation of the previous one. g: epochs that each counter skipped (a
\* crash between the counter and the grant).
Issue(c, k, g) ==
    /\ up > 0 /\ Len(asg) < MaxA /\ (Len(asg) = 0 => c = "c1")  \* the cells are alike
    /\ \/ C.a = 0 \/ C.phase = "Revoked"
       \/ Mut("replaceBeforeAll") /\ C.phase = "Revoking" /\ C.fenced # {}
    /\ LET base == [b \in Backends |-> Next1(b) + g[b]]
           end == [b \in Backends |-> IF k = "delegated" THEN base[b] + W ELSE base[b]]
       IN /\ asg' = Append(asg, [base |-> base, end |-> end, cell |-> c, kind |-> k, prev |-> C.a, again |-> <<>>])
          /\ C' = [epoch |-> base, upTo |-> end, a |-> Len(asg) + 1, nth |-> 0, phase |-> "Preparing",
                   need |-> First, ack |-> {}, fenced |-> {}]
    /\ asked' = [b \in Backends |-> IF b \in First THEN asked[b] \cup {Len(asg) + 1} ELSE asked[b]]
    /\ UNCHANGED <<up, snap, cw, B, cellv, activated, fsent, rq, rmv, req, acc, dead>>

\* Preparing -> Active: every backend accepted. It may commit after its
\* writer was deposed (cw); it is conditional on what the writer read.
CanActivate == up > 0 /\ C.phase = "Preparing" /\ C.need \subseteq C.ack
Activate ==
    /\ CanActivate
    /\ C' = [C EXCEPT !.phase = "Active"] /\ activated' = activated \cup {C.a}
    /\ UNCHANGED <<asg, up, snap, cw, B, cellv, asked, fsent, rq, rmv, req, acc, dead>>
AdmitActivate ==
    /\ "lateWrite" \in FaultKinds /\ CanActivate /\ cw = 0
    /\ cw' = C.a
    /\ UNCHANGED <<asg, C, up, snap, B, cellv, hist>>
LateActivate ==
    /\ cw # 0 /\ cw' = 0
    /\ IF C.a = cw /\ (C.phase = "Preparing" \/ Mut("lateActivate"))
       THEN C' = [C EXCEPT !.phase = "Active"] /\ activated' = activated \cup {cw}
       ELSE UNCHANGED <<C, activated>>
    /\ UNCHANGED <<asg, up, snap, B, cellv, asked, fsent, rq, rmv, req, acc, dead>>

\* A volume is added to the running Machine. It is recorded on the assignment
\* before its base grant is created, by a CAS that a revocation, which is a
\* CAS on the same object, refuses from then on. addUnrecorded: the grant is
\* only created, by a write that may land at any later time, and the Fence and
\* Conclude go by the grants that are there.
AddVolume(b) ==
    /\ Volume /\ up > 0 /\ C.a # 0 /\ b \notin C.need /\ C.a \notin asked[b]
    /\ IF Mut("addUnrecorded") THEN C.phase # "Preparing" /\ UNCHANGED C
       ELSE /\ C.phase = "Active" \/ (Mut("addAfterRevoking") /\ C.phase # "Preparing")
            /\ C' = [C EXCEPT !.need = @ \cup {b}]
    /\ asked' = [asked EXCEPT ![b] = @ \cup {C.a}]
    /\ UNCHANGED <<asg, up, snap, cw, B, cellv, activated, fsent, rq, rmv, req, acc, dead>>

\* It is removed: its base grant is released (ReleaseLand), and only then does
\* it leave the record.
RemoveVolume(b) ==
    /\ Volume /\ "calm" \notin FaultKinds /\ up > 0 /\ C.phase = "Active" /\ b \in C.need \ First /\ <<Now(b), b>> \notin rmv
    /\ rmv' = rmv \cup {<<Now(b), b>>}
    /\ C' = IF Mut("unrecordBeforeCentralRelease") THEN [C EXCEPT !.need = @ \ {b}] ELSE C
    /\ UNCHANGED <<asg, up, snap, cw, B, cellv, asked, activated, fsent, rq, req, acc, dead>>

\* It comes back once it has left the record. Its counter goes on above the range before.
\* Not in the last of several assignments, as nothing comes after it that could show a fault.
\* A central that was restored may have forgotten that it came back. It knows nothing of the
\* range then, and can give out the same epochs again.
AddAgain(b) ==
    /\ b \notin First /\ up > 0 /\ C.phase = "Active" /\ Len(asg[C.a].again) < Times /\ (Len(asg) < MaxA \/ MaxA = 1) /\ b \notin C.need /\ <<Now(b), b>> \in rmv
    /\ asg' = [asg EXCEPT ![C.a].again = Append(@, Next1(b))]
    /\ C' = [C EXCEPT !.need = @ \cup {b}, !.nth = Len(asg[C.a].again) + 1, !.epoch[b] = Next1(b), !.upTo[b] = Next1(b) + W]
    /\ asked' = [asked EXCEPT ![b] = @ \cup {Range(C.a, Len(asg[C.a].again) + 1)}]
    /\ UNCHANGED <<up, snap, cw, B, cellv, activated, fsent, rq, rmv, req, acc, dead>>

\* The end of what C.a has recorded at b, up to which central fences.
\* fenceFirstRange: of the range that it began with.
UpTo(b) == End(IF Mut("fenceFirstRange") THEN C.a ELSE Now(b), b)
\* A move to another cell, a Lost cell whose exclusion is confirmed, a
\* deletion, an operator's order; also of a partial delegation.
StartRevoke ==
    /\ up > 0 /\ "calm" \notin FaultKinds /\ C.phase \in {"Preparing", "Active"}
    /\ C' = [C EXCEPT !.phase = "Revoking"]
    /\ rq' = rq \cup {C.a} /\ fsent' = [b \in Backends |-> fsent[b] \cup {UpTo(b)}]
    /\ UNCHANGED <<asg, up, snap, cw, B, cellv, asked, activated, rmv, req, acc, dead>>

\* The backend refused central's Fence and named the end of a delegation
\* central does not know (its etcd was restored): an operator's order fences
\* up to that end, and no epoch up to it is issued.
RaiseFence(b) ==
    /\ up > 0 /\ C.phase = "Revoking" /\ Active(b) /\ RecEnd(b) > UpTo(b)
    /\ RecEnd(b) \notin fsent[b] \/ C.upTo[b] < RecEnd(b)
    /\ C' = [C EXCEPT !.upTo[b] = Max(@, RecEnd(b))]
    /\ fsent' = [fsent EXCEPT ![b] = @ \cup {RecEnd(b)}]
    /\ UNCHANGED <<asg, up, snap, cw, B, cellv, asked, activated, rq, rmv, req, acc, dead>>

\* Revoking -> Revoked: every recorded subject.
Conclude ==
    /\ up > 0 /\ C.phase = "Revoking"
    /\ Mut("addUnrecorded") => \A b \in Backends : C.a \in asked[b] => b \in C.fenced
    /\ C.need \subseteq C.fenced \/ (Mut("fenceOnlyAcked") /\ C.ack \subseteq C.fenced)
    /\ C' = [C EXCEPT !.phase = "Revoked"]
    /\ UNCHANGED <<asg, up, snap, cw, B, cellv, hist>>

CentralDown == /\ "centralDown" \in FaultKinds /\ up = 2 /\ up' = 0
               /\ UNCHANGED <<asg, C, snap, cw, B, cellv, hist>>
CentralUp ==   /\ up = 0 /\ up' = 1
               /\ UNCHANGED <<asg, C, snap, cw, B, cellv, hist>>

\* A backup of any one state, and a restore of it at any later one.
Backup ==
    /\ "restore" \in FaultKinds /\ snap.st = "none"
    /\ snap' = [st |-> "taken", c |-> C]
    /\ UNCHANGED <<asg, C, up, cw, B, cellv, hist>>
\* snap.st = "restored" keeps how many assignments existed then, in c.a.
Restore ==
    /\ snap.st = "taken" /\ C # snap.c
    /\ C' = snap.c /\ cw' = 0
    /\ snap' = [st |-> "restored", c |-> [C0 EXCEPT !.a = Len(asg)]]
    /\ UNCHANGED <<asg, up, B, cellv, hist>>
\* a was issued by a central that has not been restored since.
Fresh(a) == snap.st # "restored" \/ a > snap.c.a

-----------------------------------------------------------------------------
(* The backends: central's calls (contracts note 1.2).                      *)

DelegateOK(b, a) ==
    /\ ~Active(b) \/ Mut("secondDelegate")
    /\ Base(a, b) > B[b].wm \/ Mut("delayedDelegate")
    /\ Rule("delegateNeedsFree") => (B[b].holders = {} /\ Base(a, b) > B[b].act)
DelegateLand(b, a, reply) ==  \* a: a range
    /\ a \in asked[b] /\ Delegated(a)
    /\ LET same == Active(b) /\ B[b].rec = a
       IN /\ same \/ DelegateOK(b, a)
          /\ B' = [B EXCEPT ![b].rec = a, ![b].st = "active"]
    /\ acc' = [acc EXCEPT ![b] = @ \cup {a}]
    /\ IF reply THEN up > 0 /\ C.a # 0 /\ Now(b) = a /\ C.phase \in {"Preparing", "Active"} /\ C' = [C EXCEPT !.ack = @ \cup {b}]
                ELSE UNCHANGED C
    /\ UNCHANGED <<asg, up, snap, cw, cellv, asked, activated, fsent, rq, rmv, req, dead>>

\* An undelegated Machine: central's own Publish, AuthorizeHost and Commit.
PublishLand(b, a, reply) ==
    /\ a \in asked[b] /\ ~Delegated(a)
    /\ ~Active(b) \/ Mut("centralPastDelegation")
    /\ LET n == Base(a, b)  me == [a |-> a, epoch |-> n, h |-> 1]
       IN /\ n > B[b].wm /\ n >= B[b].act
          /\ \A x \in B[b].holders : x.epoch = n => x = me
          /\ B' = [B EXCEPT ![b].act = n, ![b].holders = @ \cup {me}]
    /\ IF reply THEN up > 0 /\ C.a = a /\ C.phase \in {"Preparing", "Active"} /\ C' = [C EXCEPT !.ack = @ \cup {b}]
                ELSE UNCHANGED C
    /\ UNCHANGED <<asg, up, snap, cw, cellv, hist>>

\* The ranges that are wholly at or below u.
Within(b, u) == {a \in AllRanges(b) : End(a, b) <= u}
EndingAt(b, u) == {a \in asked[b] : Delegated(a) /\ End(a, b) = u}
\* The watermark, the ended delegation and the cut are one write.
EndedBy(b, u) ==
    LET r == B[b]
        record == r.st = "none" /\ Rule("fenceRecords") /\ EndingAt(b, u) # {}
    IN [r EXCEPT !.wm = Max(@, u), !.holders = Above(@, u),
                 !.st = IF r.st = "active" \/ record THEN "ended" ELSE @,
                 !.rec = IF record THEN CHOOSE a \in EndingAt(b, u) : TRUE ELSE @]

\* 10.11.5: NotFound is no answer while a later Delegate is accepted.
NotFound(b) == Mut("notFoundIsDone") /\ B[b].st = "none" /\ B[b].wm = 0 /\ B[b].act = 0

\* Central's Fence up to u. One that reaches the base of the active delegation
\* but not its end is refused (DELEGATED_RANGE_NOT_COVERED). One wholly below
\* the base answers as without a delegation, and leaves it alone (10.12.7).
FenceLand(b, u, reply) ==
    /\ u \in fsent[b] /\ asked[b] \cap Within(b, u) # {}
    /\ IF NotFound(b) THEN UNCHANGED B ELSE
       IF Active(b) /\ u < RecEnd(b) /\ ~Mut("fenceBelowEnd")
       THEN /\ u < Base(B[b].rec, b)
            /\ B' = [B EXCEPT ![b].wm = Max(@, u), ![b].holders = Above(@, u)]
       ELSE B' = [B EXCEPT ![b] = EndedBy(b, u)]
    /\ dead' = [dead EXCEPT ![b] = @ \cup Within(b, u)]
    /\ IF reply THEN up > 0 /\ C.phase = "Revoking" /\ u >= UpTo(b)
                     /\ C' = [C EXCEPT !.fenced = @ \cup {b}]
                ELSE UNCHANGED C
    /\ UNCHANGED <<asg, up, snap, cw, cellv, asked, activated, fsent, rq, rmv, req, acc>>

\* The release of a's base grant (Unpublish, Withdraw) instead of a Fence, or
\* of a removed volume.
\* It names the range a. Another delegation, active meanwhile, is left alone: the answer
\* is OK if a is below it, and over already; else it is refused
\* (DELEGATED_TO_ANOTHER), and central must Fence: an OK would let a's delayed
\* Delegate through once the other one ends (finding D3).
ReleaseLand(b, a, reply) ==
    /\ a \in asked[b] /\ Delegated(a) /\ (Of(a) \in rq \/ <<a, b>> \in rmv)
    /\ (Active(b) /\ B[b].rec # a /\ End(a, b) >= Base(B[b].rec, b)) =>
         (Mut("releaseAnswersBlindly") \/ Mut("releaseIgnoresIdentity"))
    /\ LET r == B[b]
       IN B' = [B EXCEPT ![b] =
            IF NotFound(b) THEN r ELSE
            IF Mut("releaseNoWatermark")
            THEN IF r.st = "active" /\ r.rec = a
                 THEN [r EXCEPT !.rec = 0, !.st = "none", !.holders = {}] ELSE r
            ELSE IF r.st = "active" /\ r.rec # a /\ ~Mut("releaseIgnoresIdentity") THEN r
            ELSE EndedBy(b, End(a, b))]
    /\ dead' = [dead EXCEPT ![b] = @ \cup {a}]
    \* The answer is for the base grant that has the range, never for its name.
    /\ IF reply THEN /\ up > 0 /\ C.a = Of(a) /\ (Now(b) = a \/ Mut("answerOfFirstRange"))
                     /\ \/ C.phase = "Revoking" /\ C' = [C EXCEPT !.fenced = @ \cup {b}]
                        \/ C.phase = "Active" /\ <<a, b>> \in rmv
                           /\ C' = [C EXCEPT !.need = @ \ {b}, !.ack = @ \ {b}]
                ELSE UNCHANGED C
    /\ UNCHANGED <<asg, up, snap, cw, cellv, asked, activated, fsent, rq, rmv, req, acc>>

\* A Fence was let go: some assignment is revoked everywhere. As the plan
\* first had it, only the watermark of a subject that was delegated stays.
UnfenceLand ==
    LET r == B["network"]
        keeps == (Rule("unfenceKeeps") \/ r.st # "none") /\ ~Mut("unfenceLowers")
    IN /\ \E a \in Issued : a \in dead["network"] /\ \A b \in Backends : \A q \in Ranges(a, b) : q \in asked[b] => q \in dead[b]
       /\ ~keeps /\ r.wm > 0
       /\ B' = [B EXCEPT !["network"].wm = 0]
       /\ UNCHANGED <<asg, central, cellv, hist>>

\* The network backend collects the record of a Machine that is gone (evpn
\* collects its FabricSubjects). 10.11.4 forbids it: this is a mutation.
Forget ==
    /\ Mut("recordCollected") /\ C.phase = "Revoked" /\ B["network"].st = "ended"
    /\ B' = [B EXCEPT !["network"] = [@ EXCEPT !.rec = 0, !.st = "none", !.wm = 0, !.act = 0]]
    /\ UNCHANGED <<asg, central, cellv, hist>>

-----------------------------------------------------------------------------
(* The backends: a cell's calls. The provider names the cell from its own   *)
(* connection; the backend checks it, and the epoch, against the record.    *)
(* (The contract checks the assignment's UID and the attachment's name as   *)
(* well, and refuses a cell's Fence at the end of the range: it refuses     *)
(* more than the model does.)                                               *)
CellMay(b, c, n) ==
    \/ /\ Active(b)
       /\ asg[Of(B[b].rec)].cell = c \/ Mut("cellIgnored")
       /\ (Base(B[b].rec, b) < n /\ n <= RecEnd(b)) \/ Mut("rangeIgnored")
    \/ Mut("noRecordAccepted") /\ B[b].st = "none"

CellFence(b, c, n) ==
    /\ CellMay(b, c, n)
    /\ B' = [B EXCEPT ![b].wm = Max(@, n), ![b].holders = Above(@, n)]
\* FENCED, STALE_EPOCH, CONFLICT and, with rule 10.13.8, IN_USE otherwise.
Grantable(b, x) ==
    /\ x.epoch > B[b].wm /\ x.epoch >= B[b].act /\ x.epoch \notin B[b].rel
    /\ \A y \in B[b].holders : y.epoch = x.epoch => y = x
    /\ Rule("cellNeedsFree") => \A y \in B[b].holders : y.epoch >= x.epoch
CellAuthorize(b, c, x) ==
    /\ CellMay(b, c, x.epoch) /\ Grantable(b, x)
    /\ B' = [B EXCEPT ![b].act = x.epoch, ![b].holders = @ \cup {x}]

-----------------------------------------------------------------------------
(* An honest cell, per assignment it was ever given. It never learns that a *)
(* was revoked: a cell partitioned from central in any state goes on.       *)
Knows(a) == /\ a \in Issued /\ Delegated(a) /\ asg[a].cell \notin Rogue
            /\ a \in activated \/ Mut("startBeforeAll")
Has(a, b) == Ranges(a, b) \cap acc[b]       \* the base grant copies it can see, also an old one
Granted(a) == {b \in Backends : Has(a, b) # {}}
\* The range at which the execution x of a records b.
At(a, x, b) == IF b = Later THEN Range(a, x.nth) ELSE a
\* The delegation of the range is over at this backend: ended, or another one is active. The
\* library takes DELEGATION_ENDED and DELEGATED_TO_ANOTHER for its release or
\* Fence as done (contracts 2.5; CellAnswers.tla). NOT_DELEGATED is no such answer.
Over(b, a) == B[b].st = "ended" \/ (Active(b) /\ B[b].rec # a)

\* Execution e, unbound. Its subjects are recorded by the write that raises
\* the epoch, as far as the cell knows them.
Execution(a, e) == IF ~Volume THEN {[X0 EXCEPT !.e = e]}
                   ELSE {[X0 EXCEPT !.e = e]} \cup
                        {[X0 EXCEPT !.e = e, !.need = First \cup Granted(a), !.nth = Nth(r)] : r \in UNION {Has(a, b) : b \in Backends \ First}}
Begin(a) ==  \* the first execution: nothing precedes it
    /\ Knows(a) /\ X[a].e = 0
    /\ \E x \in Execution(a, 1) : X' = [X EXCEPT ![a] = x]
    /\ UNCHANGED <<asg, central, B, lw, crest, hist>>

\* The execution's grants. Once a subject is recorded for execution e, and e
\* is bound to h, <<e, h, b>> is in req: from then on the grant's creation, its
\* binding and its authorization may land at any time, whatever became of e.
\* So each grant, the first ones too, is created late in every possible way.
Asks(a, x) == req' = [r \in RangeIds |-> IF Of(r) # a THEN req[r] ELSE
    req[r] \cup {<<x.e, x.h, b>> : b \in {y \in IF x.h = 0 THEN {} ELSE x.need : At(a, x, y) = r}}]

\* The cell scheduler reserves and binds.
Bound(x, h) == [x EXCEPT !.h = h, !.auth = {}, !.run = FALSE]
Bind(a, h) ==
    /\ Knows(a) /\ X[a].e > 0 /\ X[a].h = 0
    /\ X' = [X EXCEPT ![a] = Bound(@, h)] /\ Asks(a, X'[a])
    /\ UNCHANGED <<asg, central, B, lw, crest, asked, activated, fsent, rq, rmv, acc, dead>>

\* A subject is added to the record of the current execution: a CAS on the
\* object that also holds its epoch and the freeze.
\* fenceOwnGrants, fenceBaseGrants: there is no record, need is the grants that
\* exist, and a grant may be created while the controller sees no Fence.
ByGrants == Mut("fenceOwnGrants") \/ Mut("fenceBaseGrants")
MayRecord(a, b, r) ==
    /\ Volume /\ Knows(a) /\ X[a].e > 0 /\ b \notin X[a].need /\ r \in Has(a, b)
    /\ Base(r, b) + X[a].e \notin B[b].rel
    /\ \/ X[a].fl = {} \/ Mut("addAfterFreeze")
       \/ (Mut("noFreeze") \/ ByGrants) /\ X[a].f = {}
With(x, b, r) == [x EXCEPT !.need = @ \cup {b}, !.nth = Nth(r)]
Record(a, b) == \E r \in RangeIds :
    /\ MayRecord(a, b, r)
    /\ X' = [X EXCEPT ![a] = With(@, b, r)] /\ Asks(a, X'[a])
    /\ UNCHANGED <<asg, central, B, lw, crest, asked, activated, fsent, rq, rmv, acc, dead>>
\* The mutation: the grant first, its record after it.
GrantFirst(a, b) == \E r \in RangeIds :
    /\ Mut("grantBeforeRecord") /\ MayRecord(a, b, r) /\ X[a].h # 0
    /\ Asks(a, With(X[a], b, r))
    /\ UNCHANGED <<asg, central, B, cellv, asked, activated, fsent, rq, rmv, acc, dead>>

\* The volume leaves the running execution: its attachment is released at the
\* backend, for good, and then its subject leaves the record.
CellReleaseLand(b, a) ==
    /\ Volume /\ "calm" \notin FaultKinds /\ Knows(a) /\ X[a].e > 0 /\ b \in X[a].need \ First
    /\ LET n == Base(At(a, X[a], b), b) + X[a].e
       IN /\ CellMay(b, asg[a].cell, n)
          /\ B' = [B EXCEPT ![b].rel = @ \cup {n}, ![b].holders = {x \in @ : x.epoch # n}]
    /\ UNCHANGED <<asg, central, cellv, hist>>
Unrecord(a, b) ==
    /\ Volume /\ Knows(a) /\ X[a].e > 0 /\ b \in X[a].need \ First /\ X[a].fl = {}
    /\ Base(At(a, X[a], b), b) + X[a].e \in B[b].rel \/ Over(b, At(a, X[a], b)) \/ Mut("unrecordBeforeRelease")
    /\ X' = [X EXCEPT ![a].need = @ \ {b}, ![a].auth = @ \ {b}, ![a].nth = 0]
    /\ UNCHANGED <<asg, central, B, lw, crest, hist>>

AuthLand(b, r, eh, reply) ==
    /\ Of(r) \in Issued /\ <<eh[1], eh[2], b>> \in req[r]
    /\ CellAuthorize(b, asg[Of(r)].cell, [a |-> r, epoch |-> Base(r, b) + eh[1], h |-> eh[2]])
    /\ LET a == Of(r) IN
       IF reply THEN eh = <<X[a].e, X[a].h>> /\ At(a, X[a], b) = r /\ X' = [X EXCEPT ![a].auth = @ \cup {b}]
                ELSE UNCHANGED X
    /\ UNCHANGED <<asg, central, lw, crest, hist>>

\* The VM starts on the authorizations the computelet read, which may be
\* cut off by then: a start without access.
Start(a) ==
    /\ Knows(a) /\ X[a].e > 0 /\ ~X[a].run
    /\ X[a].need \subseteq X[a].auth \/ (Mut("startBeforeAll") /\ X[a].auth # {})
    /\ X' = [X EXCEPT ![a].run = TRUE]
    /\ UNCHANGED <<asg, central, B, lw, crest, hist>>

\* A host loss or a drain, at any time but at the last epoch of the range,
\* which has no successor. Fencing begins: a CAS that freezes the record.
\* noFreeze: the controller only reads what the Fence is to name.
BeginFencing(a) ==
    /\ Knows(a) /\ X[a].e \in 1..(W - 1) /\ X[a].fl = {}
    /\ X' = [X EXCEPT ![a].fl = X[a].need \cup (IF Mut("fenceBaseGrants") THEN Granted(a) ELSE {})]
    /\ UNCHANGED <<asg, central, B, lw, crest, hist>>
Freeze(a) ==
    /\ "calm" \in FaultKinds => X[a].e <= Max(1, crest - 1)
    /\ BeginFencing(a)
\* A grant of the bound execution that its backend refuses for good at this
\* epoch: the cell fences it (BindingChanged) and takes the next (10.13.8).
Unusable(a) ==
    /\ X[a].h # 0
    /\ \E b \in X[a].need : LET r == At(a, X[a], b)  n == Base(r, b) + X[a].e IN
         /\ ~Grantable(b, [a |-> r, epoch |-> n, h |-> X[a].h])
         /\ Mut("inUseIgnored") => \A y \in B[b].holders : y.epoch >= n  \* not for IN_USE
    /\ BeginFencing(a)
CreateFence(a) ==
    /\ Knows(a) /\ X[a].fl # {} /\ X[a].f = {}
    /\ X' = [X EXCEPT ![a].f = X[a].fl]
    /\ UNCHANGED <<asg, central, B, lw, crest, hist>>

\* An earlier one may still land for each range that the execution e recorded.
CellFenceLand(b, a, e, reply) == Knows(a) /\ \E r \in Ranges(a, b) :
    /\ e >= 1 /\ e <= X[a].e /\ e < W
    /\ IF e = X[a].e THEN b \in X[a].f /\ r = At(a, X[a], b) ELSE r = a \/ \E h \in Hosts : <<e, h, b>> \in req[r]
    /\ CellFence(b, asg[a].cell, (IF Mut("machineEpochForVolume") THEN Base(a, "network") ELSE Base(r, b)) + e)
    /\ IF reply THEN e = X[a].e /\ X' = [X EXCEPT ![a].fen = @ \cup {b}] ELSE UNCHANGED X
    /\ UNCHANGED <<asg, central, lw, crest, hist>>

\* The library takes "over" as done, whatever the other backend says.
CellFenceOver(b, a) ==
    /\ Knows(a) /\ X[a].e \in 1..(W - 1) /\ b \in X[a].f /\ Over(b, At(a, X[a], b))
    /\ X' = [X EXCEPT ![a].fen = @ \cup {b}]
    /\ UNCHANGED <<asg, central, B, lw, crest, hist>>

\* The Fence is Complete: status.execution.epoch rises.
\* ByGrants: the admission also reads the grants that exist by then.
CanMove(a) == /\ Knows(a) /\ X[a].e \in 1..(W - 1)
              /\ ByGrants => X[a].need \subseteq X[a].f
              /\ \/ X[a].f # {} /\ X[a].fen = X[a].f
                 \/ Mut("localMoveBeforeAll") /\ X[a].fen # {}
Move(a) ==
    /\ CanMove(a)
    /\ \E x \in Execution(a, X[a].e + 1) : X' = [X EXCEPT ![a] = x]
    /\ UNCHANGED <<asg, central, B, lw, crest, hist>>

\* A write of the leading controller or scheduler, admitted before it is
\* deposed; it commits at any later time, conditional on what it read.
Admit(a) ==
    /\ "lateWrite" \in FaultKinds /\ lw = NoWrite
    /\ \/ CanMove(a) /\ lw' = [NoWrite EXCEPT !.k = "move", !.a = a, !.e = X[a].e + 1]
       \/ /\ Knows(a) /\ X[a].e > 0 /\ X[a].h = 0
          /\ \E h \in Hosts : lw' = [NoWrite EXCEPT !.k = "bind", !.a = a, !.e = X[a].e, !.h = h]
       \/ \E b \in Backends, r \in RangeIds : MayRecord(a, b, r)
            /\ lw' = [NoWrite EXCEPT !.k = "add", !.a = a, !.e = X[a].e, !.b = b, !.r = r]
    /\ UNCHANGED <<asg, central, B, X, crest, hist>>
Commit ==
    /\ lw # NoWrite /\ lw' = NoWrite
    /\ LET a == lw.a  x == X[a]  any == Mut("lateWriteUnconditional")
       IN CASE lw.k = "move" ->
                 IF x.e = lw.e - 1 \/ any
                 THEN X' = [X EXCEPT ![a] = [X0 EXCEPT !.e = lw.e]] /\ UNCHANGED req
                 ELSE UNCHANGED <<X, req>>
            [] lw.k = "bind" ->
                 IF x.e = lw.e /\ (x.h = 0 \/ any)
                 THEN X' = [X EXCEPT ![a] = Bound(@, lw.h)] /\ Asks(a, X'[a])
                 ELSE UNCHANGED <<X, req>>
            [] lw.k = "add" ->
                 IF x.e = lw.e /\ (x.fl = {} \/ ByGrants) /\ (lw.b \notin x.need \/ At(a, x, lw.b) = lw.r)
                 THEN X' = [X EXCEPT ![a] = With(@, lw.b, lw.r)] /\ Asks(a, X'[a])
                 ELSE \* a grant is its own object: it appears whatever became of e
                      /\ UNCHANGED X
                      /\ req' = IF ~ByGrants THEN req ELSE [req EXCEPT ![lw.r] = @ \cup
                           {<<lw.e, y[2], lw.b>> : y \in {z \in req[a] : z[1] = lw.e}}]
    /\ UNCHANGED <<asg, central, B, crest, asked, activated, fsent, rq, rmv, acc, dead>>

\* The cell's etcd is restored, to any earlier epoch, unbound or bound.
CellRestore(a, e) ==
    /\ "cellRestore" \in FaultKinds /\ crest = 0 /\ Knows(a) /\ e \in 0..X[a].e
    /\ crest' = (IF "calm" \in FaultKinds THEN 1 + e ELSE 1) /\ lw' = NoWrite
    /\ \E h \in {0} \cup {y[2] : y \in {z \in req[a] : z[1] = e}} :
         X' = [X EXCEPT ![a] = [X0 EXCEPT !.e = e, !.h = h]]
    /\ UNCHANGED <<asg, central, B, hist>>

\* A faulty or hostile cell: any call, at any epoch, at any time. Its holders
\* count for its own delegation, or for none (0).
OwnRec(b, c) == IF B[b].rec # 0 /\ asg[Of(B[b].rec)].cell = c THEN B[b].rec ELSE 0
RogueCall(b, c, n) ==
    /\ c \in Rogue
    /\ \/ CellFence(b, c, n)
       \/ \E h \in Hosts : CellAuthorize(b, c, [a |-> OwnRec(b, c), epoch |-> n, h |-> h])
    /\ UNCHANGED <<asg, central, cellv, hist>>

-----------------------------------------------------------------------------
Next ==
    \/ \E c \in Cells, k \in Kinds, g \in [Backends -> Gaps] : Issue(c, k, g)
    \/ Activate \/ AdmitActivate \/ LateActivate \/ StartRevoke \/ Conclude
    \/ CentralDown \/ CentralUp \/ Backup \/ Restore \/ UnfenceLand \/ Forget \/ Commit
    \/ \E b \in Backends, r \in BOOLEAN, a \in Ids :
         \/ PublishLand(b, a, r)
         \/ \E e \in 1..W : CellFenceLand(b, a, e, r)
    \/ \E b \in Backends, r \in BOOLEAN, a \in RangeIds :
         \/ DelegateLand(b, a, r) \/ ReleaseLand(b, a, r)
         \/ \E e \in 1..W, h \in Hosts : AuthLand(b, a, <<e, h>>, r)
    \/ \E b \in Backends, r \in BOOLEAN, u \in 1..MaxEpoch : FenceLand(b, u, r)
    \/ \E b \in Backends : RaiseFence(b) \/ AddVolume(b) \/ AddAgain(b) \/ RemoveVolume(b)
    \/ \E b \in Backends, c \in Rogue, n \in 1..MaxEpoch : RogueCall(b, c, n)
    \/ \E a \in Ids :
         \/ Begin(a) \/ Start(a) \/ Freeze(a) \/ Unusable(a) \/ CreateFence(a) \/ Move(a) \/ Admit(a)
         \/ \E h \in Hosts : Bind(a, h)
         \/ \E e \in 0..W : CellRestore(a, e)
         \/ \E b \in Backends : \/ Record(a, b) \/ GrantFirst(a, b)
                                \/ CellReleaseLand(b, a) \/ Unrecord(a, b) \/ CellFenceOver(b, a)

Spec == Init /\ [][Next]_vars

\* The cells and the backends work; nothing is asked of central.
CellFairness ==
    \A a \in Ids :
        /\ WF_vars(Begin(a)) /\ WF_vars(Start(a)) /\ WF_vars(Move(a))
        /\ WF_vars(\E h \in Hosts : Bind(a, h)) /\ WF_vars(CreateFence(a))
        /\ WF_vars(Unusable(a))
        /\ \A b \in Backends :
             /\ WF_vars(Record(a, b))
             /\ WF_vars(\E eh \in (1..W) \X Hosts, r \in RangeIds : Of(r) = a /\ AuthLand(b, r, eh, TRUE))
             /\ WF_vars(\E e \in 1..W : CellFenceLand(b, a, e, TRUE))
\* Central comes back, and goes on with what it finds.
CentralFairness ==
    /\ WF_vars(CentralUp) /\ WF_vars(Conclude)
    /\ \A b \in Backends : WF_vars(RaiseFence(b)) /\ WF_vars(\E u \in fsent[b] : FenceLand(b, u, TRUE))
CellFairSpec == Spec /\ CellFairness
CentralFairSpec == Spec /\ CentralFairness

-----------------------------------------------------------------------------
(* Safety.                                                                  *)

\* At most one holder has effective access to a subject.
OneHolder == \A b \in Backends : Cardinality(B[b].holders) <= 1

\* Whatever its cells do, a subject's holders are all of one assignment.
OneOwner == \A b \in Backends : \A x, y \in B[b].holders : Of(x.a) = Of(y.a)

\* A cell has access only under the active delegation, inside its range.
HolderIsDelegate ==
    \A b \in Backends : \A x \in B[b].holders :
        \/ x.a # 0 /\ ~Delegated(x.a)
        \/ /\ Active(b) /\ B[b].rec = x.a
           /\ Base(x.a, b) < x.epoch /\ x.epoch <= End(x.a, b)

\* What a backend answered as revoked, by a Fence or by a release, has no
\* access there, and is never active there again.
RevokedNoAccess ==
    \A b \in Backends : \A a \in dead[b] :
        /\ \A x \in B[b].holders : x.a # a
        /\ ~(Active(b) /\ B[b].rec = a)

\* No execution starts before every backend accepted the delegation.
StartNeedsAll ==
    \A a \in Issued : X[a].run => \A b \in X[a].need : At(a, X[a], b) \in acc[b]

\* No replacement is issued before every backend that has, or may get, a base
\* grant of its predecessor revoked it. (Fresh: a restored central may add a
\* subject to an assignment whose replacement it forgot.)
ReplacementAfterRevocation ==
    \A a \in Issued : \A b \in Backends :
        (asg[a].prev # 0 /\ Fresh(a)) => \A r \in Ranges(asg[a].prev, b) : r \in asked[b] => r \in dead[b]
\* No assignment is Active while a backend that accepted it serves another one.
ActiveAlone ==
    (C.phase = "Active" /\ Delegated(C.a) /\ Fresh(C.a)) =>
        \A b \in C.ack : (Active(b) => B[b].rec = Now(b)) /\ \A x \in B[b].holders : x.a = Now(b)

Disjoint(a, d, b) == End(a, b) < Base(d, b) \/ End(d, b) < Base(a, b)
\* Central never issues an epoch of a range it handed out.
IssuedDisjoint == \A b \in Backends : \A a, d \in AllRanges(b) : a # d => Disjoint(a, d, b)
\* The same, as the backends keep it whatever central forgot: no epoch of a
\* subject is ever delegated twice.
AcceptedDisjoint == \A b \in Backends : \A a, d \in acc[b] : a # d => Disjoint(a, d, b)

\* Revoking never goes back (a restore of central's etcd aside: there
\* RevokedNoAccess holds instead).
RevokingNeverReopens ==
    [][(C.phase \in {"Revoking", "Revoked"} /\ C'.a = C.a /\ snap'.st = snap.st)
         => C'.phase \in {"Revoking", "Revoked"}]_vars

\* In the cell, status.execution.epoch only rises, by one, and only once every
\* subject execution e may ever ask for is fenced or released; a bound
\* execution keeps its host.
CellEpochRises ==
    [][crest' = crest => \A a \in Ids :
         /\ X'[a].e \in {X[a].e, X[a].e + 1}
         /\ (X'[a].e # X[a].e /\ X[a].e > 0) =>
              \A b \in Backends : \A r \in Ranges(a, b) : (\E h \in Hosts : <<X[a].e, h, b>> \in req[r])
                  => (B[b].wm >= Base(r, b) + X[a].e \/ Base(r, b) + X[a].e \in B[b].rel)
         /\ (X'[a].e = X[a].e /\ X[a].h # 0) => X'[a].h = X[a].h]_vars

\* What a past execution may still ask for is fenced or released, whenever its
\* grants were created: the record missed nothing (10.12.6). Not after a restore
\* of the cell, which forgets: there 10.13.8 holds.
PastIsFenced ==
    \A a \in {r \in RangeIds : Of(r) \in Issued} : \A r \in req[a] : r[1] < X[Of(a)].e =>
        LET n == Base(a, r[3]) + r[1] IN B[r[3]].wm >= n \/ n \in B[r[3]].rel

(* Liveness.                                                                *)
\* Without any step of central: a local recovery completes.
LocalRecoveryCompletes ==
    \A a \in Ids : (X[a].e = 1 /\ X[a].fen # {}) ~> ((X[a].e = 2 /\ X[a].run) \/ a \in rq)
\* A cell that forgot part of its state in a restore gets out again, by itself:
\* an execution runs with every granted subject recorded and in effect.
InEffect(a) ==
    /\ X[a].run /\ X[a].need = Granted(a)
    /\ \A b \in X[a].need : LET r == At(a, X[a], b) IN
         r = Last(a, b) /\ [a |-> r, epoch |-> Base(r, b) + X[a].e, h |-> X[a].h] \in B[b].holders
RestoredCellRecovers ==
    \A a \in Ids : (crest # 0 /\ X[a].e > 0) ~> InEffect(a)
\* A revocation, partial or interrupted, completes.
RevocationCompletes == (C.phase = "Revoking") ~> (C.phase # "Revoking")

(* Reachability: each is false in the model, and its trace is the proof     *)
(* that the model gets there.                                               *)
NeverMovedWithoutCentral ==
    ~(up = 0 /\ \E a \in Issued : X[a].e = 2 /\ X[a].run /\ C.a = a /\ C.phase = "Active")
NeverCrashedHalfRevoked ==  \* and from there RevocationCompletes
    ~(up = 0 /\ C.phase = "Revoking" /\ (\A b \in Backends : C.a \in acc[b])
        /\ (\E b \in Backends : C.a \in dead[b]) /\ (\E b \in Backends : C.a \notin dead[b]))
NeverReplacementRuns ==
    ~(\E a, d \in Issued : asg[d].prev = a /\ asg[a].cell # asg[d].cell /\ X[a].run /\ X[d].run
        /\ \A b \in Backends : \E x \in B[b].holders : x.a = d)
NeverRecoveredFromRestore ==
    ~(snap.st = "restored" /\ C.phase = "Active" /\ C.a > snap.c.a
        /\ \E a \in Issued : a <= snap.c.a /\ asg[C.a].prev # a
             /\ \A b \in Backends : a \in acc[b] /\ End(a, b) < Base(C.a, b))
NeverMovedWithVolume ==
    ~(\E a \in Issued : X[a].e = 2 /\ X[a].run /\ X[a].auth = Backends /\ <<1, 1, Later>> \in req[a])
NeverMovedWithSecondRange ==
    ~(\E a \in Issued : X[a].e = 2 /\ X[a].run /\ X[a].nth = 1 /\ X[a].auth = Backends
        /\ <<1, 1, Later>> \in req[a] /\ <<1, 1, Later>> \in req[MaxA + a])

NeverSameRangeAgain ==  \* central forgot the range, and the backend has it on record
    ~(\E a \in Issued : Len(asg[a].again) = 2 /\ asg[a].again[1] = asg[a].again[2] /\ Range(a, 1) \in acc[Later] /\ Range(a, 2) \in asked[Later])

=============================================================================
