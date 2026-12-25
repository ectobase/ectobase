---------------------------- MODULE CellAnswers ----------------------------
(***************************************************************************)
(* What a backend answers to a cell's Unpublish, Withdraw or Fence, and    *)
(* which refusals the cell's library may take as "done" (contracts note    *)
(* 1.2 and 2.5, M5 plan 10.14). One subject at one backend, and a chain of *)
(* delegations of it. Each may be of the same assignment as the one before *)
(* (a volume removed and added again) or of another, in another cell, and  *)
(* may start again at the same base (a restored central). One may be       *)
(* prepared beside the active one, for a live move to another cell.        *)
(*                                                                         *)
(* The cells are not modelled but bounded from above: any cell may call    *)
(* for any epoch of any delegation that was ever accepted, at any time.    *)
(* That covers one that returns after its Machine moved, one restored from *)
(* any backup, and any late call. Central's calls land in any order too.   *)
(*                                                                         *)
(* Collects: the backend drops the record of a subject whose Machine is    *)
(* gone, as networks do. A Machine that is gone never comes back.          *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS N, W,   \* delegations; the length of a range
          Done,   \* the refusals that the library takes as done
          Early,  \* a cell may call before its delegation was accepted (against 10.14.14)
          Prepares, \* delegations may be prepared beside an active one
          Collects, \* the Machine may go, and its record then
          Mutation
ASSUME /\ {Early, Prepares, Collects} \subseteq BOOLEAN
       /\ Mutation \in {"none", "releaseEndsNewerRange", "oldRangeIsStale",
                        "neverAsks", "asksWithoutRecordOnly", "dropsActive", "dropsPrepared", "dropsWhileAsked", "endedGoesFirst"}
Mut(x) == Mutation = x

Ds == 1..N
Ks == 1..W
VARIABLES asg, base,   \* per delegation: its assignment, its base epoch
          from,        \* per delegation: the assignment it is to take over from, 0 if it is active at once
          B,           \* the backend's record: [is, st, rec, wm, act, hold, tomb, pst, prep, tgt]
          acc,         \* the delegations it ever accepted
          last,        \* central's last call: <<verb, d>>
          done,        \* one call a cell took as done, any one: <<verb, d, k>>
          gone,        \* the Machine is gone
          asked,       \* the Delegate for which central said that the Machine exists, and which goes on now
          dropped      \* the record was dropped
fixed == <<asg, base, from>>
vars == <<fixed, B, acc, last, done, gone, asked, dropped>>

Max(x, y) == IF x > y THEN x ELSE y
End(d) == base[d] + W
Epoch(d, k) == base[d] + k
Active == B.st = "active"
Prepared == B.pst = "prepared"
\* st and rec: the delegation on record, active or ended; pst and prep: the one
\* beside it, prepared or ended. tgt: the targets under a prepared one, which can't
\* write and are over with it.
NoRecord == [is |-> FALSE, st |-> "none", rec |-> 0, wm |-> 0, act |-> 0, hold |-> {}, tomb |-> {},
             pst |-> "none", prep |-> 0, tgt |-> {}]

Init ==
    /\ asg \in {f \in [Ds -> Ds] : f[1] = 1 /\ \A d \in Ds \ {1} : f[d] \in {f[d - 1], f[d - 1] + 1}}
    /\ base \in {f \in [Ds -> 1..(N * (W + 1))] :
                   f[1] = 1 /\ \A d \in Ds \ {1} : f[d] \in {f[d - 1], f[d - 1] + W + 1}}
    /\ from \in {f \in [Ds -> 0..N] : \A d \in Ds : f[d] = 0 \/ (Prepares /\ f[d] < asg[d] /\ base[d] > 1)}
    /\ B = NoRecord
    /\ acc = {} /\ last = <<"none", 0>> /\ done = <<>>
    /\ gone = FALSE /\ asked = 0 /\ dropped = FALSE

-----------------------------------------------------------------------------
Above(u) == {x \in B.hold : Epoch(x[1], x[2]) > u}

\* Central's Delegate. A repeated one changes nothing and is left out.
Fits(d) ==
    /\ ~Prepared /\ base[d] > B.wm /\ base[d] > B.act
    /\ B.rec # 0 => base[d] > End(B.rec)
    /\ B.prep # 0 => base[d] > End(B.prep)
    /\ IF from[d] = 0 THEN ~Active /\ B.hold = {} ELSE Active /\ asg[B.rec] = from[d]
Delegate(d) ==
    /\ B' = IF from[d] = 0 THEN [B EXCEPT !.is = TRUE, !.st = "active", !.rec = d]
            ELSE [B EXCEPT !.pst = "prepared", !.prep = d, !.tgt = {}]
    /\ acc' = acc \cup {d} /\ last' = <<"delegate", d>>
\* Before it takes a new delegation, a backend that collects asks central whether
\* the Machine exists. The answer takes its time: the record, and the Machine, may
\* change until the call goes on (Resume). One such call at a time is modelled.
Needs == Collects /\ ~Mut("neverAsks") /\ (Mut("asksWithoutRecordOnly") => ~B.is)
DelegateNow(d) ==
    /\ Fits(d) /\ ~Needs /\ Delegate(d) /\ UNCHANGED <<fixed, done, gone, asked, dropped>>
Ask(d) ==
    /\ Fits(d) /\ Needs /\ ~gone /\ asked = 0
    /\ asked' = d /\ UNCHANGED <<fixed, B, acc, last, done, gone, dropped>>
Resume(d) ==
    /\ asked = d /\ asked' = 0
    /\ IF Fits(d) THEN Delegate(d) ELSE UNCHANGED <<B, acc, last>>
    /\ UNCHANGED <<fixed, done, gone, dropped>>

\* The end of the range of d up to u, of whatever is on record: a release fences too.
Ended(d, u) ==
    LET newer == B.rec = 0 \/ End(d) > End(B.rec)
        out == Prepared /\ u >= base[B.prep]
    IN [B EXCEPT !.is = TRUE, !.st = "ended", !.rec = IF newer THEN d ELSE @, !.wm = Max(@, u), !.hold = Above(u),
                 !.tgt = IF out THEN {} ELSE @, !.pst = IF out THEN "ended" ELSE @]
\* The release of d's base grant. A newer range than the released one stands,
\* of whatever assignment. releaseEndsNewerRange: the wording before it, which
\* looked at the assignment first. One that was only prepared ends alone, also if the
\* backend never heard of it.
Release(d) ==
    /\ LET r == B.rec
           p == B.prep
       IN
       IF p # 0 /\ asg[p] = asg[d] /\ End(p) >= End(d) THEN B' = [B EXCEPT !.pst = "ended", !.tgt = {}]
       ELSE IF ~Active THEN B' = Ended(d, End(d))
       ELSE IF base[r] > End(d) /\ ~(Mut("releaseEndsNewerRange") /\ asg[r] = asg[d]) THEN UNCHANGED B
       ELSE IF asg[r] = asg[d] THEN B' = Ended(r, Max(End(d), End(r)))
       ELSE IF p # 0 /\ End(d) > End(r) /\ (End(d) < base[p] \/ (~Prepared /\ End(d) <= End(p))) THEN UNCHANGED B
       ELSE /\ End(d) > End(r) /\ ~Prepared   \* else DELEGATED_TO_ANOTHER
            /\ B' = [B EXCEPT !.pst = "ended", !.prep = d, !.tgt = {}]
    /\ last' = <<"release", d>>
    /\ UNCHANGED <<fixed, acc, done, gone, asked, dropped>>
\* The Fence of d's whole range, or up to the start of d, which is prepared: central
\* decides by it who has the Machine.
FenceUpTo(d, e, u) ==
    /\ IF Active /\ u < End(B.rec)
       THEN u < base[B.rec] /\ B' = [B EXCEPT !.wm = Max(@, u), !.hold = Above(u)]
       ELSE B' = Ended(e, u)
    /\ last' = <<"fence", d>>
    /\ UNCHANGED <<fixed, acc, done, gone, asked, dropped>>
Fence(d) == FenceUpTo(d, d, End(d))
Decide(d) == \E e \in Ds : from[d] # 0 /\ asg[e] = from[d] /\ End(e) < base[d] /\ FenceUpTo(d, e, base[d])
\* A call of central's that names no delegation, the Fence of an old epoch for example:
\* a record without one.
Touch == ~B.is /\ Collects /\ B' = [B EXCEPT !.is = TRUE] /\ UNCHANGED <<fixed, acc, last, done, gone, asked, dropped>>

\* Core keeps a Machine until its delegations are over. The backend does not count on it.
MachineGone == Collects /\ ~gone /\ gone' = TRUE /\ UNCHANGED <<fixed, B, acc, last, done, asked, dropped>>
Collect ==
    /\ gone /\ B.is
    /\ (~Active /\ B.hold = {}) \/ Mut("dropsActive")
    /\ (~Prepared /\ B.tgt = {}) \/ Mut("dropsPrepared")
    /\ asked = 0 \/ Mut("dropsWhileAsked")
    /\ B' = NoRecord /\ dropped' = TRUE
    /\ UNCHANGED <<fixed, acc, last, done, gone, asked>>

\* The answer to a cell's call for epoch k of delegation d.
Answer(verb, d, k) ==
    \* The active one goes first: an assignment whose prepared range ended may get a
    \* new one later, active at once (a volume removed and added again).
    LET beside == B.prep # 0 /\ asg[B.prep] = asg[d] /\ (~(Active /\ asg[B.rec] = asg[d]) \/ Mut("endedGoesFirst"))
        r == IF beside THEN B.prep ELSE B.rec
    IN
    IF B.st = "none"   \* then there is none beside it either
    THEN IF gone /\ ~Mut("neverAsks") /\ (Mut("asksWithoutRecordOnly") => ~B.is) THEN "DELEGATION_ENDED" ELSE "NOT_DELEGATED"
    ELSE IF verb = "release" /\ ((B.st = "ended" /\ B.rec = d) \/ (B.pst = "ended" /\ B.prep = d)) THEN "OK"
    ELSE IF beside /\ B.pst = "ended" THEN "DELEGATION_ENDED"
    ELSE IF ~beside /\ B.st = "ended" THEN "DELEGATION_ENDED"
    ELSE IF ~beside /\ asg[B.rec] # asg[d] THEN "DELEGATED_TO_ANOTHER"
    ELSE IF beside /\ verb = "fence" THEN "DELEGATED_TO_ANOTHER"
    \* An older range of its own assignment: over, nothing to write (10.14.13).
    ELSE IF Epoch(d, k) <= base[r] THEN IF Mut("oldRangeIsStale") THEN "STALE_EPOCH" ELSE "OK"
    ELSE IF Epoch(d, k) > End(r) \/ (verb = "fence" /\ Epoch(d, k) = End(r)) THEN "DELEGATED_RANGE_EXCEEDED"
    ELSE IF r # d THEN "InvalidArgument"
    ELSE "OK"

MayCall(d) == d \in acc \/ Early
Free(d, k) == <<d, k>> \notin B.tomb /\ Epoch(d, k) > B.wm /\ Epoch(d, k) >= B.act
\* Under a prepared delegation the first active holder makes it the active one, once
\* the other cell holds nothing.
Take(d, k) == [B EXCEPT !.act = Epoch(d, k), !.hold = @ \cup {<<d, k>>}, !.st = "active", !.rec = d,
                        !.pst = IF B.prep = d THEN "none" ELSE @, !.prep = IF B.prep = d THEN 0 ELSE @,
                        !.tgt = IF B.prep = d THEN {} ELSE @]
Publish(d, k) ==
    /\ MayCall(d) /\ Free(d, k)
    /\ \/ Active /\ B.rec = d /\ (\A x \in B.hold : Epoch(x[1], x[2]) >= Epoch(d, k)) /\ B' = Take(d, k)
       \/ Prepared /\ B.prep = d /\ B.hold = {} /\ B.tgt \subseteq {<<d, k>>} /\ B' = Take(d, k)   \* Commit, or Promote
       \/ Prepared /\ B.prep = d /\ B.tgt = {} /\ B' = [B EXCEPT !.tgt = {<<d, k>>}]                \* a target
    /\ UNCHANGED <<fixed, acc, last, done, gone, asked, dropped>>
Verbs(k) == IF k < W THEN {"release", "fence"} ELSE {"release"}  \* no Fence at the end
\* A cell fences only while it is responsible for the Machine: not under a delegation
\* that is only prepared.
Sends(verb, d) == verb = "release" \/ ~(Prepared /\ B.prep = d)
Call(verb, d, k) ==
    /\ MayCall(d) /\ Sends(verb, d)
    /\ LET a == Answer(verb, d, k)
           own == B.prep = d \/ (Active /\ B.rec = d)   \* also under one that was prepared and ended
       IN /\ a = "OK" \/ a \in Done
          /\ B' = IF a # "OK" \/ ~own THEN B
                  ELSE IF verb = "release"
                  THEN [B EXCEPT !.hold = @ \ {<<d, k>>}, !.tgt = @ \ {<<d, k>>}, !.tomb = @ \cup {<<d, k>>}]
                  ELSE [B EXCEPT !.wm = Max(@, Epoch(d, k)), !.hold = Above(Epoch(d, k))]
          /\ done' \in {done} \cup (IF done = <<>> THEN {<<verb, d, k>>} ELSE {})
    /\ UNCHANGED <<fixed, acc, last, gone, asked, dropped>>

Next == \/ \E d \in Ds : \/ DelegateNow(d) \/ Ask(d) \/ Resume(d) \/ Release(d) \/ Fence(d) \/ Decide(d)
                         \/ \E k \in Ks : Publish(d, k) \/ \E v \in Verbs(k) : Call(v, d, k)
        \/ Touch \/ MachineGone \/ Collect
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* What a cell takes as done is excluded, for good: a released epoch, and
\* every epoch up to a fenced one. A target whose delegation ended never writes.
DoneIsExcluded ==
    done # <<>> => \A h \in B.hold \cup (IF Prepared THEN B.tgt ELSE {}) :
        ~(h[1] = done[2] /\ IF done[1] = "release" THEN h[2] = done[3] ELSE h[2] <= done[3])
\* Every cell gets an answer that ends its call, whatever it still holds.
AnswerEndsIt ==
    \A d \in acc : \A k \in Ks : \A v \in Verbs(k) : Answer(v, d, k) \in Done \cup {"OK"}
\* A cell whose delegation was accepted is never told NOT_DELEGATED.
KnownIsKnown ==
    \A d \in acc : \A k \in Ks : \A v \in Verbs(k) : Answer(v, d, k) # "NOT_DELEGATED"
OneHolder == Cardinality(B.hold) <= 1
\* Once the record was dropped, nothing holds the subject and nobody may again.
DroppedIsOver == dropped => ~Active /\ ~Prepared /\ B.hold = {} /\ B.tgt = {}
\* It is dropped only once every delegation on it is over and nothing is held under it.
DropsOnlyWhatIsOver ==
    [][(~dropped /\ dropped') => ~Active /\ ~Prepared /\ B.hold = {} /\ B.tgt = {}]_vars
\* A delegation ends by its own release or a Fence that reaches its end, or as the one
\* prepared beside it takes over. (Or by the release of a range that overlaps it, of the
\* same assignment.)
NewerRangeStands ==
    [][(Active /\ ~(B'.st = "active" /\ B'.rec = B.rec)) =>
         \/ last'[1] = "fence" /\ (End(last'[2]) >= End(B.rec) \/ base[last'[2]] >= End(B.rec))
         \/ last'[1] = "release" /\ asg[last'[2]] = asg[B.rec] /\ base[B.rec] <= End(last'[2])
         \/ B'.st = "active" /\ Prepared /\ B'.rec = B.prep]_vars
=============================================================================
