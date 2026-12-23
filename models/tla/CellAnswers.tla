---------------------------- MODULE CellAnswers ----------------------------
(***************************************************************************)
(* What a backend answers to a cell's Unpublish, Withdraw or Fence, and    *)
(* which refusals the cell's library may take as "done" (contracts note    *)
(* 1.2 and 2.5, M5 plan 10.14). One subject at one backend, and a chain of *)
(* delegations of it. Each may be of the same assignment as the one before *)
(* (a volume removed and added again) or of another, in another cell, and  *)
(* may start again at the same base (a restored central).                  *)
(*                                                                         *)
(* The cells are not modelled but bounded from above: any cell may call    *)
(* for any epoch of any delegation that was ever accepted, at any time.    *)
(* That covers one that returns after its Machine moved, one restored from *)
(* any backup, and any late call. Central's calls land in any order too.   *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS N, W,   \* delegations; the length of a range
          Done,   \* the refusals that the library takes as done
          Early,  \* a cell may call before its delegation was accepted (against 10.14.14)
          Mutation
ASSUME Early \in BOOLEAN /\ Mutation \in {"none", "releaseEndsNewerRange", "oldRangeIsStale"}

Ds == 1..N
Ks == 1..W
VARIABLES asg, base,   \* per delegation: its assignment, its base epoch
          B,           \* the backend: [st, rec, wm, act, hold, tomb]
          acc,         \* the delegations it ever accepted
          last,        \* central's last call: <<verb, d>>
          done         \* one call a cell took as done, any one: <<verb, d, k>>
vars == <<asg, base, B, acc, last, done>>

Max(x, y) == IF x > y THEN x ELSE y
End(d) == base[d] + W
Epoch(d, k) == base[d] + k
Active == B.st = "active"

Init ==
    /\ asg \in {f \in [Ds -> Ds] : f[1] = 1 /\ \A d \in Ds \ {1} : f[d] \in {f[d - 1], f[d - 1] + 1}}
    /\ base \in {f \in [Ds -> 1..(N * (W + 1))] :
                   f[1] = 1 /\ \A d \in Ds \ {1} : f[d] \in {f[d - 1], f[d - 1] + W + 1}}
    /\ B = [st |-> "none", rec |-> 0, wm |-> 0, act |-> 0, hold |-> {}, tomb |-> {}]
    /\ acc = {} /\ last = <<"none", 0>> /\ done = <<>>

-----------------------------------------------------------------------------
Above(u) == {x \in B.hold : Epoch(x[1], x[2]) > u}
Ended(d, u) == [B EXCEPT !.st = "ended", !.rec = d, !.wm = Max(@, u), !.hold = Above(u)]

Delegate(d) ==
    /\ ~Active /\ base[d] > B.wm /\ base[d] > B.act /\ B.hold = {}
    /\ B' = [B EXCEPT !.st = "active", !.rec = d] /\ acc' = acc \cup {d}
    /\ last' = <<"delegate", d>>
    /\ UNCHANGED <<asg, base, done>>
\* The release of d's base grant. A newer range than the released one stands,
\* of whatever assignment. releaseEndsNewerRange: the wording before it, which
\* looked at the assignment first.
Release(d) ==
    /\ LET r == B.rec IN
       IF ~Active THEN B' = Ended(IF B.st = "ended" /\ End(r) > End(d) THEN r ELSE d, End(d))
       ELSE IF base[r] > End(d) /\ ~(Mutation = "releaseEndsNewerRange" /\ asg[r] = asg[d]) THEN UNCHANGED B
       ELSE asg[r] = asg[d] /\ B' = Ended(r, End(r))
    /\ last' = <<"release", d>>
    /\ UNCHANGED <<asg, base, acc, done>>
Fence(d) ==
    /\ IF Active /\ End(d) < End(B.rec)
       THEN End(d) < base[B.rec] /\ B' = [B EXCEPT !.wm = Max(@, End(d)), !.hold = Above(End(d))]
       ELSE B' = Ended(IF Active THEN B.rec ELSE d, End(d))
    /\ last' = <<"fence", d>>
    /\ UNCHANGED <<asg, base, acc, done>>

\* The answer to a cell's call for epoch k of delegation d.
Answer(verb, d, k) ==
    IF B.st = "none" THEN "NOT_DELEGATED"
    ELSE IF B.st = "ended" THEN IF verb = "release" /\ B.rec = d THEN "OK" ELSE "DELEGATION_ENDED"
    ELSE IF asg[B.rec] # asg[d] THEN "DELEGATED_TO_ANOTHER"
    \* An older range of its own assignment: over, nothing to write (10.14.13).
    ELSE IF Epoch(d, k) <= base[B.rec] THEN IF Mutation = "oldRangeIsStale" THEN "STALE_EPOCH" ELSE "OK"
    ELSE IF Epoch(d, k) > End(B.rec) \/ (verb = "fence" /\ Epoch(d, k) = End(B.rec)) THEN "DELEGATED_RANGE_EXCEEDED"
    ELSE IF B.rec # d THEN "InvalidArgument"
    ELSE "OK"

MayCall(d) == d \in acc \/ Early
Publish(d, k) ==
    /\ MayCall(d) /\ Active /\ B.rec = d /\ <<d, k>> \notin B.tomb
    /\ Epoch(d, k) > B.wm /\ Epoch(d, k) >= B.act
    /\ \A x \in B.hold : Epoch(x[1], x[2]) >= Epoch(d, k)
    /\ B' = [B EXCEPT !.act = Epoch(d, k), !.hold = @ \cup {<<d, k>>}]
    /\ UNCHANGED <<asg, base, acc, last, done>>
Verbs(k) == IF k < W THEN {"release", "fence"} ELSE {"release"}  \* no Fence at the end
Call(verb, d, k) ==
    /\ MayCall(d)
    /\ LET a == Answer(verb, d, k)
       IN /\ a = "OK" \/ a \in Done
          /\ B' = IF a # "OK" \/ ~Active \/ Epoch(d, k) <= base[B.rec] THEN B
                  ELSE IF verb = "release"
                  THEN [B EXCEPT !.hold = @ \ {<<d, k>>}, !.tomb = @ \cup {<<d, k>>}]
                  ELSE [B EXCEPT !.wm = Max(@, Epoch(d, k)), !.hold = Above(Epoch(d, k))]
          /\ done' \in {done} \cup (IF done = <<>> THEN {<<verb, d, k>>} ELSE {})
    /\ UNCHANGED <<asg, base, acc, last>>

Next == \E d \in Ds : \/ Delegate(d) \/ Release(d) \/ Fence(d)
                      \/ \E k \in Ks : Publish(d, k) \/ \E v \in Verbs(k) : Call(v, d, k)
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* What a cell takes as done is excluded, for good: a released epoch, and
\* every epoch up to a fenced one.
DoneIsExcluded ==
    done # <<>> => \A h \in B.hold :
        ~(h[1] = done[2] /\ IF done[1] = "release" THEN h[2] = done[3] ELSE h[2] <= done[3])
\* Every cell gets an answer that ends its call, whatever it still holds.
AnswerEndsIt ==
    \A d \in acc : \A k \in Ks : \A v \in Verbs(k) : Answer(v, d, k) \in Done \cup {"OK"}
\* A cell whose delegation was accepted is never told NOT_DELEGATED.
KnownIsKnown ==
    \A d \in acc : \A k \in Ks : \A v \in Verbs(k) : Answer(v, d, k) # "NOT_DELEGATED"
OneHolder == Cardinality(B.hold) <= 1
\* A delegation ends by its own release or a Fence that reaches its end.
\* (Or by the release of a range that overlaps it, of the same assignment.)
NewerRangeStands ==
    [][(Active /\ ~(B'.st = "active" /\ B'.rec = B.rec)) =>
         \/ last'[1] = "fence" /\ End(last'[2]) >= End(B.rec)
         \/ last'[1] = "release" /\ asg[last'[2]] = asg[B.rec] /\ base[B.rec] <= End(last'[2])]_vars
=============================================================================
