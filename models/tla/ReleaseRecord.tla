--------------------------- MODULE ReleaseRecord ---------------------------
(***************************************************************************)
(* A volume backend's record against every way to write access (M5 plan    *)
(* 10.20; contracts 13.12, 1, 4 and 5): a rebind of one attachment to      *)
(* another host, a holder that a later Publish superseded, the Promote of  *)
(* a target, and the end of a delegation's range. AttachmentRelease.tla    *)
(* has the callers of a planned move, which never supersede and never      *)
(* rebind; here no caller is trusted: every call may come at any time and  *)
(* in any order, again and again, and only the backend's record decides.   *)
(*                                                                         *)
(* A binding is <<epoch, revision>>, each on a host of its own. A client   *)
(* that mapped goes on writing whatever happens to its credential, until   *)
(* its host lets go or a Fence excludes it (Ceph).                         *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS
    E, R,        \* the epochs 1..E; the binding revisions 1..R
    Mutation
MutationSet == {"none", "rebindUnchecked", "rebindAnyRevision", "rebindUnsure", "forgetSuperseded",
                "authorizeUnchecked", "promoteUnchecked", "endUnchecked", "endLeavesNoMark",
                "releaseRaised"}
ASSUME E \in 1..4 /\ R \in 1..3 /\ Mutation \in MutationSet
Mut(x) == Mutation = x
Epochs == 1..E
Bindings == Epochs \X (1..R)

VARIABLES
    top,     \* the highest epoch published
    hold,    \* the epochs on record that are neither released nor fenced
    mode,    \* per epoch: "active" | "target"
    raised,  \* targets the backend began to give the right to write
    rev,     \* per epoch: the revision authorized, 0 for none
    gone,    \* released epochs (tombstones)
    mark,    \* no epoch up to it is ever taken again: a Fence, or an ended range
    ended,   \* the end of a range ended without a Fence, or 0
    bl,      \* bindings a Fence excluded
    node,    \* per binding, on its host: a client is mapped
    ref,     \* per binding: its plugin stages it no more
    infl,    \* per binding: a write on its way to the backend
    fl,      \* per binding: "no" | "ok" | "unsure"
    stm      \* the statements ever signed: [b, fl]
rec == <<top, hold, mode, raised, rev, gone, mark, ended, bl>>
host == <<node, ref, infl, fl, stm>>
vars == <<rec, host>>

Init ==
    /\ top = 0 /\ hold = {} /\ mode = [e \in Epochs |-> "active"] /\ raised = {} /\ rev = [e \in Epochs |-> 0]
    /\ gone = {} /\ mark = 0 /\ ended = 0 /\ bl = {}
    /\ node = [b \in Bindings |-> FALSE] /\ ref = [b \in Bindings |-> FALSE]
    /\ infl = [b \in Bindings |-> FALSE] /\ fl = [b \in Bindings |-> "no"] /\ stm = {}

Below(e) == {x \in hold : x < e}
\* The word of the host the record binds epoch e to.
Said(e) ==
    \/ rev[e] = 0
    \/ \E s \in stm : /\ s.b[1] = e /\ (s.b[2] = rev[e] \/ Mut("rebindAnyRevision"))
                      /\ (s.fl = "ok" \/ Mut("rebindUnsure"))

-----------------------------------------------------------------------------
(* The backend's calls. A refused one changes nothing, so it is no step.    *)
Publish(e, m) ==
    /\ e > mark /\ e \notin gone /\ e > top
    /\ m = "target" => hold # {}
    /\ top' = e /\ mode' = [mode EXCEPT ![e] = m]
    /\ hold' = (IF Mut("forgetSuperseded") /\ m = "active" THEN {} ELSE hold) \cup {e}
    /\ UNCHANGED <<raised, rev, gone, mark, ended, bl, host>>
\* An ACTIVE holder gets access only once every earlier one ended; a target
\* gets a credential that cannot write. A newer revision needs the word of the
\* host of the one before.
Authorize(e, r) ==
    /\ e \in hold /\ r > rev[e]
    /\ mode[e] = "active" => Below(e) = {} \/ Mut("authorizeUnchecked")
    /\ Said(e) \/ Mut("rebindUnchecked")
    /\ rev' = [rev EXCEPT ![e] = r]
    /\ UNCHANGED <<top, hold, mode, raised, gone, mark, ended, bl, host>>
\* A Promote raises the target's credential, and may stop before it is on record.
Raise(e) ==
    /\ e \in hold \ raised /\ mode[e] = "target" /\ e = top
    /\ Below(e) = {} \/ Mut("promoteUnchecked")
    /\ raised' = raised \cup {e}
    /\ UNCHANGED <<top, hold, mode, rev, gone, mark, ended, bl, host>>
Promote(e) ==
    /\ e \in hold \cap raised /\ mode[e] = "target"
    /\ mode' = [mode EXCEPT ![e] = "active"]
    /\ UNCHANGED <<top, hold, raised, rev, gone, mark, ended, bl, host>>
\* A target that never got the right to write, and that the backend never began to
\* give it, needs nobody's word (contracts 13.12).
NeverWrote(e) == mode[e] = "target" /\ (e \notin raised \/ Mut("releaseRaised"))
\* Also of an epoch the backend never saw: the tombstone keeps it out.
Unpublish(e) ==
    /\ e \notin gone /\ (e \in hold => Said(e) \/ NeverWrote(e))
    /\ gone' = gone \cup {e} /\ hold' = hold \ {e}
    /\ UNCHANGED <<top, mode, raised, rev, mark, ended, bl, host>>
Fence(u) ==
    /\ u > mark
    /\ mark' = u /\ hold' = {e \in hold : e > u}
    /\ bl' = bl \cup {b \in Bindings : b[1] \in hold /\ b[1] <= u /\ b[2] <= rev[b[1]]}
    /\ UNCHANGED <<top, mode, raised, rev, gone, ended, host>>
\* The release of a base grant ends its range up to u, and no holder in it.
EndRange(u) ==
    /\ u > mark
    /\ {e \in hold : e <= u} = {} \/ Mut("endUnchecked")
    /\ mark' = IF Mut("endLeavesNoMark") THEN mark ELSE u
    /\ ended' = u /\ hold' = {e \in hold : e > u}
    /\ UNCHANGED <<top, mode, raised, rev, gone, bl, host>>

-----------------------------------------------------------------------------
(* The host of a binding.                                                   *)
CanWrite(b) == node[b] /\ (mode[b[1]] = "active" \/ b[1] \in raised) /\ b \notin bl
Stage(b) ==
    /\ ~node[b] /\ ~ref[b] /\ b[1] \in hold /\ rev[b[1]] = b[2]
    /\ node' = [node EXCEPT ![b] = TRUE]
    /\ UNCHANGED <<rec, ref, infl, fl, stm>>
Write(b) ==
    /\ CanWrite(b) /\ fl[b] = "no" /\ ~infl[b]
    /\ infl' = [infl EXCEPT ![b] = TRUE]
    /\ UNCHANGED <<rec, node, ref, fl, stm>>
Land(b) ==
    /\ infl[b]
    /\ infl' = [infl EXCEPT ![b] = FALSE]
    /\ UNCHANGED <<rec, node, ref, fl, stm>>
Refuse(b) ==
    /\ ~ref[b]
    /\ ref' = [ref EXCEPT ![b] = TRUE]
    /\ UNCHANGED <<rec, node, infl, fl, stm>>
\* A failed flush leaves what was sent on its way.
Flush(b) ==
    /\ ref[b] /\ node[b] /\ fl[b] = "no"
    /\ \/ b \notin bl /\ fl' = [fl EXCEPT ![b] = "ok"] /\ infl' = [infl EXCEPT ![b] = FALSE]
       \/ fl' = [fl EXCEPT ![b] = "unsure"] /\ UNCHANGED infl
    /\ UNCHANGED <<rec, node, ref, stm>>
LetGo(b) ==
    /\ ref[b] /\ node[b] /\ fl[b] # "no"
    /\ node' = [node EXCEPT ![b] = FALSE]
    /\ UNCHANGED <<rec, ref, infl, fl, stm>>
Sign(b) ==
    /\ ref[b] /\ ~node[b] /\ ~\E s \in stm : s.b = b
    /\ stm' = stm \cup {[b |-> b, fl |-> IF fl[b] = "unsure" THEN "unsure" ELSE "ok"]}
    /\ UNCHANGED <<rec, node, ref, infl, fl>>

Next ==
    \/ \E e \in Epochs :
         \/ \E m \in {"active", "target"} : Publish(e, m)
         \/ \E r \in 1..R : Authorize(e, r)
         \/ Raise(e) \/ Promote(e) \/ Unpublish(e) \/ Fence(e) \/ EndRange(e)
    \/ \E b \in Bindings :
         Stage(b) \/ Write(b) \/ Land(b) \/ Refuse(b) \/ Flush(b) \/ LetGo(b) \/ Sign(b)
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
Writers == {b \in Bindings : CanWrite(b) \/ (infl[b] /\ b \notin bl)}
\* Whatever the callers do, one client at most can write.
OneWriter == Cardinality(Writers) <= 1
\* And it is the one on record: no writer the backend does not know of.
WriterOnRecord == \A b \in Writers : b[1] \in hold /\ rev[b[1]] = b[2]
\* What ended stays ended.
EndedStays == \A e \in hold : e \notin gone /\ e > mark /\ e > ended
\* Reachability: a rebind, the end of a range and the promotion of a target in
\* one run, and the last epoch writes without any exclusion.
Reached == ~(bl = {} /\ ended = 1 /\ rev[1] = 2 /\ mode[2] = "active" /\ \E b \in Writers : b[1] = E /\ E \in gone \cup hold /\ 2 \in gone)
=============================================================================
