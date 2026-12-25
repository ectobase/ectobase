------------------------- MODULE AttachmentRelease -------------------------
(***************************************************************************)
(* The planned end of an attachment without a Fence (M5 plan 10.20; the    *)
(* retirement design 3.1): detach, delete and offline move of one volume,  *)
(* and what a host that is lost in the middle of one changes.              *)
(* Central gives the volume epoch after epoch to a Machine. The source's   *)
(* node plugin refuses the attachment for good, flushes, unmaps and signs; *)
(* the provider's Unpublish takes the statement, and in one write drops    *)
(* the holder and leaves a tombstone; only then central makes the next     *)
(* epoch.                                                                  *)
(*                                                                         *)
(* Every request ever sent may arrive at any time, again and again, and a  *)
(* statement ever signed may be shown at any time: that is delay, repeat,  *)
(* replay, a lost answer (the caller repeats) and a restart of provider,   *)
(* plugin or cell controller between two steps, since each step reads only *)
(* durable state. The live move is WriterHandoff.tla (Handover "signed"),  *)
(* the entry that a Fence relies on ByBinding.tla.                         *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS
    E,           \* the epochs 1..E
    Faults, FaultKinds,
    Unknown,     \* Unpublish of a volume without a record: "tombstone" (the fix), "ignored" (today)
    Mutation

FaultSet == {"flushFail", "reboot", "cancel", "withdraw", "hostLost",
             "operator", "mute",  \* switches: an operator may fence; the source never answers
             "delete"}            \* and: the Machine is deleted in the end, on whatever host it is
MutationSet == {"none", "noTombstone", "trustCarrier", "acceptOtherEpoch", "acceptUnsure",
                "signWithoutRefusal", "signBesideStage", "letGoInUse", "rebootSignsClean", "stageByOldName",
                "nextBeforeDone", "liftWithoutSign", "releaseBlocks", "lostWithoutFence"}
ASSUME E \in 1..4 /\ FaultKinds \subseteq FaultSet /\ Mutation \in MutationSet
ASSUME Unknown \in {"tombstone", "ignored"}
Mut(x) == Mutation = x
Epochs == 1..E

VARIABLES
    ep,     \* central's epoch
    want,   \* per epoch: "none" | "wanted" | "leaving"
    sent,   \* the requests ever sent: <<call, epoch>>
    p,      \* the provider's record: [known, act, hold, tomb, users, ever]
    done,   \* the epochs whose Unpublish was answered as done
    bl, op, \* blocklisted epochs; epochs fenced by an operator or for a lost host
    node,   \* per epoch, on its host: "none" | "staging" | "rw"
    boot,   \* the epochs whose host rebooted since: their generation is over
    ref,    \* per epoch: its plugin refuses to stage it (durable, until a reboot)
    fl,     \* per epoch: "no" | "ok" | "unsure"
    infl,   \* per epoch: a write on its way to the OSDs
    stm,    \* the statements ever signed: [e, fl]; fl "over": the generation is over
    runs,   \* the epochs a guest runs on: more than one only beside a fenced one
    stale,  \* a write landed that the record did not allow
    budget
vars == <<ep, want, sent, p, done, bl, op, node, boot, ref, fl, infl, stm, runs, stale, budget>>
prov == <<p, done, bl, op>>
host == <<node, boot, ref, fl, infl, stm, runs, stale>>
cent == <<ep, want, sent>>

Init ==
    /\ ep = 1 /\ want = [e \in Epochs |-> "none"] /\ sent = {}
    /\ p = [known |-> FALSE, act |-> 0, hold |-> FALSE, tomb |-> {}, users |-> {}, ever |-> {}]
    /\ done = {} /\ bl = {} /\ op = {}
    /\ node = [e \in Epochs |-> "none"] /\ boot = {} /\ ref = [e \in Epochs |-> FALSE]
    /\ fl = [e \in Epochs |-> "no"] /\ infl = [e \in Epochs |-> FALSE]
    /\ stm = {} /\ runs = {} /\ stale = FALSE /\ budget = Faults

Fault(f) == f \in FaultKinds /\ budget > 0 /\ budget' = budget - 1
Holds(e) == p.hold /\ p.act = e
Deletes == "delete" \in FaultKinds
\* An epoch that may end: another one follows, or the Machine is deleted.
MayEnd(e) == e < E \/ Deletes

-----------------------------------------------------------------------------
(* Central.                                                                 *)
Want ==
    /\ want[ep] = "none"
    /\ want' = [want EXCEPT ![ep] = "wanted"]
    /\ sent' = sent \cup {<<c, ep>> : c \in {"publish", "authorize", "stage"}}
    /\ UNCHANGED <<ep, prov, host, budget>>
\* A detach or an offline move; before the guest ever ran only as a withdrawal.
\* A refusal that a cancelled move left behind forces it.
Leave ==
    /\ MayEnd(ep) /\ want[ep] = "wanted"
    /\ \/ ep \in runs /\ UNCHANGED budget
       \/ ref[ep] /\ UNCHANGED budget
       \/ Fault("withdraw")
    /\ "mute" \in FaultKinds => budget > 0
    /\ want' = [want EXCEPT ![ep] = "leaving"]
    /\ sent' = sent \cup {<<"letgo", ep>>, <<"unpublish", ep>>}
    /\ UNCHANGED <<ep, prov, host>>
\* The move is taken back. Whether the source can go on is its host's to say
\* (Start): once the plugin has refused, only a new epoch brings the disk back.
Cancel ==
    /\ want[ep] = "leaving" /\ ep \notin done /\ Fault("cancel")
    /\ want' = [want EXCEPT ![ep] = "wanted"]
    /\ UNCHANGED <<ep, sent, prov, host>>
Next1 ==
    /\ ep < E /\ want[ep] = "leaving" /\ (ep \in done \/ Mut("nextBeforeDone"))
    /\ ep' = ep + 1
    /\ UNCHANGED <<want, sent, prov, host, budget>>

-----------------------------------------------------------------------------
(* The provider: one volume's record, each call one write.                  *)
Publish(e) ==
    /\ <<"publish", e>> \in sent /\ ~p.hold /\ e >= p.act /\ e \notin p.tomb /\ e \notin op
    /\ p' = [p EXCEPT !.known = TRUE, !.act = e, !.hold = TRUE]
    /\ UNCHANGED <<cent, done, bl, op, host, budget>>
Authorize(e) ==
    /\ <<"authorize", e>> \in sent /\ Holds(e) /\ e \notin p.users
    /\ p' = [p EXCEPT !.users = @ \cup {e}, !.ever = @ \cup {e}]
    /\ UNCHANGED <<cent, done, bl, op, host, budget>>
\* What lets the holder go: it never had a user (the provider's own record),
\* or its plugin's statement for this epoch, with a flush that succeeded.
Released(e) ==
    \/ e \notin p.ever \/ Mut("trustCarrier")
    \/ \E s \in stm : (s.e = e \/ Mut("acceptOtherEpoch")) /\ (s.fl = "ok" \/ Mut("acceptUnsure"))
\* Or the statement that the generation is over: its client is excluded first.
Over(e) == [e |-> e, fl |-> "over"] \in stm
Unpublish(e) ==
    /\ <<"unpublish", e>> \in sent /\ e \notin done
    /\ Holds(e) => Released(e) \/ Over(e)
    /\ done' = done \cup {e}
    /\ p' = IF ~p.known /\ Unknown = "ignored" THEN p
            ELSE [p EXCEPT !.known = TRUE, !.hold = @ /\ p.act # e, !.users = @ \ {e},
                           !.tomb = IF Mut("noTombstone") THEN @ ELSE @ \cup {e}]
    /\ bl' = IF Holds(e) /\ (Mut("releaseBlocks") \/ ~Released(e)) THEN bl \cup {e} ELSE bl
    /\ UNCHANGED <<cent, op, host, budget>>
\* The host of an epoch is lost, with its guest perhaps still running, before or
\* in the middle of the release, or of the deletion: central fences the epoch and
\* asks nothing more of the host. That goes before the release, which waits for a
\* word that may never come. Back again, the host is asked to let go, as ever.
Lost(e) ==
    /\ e = ep /\ MayEnd(e) /\ want[e] \in {"wanted", "leaving"} /\ e \notin done /\ Fault("hostLost")
    /\ want' = [want EXCEPT ![e] = "leaving"]
    /\ sent' = sent \cup {<<"letgo", e>>, <<"unpublish", e>>}
    /\ bl' = IF Mut("lostWithoutFence") THEN bl ELSE bl \cup {e}
    /\ op' = op \cup {e} /\ done' = done \cup {e}
    /\ p' = [p EXCEPT !.known = TRUE, !.hold = @ /\ p.act # e, !.users = @ \ {e}]
    /\ UNCHANGED <<ep, host>>
\* An operator fences a source that does not let go: excluded, verified. So does the owner
\* of the epoch by itself, central or a cell, if the source says that it does not know
\* whether every write arrived. That needs more than this step does (its statement), so the
\* step covers it. "operator" in FaultKinds stands for both.
Fence(e) ==
    /\ "operator" \in FaultKinds /\ want[e] = "leaving" /\ e \notin done /\ Holds(e)
    /\ bl' = bl \cup {e} /\ op' = op \cup {e} /\ done' = done \cup {e}
    /\ p' = [p EXCEPT !.hold = FALSE, !.users = @ \ {e}]
    /\ UNCHANGED <<cent, host, budget>>
\* Its statement lifts the entry, once the OSDs dropped what was on its way.
Lift(e) ==
    /\ e \in bl /\ ~infl[e] /\ ((\E s \in stm : s.e = e) \/ Mut("liftWithoutSign"))
    /\ bl' = bl \ {e}
    /\ UNCHANGED <<cent, p, done, op, host, budget>>

-----------------------------------------------------------------------------
(* The host of an epoch: its plugin and its guest.                          *)
\* The map logs in with the user's key; from then on its ticket is enough.
StageBegin(e) ==
    /\ <<"stage", e>> \in sent /\ (e \notin boot \/ Mut("stageByOldName")) /\ node[e] = "none" /\ ~ref[e] /\ fl[e] = "no" /\ e \in p.users
    /\ node' = [node EXCEPT ![e] = "staging"]
    /\ UNCHANGED <<cent, prov, boot, ref, fl, infl, stm, runs, stale, budget>>
StageEnd(e) ==
    /\ node[e] = "staging"
    /\ node' = [node EXCEPT ![e] = "rw"]
    /\ UNCHANGED <<cent, prov, boot, ref, fl, infl, stm, runs, stale, budget>>
Start ==
    /\ ep \notin runs /\ runs \subseteq op /\ want[ep] = "wanted" /\ node[ep] = "rw" /\ ~ref[ep] /\ fl[ep] = "no"
    /\ runs' = runs \cup {ep}
    /\ UNCHANGED <<cent, prov, node, boot, ref, fl, infl, stm, stale, budget>>
Stop(e) ==
    /\ e \in runs /\ want[e] = "leaving"
    /\ runs' = runs \ {e}
    /\ UNCHANGED <<cent, prov, node, boot, ref, fl, infl, stm, stale, budget>>
Write(e) ==
    /\ e \in runs /\ ~infl[e] /\ node[e] = "rw"
    /\ infl' = [infl EXCEPT ![e] = TRUE]
    /\ UNCHANGED <<cent, prov, node, boot, ref, fl, stm, runs, stale, budget>>
Land(e) ==
    /\ infl[e]
    /\ infl' = [infl EXCEPT ![e] = FALSE] /\ stale' = (stale \/ (e \notin bl /\ ~Holds(e)))
    /\ UNCHANGED <<cent, prov, node, boot, ref, fl, stm, runs, budget>>

\* The point of no return of the attachment. Not while the guest runs on it
\* (a late request of a cancelled move), nor beside a stage in progress.
Refuse(e) ==
    /\ <<"letgo", e>> \in sent /\ ~ref[e] /\ "mute" \notin FaultKinds /\ ~Mut("signWithoutRefusal")
    /\ e \notin runs \/ Mut("letGoInUse")
    /\ node[e] # "staging" \/ Mut("signBesideStage")
    /\ ref' = [ref EXCEPT ![e] = TRUE]
    /\ UNCHANGED <<cent, prov, node, boot, fl, infl, stm, runs, stale, budget>>
Refused(e) == ref[e] \/ (Mut("signWithoutRefusal") /\ <<"letgo", e>> \in sent /\ e \notin runs)
Flush(e) ==
    /\ Refused(e) /\ node[e] = "rw" /\ fl[e] = "no"
    /\ \/ /\ e \notin bl /\ fl' = [fl EXCEPT ![e] = "ok"] /\ infl' = [infl EXCEPT ![e] = FALSE]
          /\ UNCHANGED budget
       \/ /\ e \in bl /\ fl' = [fl EXCEPT ![e] = "unsure"] /\ UNCHANGED <<infl, budget>>
       \/ /\ Fault("flushFail") /\ fl' = [fl EXCEPT ![e] = "unsure"] /\ UNCHANGED infl
    /\ UNCHANGED <<cent, prov, node, boot, ref, stm, runs, stale>>
Unmap(e) ==
    /\ Refused(e) /\ node[e] = "rw" /\ fl[e] # "no"
    /\ node' = [node EXCEPT ![e] = "none"]
    /\ UNCHANGED <<cent, prov, boot, ref, fl, infl, stm, runs, stale, budget>>
\* Never staged (fl "no" and nothing mapped) is as good as flushed, but only in the
\* boot of the attachment's generation: a later one knows nothing of it.
Says(e) == [e |-> e, fl |-> IF e \in boot /\ ~Mut("rebootSignsClean") THEN "over"
                            ELSE IF fl[e] = "unsure" THEN "unsure" ELSE "ok"]
Sign(e) ==
    /\ Refused(e) /\ (node[e] = "none" \/ (Mut("signBesideStage") /\ node[e] = "staging"))
    /\ Says(e) \notin stm
    /\ stm' = stm \cup {Says(e)}
    /\ UNCHANGED <<cent, prov, node, boot, ref, fl, infl, runs, stale, budget>>
\* The host reboots, at any step. Its plugin forgets all of the attachment, also that
\* it refused it and how the flush went; what was sent may still land. The name of
\* the generation has the boot in it, so nothing is staged under it again. The
\* attachment does not outlive it: the Machine goes on with a new epoch.
Reboot(e) ==
    /\ Fault("reboot") /\ MayEnd(e) /\ want[e] # "none" /\ e \notin boot
    /\ boot' = boot \cup {e}
    /\ node' = [node EXCEPT ![e] = "none"] /\ runs' = runs \ {e}
    /\ ref' = [ref EXCEPT ![e] = FALSE] /\ fl' = [fl EXCEPT ![e] = "no"]
    /\ UNCHANGED <<cent, prov, infl, stm, stale>>
\* A crash ends the attachment too: the Machine starts on a new epoch.
LeaveAfterReboot ==
    /\ MayEnd(ep) /\ want[ep] = "wanted" /\ node[ep] = "none" /\ (fl[ep] # "no" \/ ep \in boot)
    /\ want' = [want EXCEPT ![ep] = "leaving"]
    /\ sent' = sent \cup {<<"letgo", ep>>, <<"unpublish", ep>>}
    /\ UNCHANGED <<ep, prov, host, budget>>

Next ==
    \/ Want \/ Leave \/ Cancel \/ Next1 \/ Start \/ LeaveAfterReboot
    \/ \E e \in Epochs :
         \/ Publish(e) \/ Authorize(e) \/ Unpublish(e) \/ Fence(e) \/ Lift(e) \/ Lost(e)
         \/ Stop(e) \/ Write(e)
         \/ StageBegin(e) \/ StageEnd(e) \/ Land(e)
         \/ Refuse(e) \/ Flush(e) \/ Unmap(e) \/ Sign(e) \/ Reboot(e)
Fairness ==
    /\ WF_vars(Want) /\ WF_vars(Leave) /\ WF_vars(Next1) /\ WF_vars(Start)
    /\ WF_vars(LeaveAfterReboot) /\ WF_vars("mute" \in FaultKinds /\ Cancel)
    /\ \A e \in Epochs :
         /\ WF_vars(Publish(e)) /\ WF_vars(Authorize(e)) /\ WF_vars(Unpublish(e)) /\ WF_vars(Fence(e))
         /\ WF_vars(Lift(e)) /\ WF_vars(StageBegin(e)) /\ WF_vars(StageEnd(e)) /\ WF_vars(Land(e))
         /\ WF_vars(Stop(e)) /\ WF_vars(Refuse(e)) /\ WF_vars(Flush(e)) /\ WF_vars(Unmap(e)) /\ WF_vars(Sign(e))
Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
Writers == {e \in Epochs : (node[e] = "rw" \/ infl[e]) /\ e \notin bl}
\* Every client that can write is the one the record names (so at most one).
OnlyHolderWrites == \A e \in Writers : Holds(e)
NoStaleWrite == ~stale
\* An Unpublish that was answered stays true: nothing late brings the epoch back.
DoneIsFinal == \A e \in done : ~Holds(e) /\ e \notin p.users
\* (A Fence of a source fences its guest, too.)
GuestHasDisk == \A e \in runs \ op : node[e] = "rw" /\ Holds(e) /\ e \notin bl
\* A move that waits stays visible: the old epoch is still central's and held.
WaitsVisibly == \A e \in Epochs : (want[e] = "leaving" /\ e \notin done) => ep = e
ZeroExclusions == bl = {}
ZeroUnlessOperator == bl \subseteq op \cup boot
\* Every move ends and the guest runs on the last epoch, nothing left behind.
Ends == <>[](runs = {E} /\ bl = {} /\ p.users = {E} /\ \A e \in 1..(E - 1) : node[e] = "none")
\* The source never answers: the move can be taken back, and the guest runs again.
Returns == <>[](runs = {1})
\* The deletion ends too, and leaves nothing: no holder, user, mapping or entry.
Deleted == <>[](E \in done /\ runs = {} /\ bl = {} /\ ~p.hold /\ p.users = {} /\ \A e \in Epochs : node[e] = "none")
=============================================================================
