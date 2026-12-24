----------------------------- MODULE HostRejoin -----------------------------
(***************************************************************************)
(* A lost host comes back and its storage Fence is lifted on evidence (M5  *)
(* plan 10.20; the retirement design 4). The Fence blocks the host's whole *)
(* address, deletes the users of every attachment the host had, and has an *)
(* id. Replacements write elsewhere as soon as it is verified. The host    *)
(* returns as a new incarnation, with or without a reboot; its plugin is   *)
(* told the fence, unmaps what is left of it and signs: fence, incarnation,*)
(* boot, "the kernel holds no mapping of the fenced attachments". The      *)
(* provider lifts the entry on the statement that answers its newest fence.*)
(* The host may be lost again at any step, which is a second Fence.        *)
(* krbd has no latch: an old mapping writes again once the entry is gone.  *)
(* Statements and Stage requests may arrive at any time, repeatedly.       *)
(*                                                                         *)
(* The removal of an entry names only an address (Ceph: "osd blocklist     *)
(* rm"). Once sent it may take effect at any later step, also after its    *)
(* sender stalled, died or gave up and another one repeated it. Rule:      *)
(*  today    a Fence answers OK on an entry it finds listed;               *)
(*  ended    the removal is recorded before it is sent, and its answer     *)
(*           after; a removal without a recorded answer spoils its name    *)
(*           for good. A Fence rests on an unspoilt name, and a host is    *)
(*           ready only while it has one (Ceph has two names for a host);  *)
(*  clients  no host-wide entry: the provider records each client before   *)
(*           the guest may use it, and a Fence blocks those clients. A     *)
(*           client's name never comes back.                               *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS
    Atts,      \* the attachments the host gets, in this order: 1..n
    MaxFences, MaxBoots,
    Rule,      \* "today", "ended", "clients"
    NNames,    \* names for the whole host: Ceph has 2 (ip:0/0 and the /32 or /128 range)
    MaxStalls, \* how often a removal's sender stalls, dies or gives up
    Copies,    \* a removal may take effect once more after it was answered
    Mutation
MutationSet == {"none", "rejoinOnIncarnation", "ignoreFenceId", "keepUsers", "signBesideStage",
                "signFromOwnState", "liftWhilePending", "issueBeforeLift",
                "reuseSpoilt", "readyWithoutName", "useBeforeRecord",
                "ignoreIncarnation", "ignoreBoot"}   \* these two: defense in depth (README)
ASSUME Mutation \in MutationSet /\ Rule \in {"today", "ended", "clients"} /\ NNames \in 1..2
ASSUME Copies \in BOOLEAN
Mut(x) == Mutation = x
Names == 1..NNames
H(x) == <<"host", x>>
C(a) == <<"client", a>>

VARIABLES
    st,     \* the host for central: "ready" | "lost" | "rejoining" | "lifting"
    inc, boot,
    n,      \* attachments issued so far: 1..n
    users,  \* the attachments whose user exists
    map,    \* per attachment, in the kernel: "none" | "staging" | "rw"
    own,    \* per attachment: the plugin's own state says it is staged (/run)
    rec,    \* the attachments whose client the provider recorded (clients)
    fid,    \* the newest fence's id
    fen,    \* the attachments fenced so far
    ent,    \* per name: the host's blocklist entry: "none" | "adding" | "on"
    use,    \* the name the newest Fence rests on; 0: on the statement alone
    cbl,    \* the attachments whose client is blocklisted (clients)
    rmv,    \* per name, the provider's record of its removal: "no" | "open" | "spoilt"
    air,    \* the entries H(name), C(attachment) whose removal may still take effect
    late,   \* the same, of senders nobody hears of any more
    gone,   \* the fenced attachments a statement the provider accepted covers
    repl,   \* the fenced attachments whose volume has another writer
    seen,   \* the newest fence the plugin was told of, and its attachments
    stalls,
    stm     \* statements ever signed: [f, inc, boot]
fence == <<fid, fen, ent, use, cbl, rmv, air, late, gone, repl, stalls>>
host == <<inc, boot, n, users, map, own, rec, seen, stm>>
vars == <<st, fence, host>>

Init ==
    /\ st = "ready" /\ inc = 1 /\ boot = 1 /\ n = 0 /\ users = {} /\ rec = {}
    /\ map = [a \in Atts |-> "none"] /\ own = [a \in Atts |-> FALSE]
    /\ fid = 0 /\ fen = {} /\ ent = [x \in Names |-> "none"] /\ use = 0 /\ cbl = {}
    /\ rmv = [x \in Names |-> "no"] /\ air = {} /\ late = {} /\ gone = {} /\ repl = {}
    /\ stalls = 0 /\ seen = [f |-> 0, a |-> {}] /\ stm = {}

Issue ==
    /\ st = "ready" \/ (Mut("issueBeforeLift") /\ st \in {"rejoining", "lifting"})
    /\ n + 1 \in Atts /\ n' = n + 1 /\ users' = users \cup {n + 1}
    /\ UNCHANGED <<st, fence, inc, boot, map, own, rec, seen, stm>>
\* A Stage: the login needs the user, from then on the ticket is enough.
StageBegin(a) ==
    /\ a \in users /\ a \notin seen.a /\ map[a] = "none"
    /\ map' = [map EXCEPT ![a] = "staging"] /\ own' = [own EXCEPT ![a] = TRUE]
    /\ UNCHANGED <<st, fence, inc, boot, n, users, rec, seen, stm>>
StageEnd(a) ==
    /\ map[a] = "staging" /\ map' = [map EXCEPT ![a] = "rw"]
    /\ UNCHANGED <<st, fence, inc, boot, n, users, own, rec, seen, stm>>
\* clients: the provider records the client; only then the guest may use it.
Record(a) ==
    /\ Rule = "clients" /\ map[a] = "rw" /\ a \in users /\ a \notin rec
    /\ rec' = rec \cup {a}
    /\ UNCHANGED <<st, fence, inc, boot, n, users, map, own, seen, stm>>
Used(a) == map[a] = "rw" /\ (Rule = "clients" => a \in rec \/ Mut("useBeforeRecord"))

Good(x) == rmv[x] = "no" \/ Mut("reuseSpoilt")
\* The host is declared lost, also during a rejoin: the next Fence. Its record
\* names every attachment the host had; their users go with the same write.
\* It keeps the entry of the Fence before if nobody began to remove it.
Lose ==
    /\ fid < MaxFences /\ st' = "lost" /\ fid' = fid + 1
    /\ fen' = 1..n /\ users' = IF Mut("keepUsers") THEN users ELSE {}
    /\ CASE Rule = "clients" -> /\ cbl' = cbl \cup (1..n \cap rec) /\ UNCHANGED <<ent, use>>
         [] Rule = "today" -> use' = 1 /\ ent' = [ent EXCEPT ![1] = IF @ = "on" THEN "on" ELSE "adding"]
                              /\ UNCHANGED cbl
         [] OTHER ->
              /\ UNCHANGED cbl
              /\ \/ \E x \in Names : /\ Good(x) /\ use' = x
                                     /\ ent' = [ent EXCEPT ![x] = IF @ = "on" THEN "on" ELSE "adding"]
                 \* no name left: every attachment is gone by the statement
                 \/ (\A x \in Names : ~Good(x)) /\ use' = 0 /\ UNCHANGED ent
    /\ UNCHANGED <<inc, boot, n, map, own, rec, rmv, air, late, gone, repl, seen, stalls, stm>>
Apply(x) ==
    /\ ent[x] = "adding" /\ ent' = [ent EXCEPT ![x] = "on"]
    /\ UNCHANGED <<st, fid, fen, use, cbl, rmv, air, late, gone, repl, stalls, host>>
\* The Fence is done: the volumes get their next writer elsewhere.
Excluded == \/ Rule = "clients" \/ (use # 0 /\ ent[use] = "on") \/ (use = 0 /\ fen \subseteq gone)
Replace ==
    /\ st = "lost" /\ Excluded /\ repl # fen /\ repl' = fen
    /\ UNCHANGED <<st, fid, fen, ent, use, cbl, rmv, air, late, gone, stalls, host>>

\* The host comes back as a new incarnation; it may have rebooted or not.
Return ==
    /\ st = "lost" /\ st' = "rejoining" /\ inc' = inc + 1
    /\ UNCHANGED <<fence, boot, n, users, map, own, rec, seen, stm>>
Reboot ==
    /\ boot < MaxBoots /\ boot' = boot + 1
    /\ map' = [a \in Atts |-> "none"] /\ own' = [a \in Atts |-> FALSE]
    /\ seen' = [f |-> 0, a |-> {}]   \* what it was told is gone too
    /\ UNCHANGED <<st, fence, inc, n, users, rec, stm>>
\* The plugin's Pod is recreated: its own state may be gone, the kernel's is not.
PluginForgets ==
    /\ (\E a \in Atts : own[a]) /\ own' = [a \in Atts |-> FALSE]
    /\ UNCHANGED <<st, fence, inc, boot, n, users, map, rec, seen, stm>>
Tell ==
    /\ st = "rejoining" /\ seen.f # fid /\ seen' = [f |-> fid, a |-> fen]
    /\ UNCHANGED <<st, fence, inc, boot, n, users, map, own, rec, stm>>
\* The cleanup; a forced unmap works under the entry.
Clean(a) ==
    /\ a \in seen.a /\ map[a] = "rw"
    /\ map' = [map EXCEPT ![a] = "none"] /\ own' = [own EXCEPT ![a] = FALSE]
    /\ UNCHANGED <<st, fence, inc, boot, n, users, rec, seen, stm>>
\* The statement: from the kernel's list, with no Stage of them in progress.
Sign ==
    /\ st = "rejoining" /\ seen.f > 0
    /\ \A a \in seen.a : \/ map[a] = "none"
                         \/ (Mut("signBesideStage") /\ map[a] = "staging")
                         \/ (Mut("signFromOwnState") /\ ~own[a])
    /\ stm' = stm \cup {[f |-> seen.f, inc |-> inc, boot |-> boot]} /\ stm' # stm
    /\ UNCHANGED <<st, fence, inc, boot, n, users, map, own, rec, seen>>

\* The lift: the statement is accepted and the removal of every entry recorded
\* as begun, in one write that a Fence orders against; then it is sent.
Lift ==
    /\ st = "rejoining"
    /\ \A x \in Names : ent[x] # "adding" \/ Mut("liftWhilePending")
    /\ \/ Mut("rejoinOnIncarnation")
       \/ \E s \in stm : /\ (s.f = fid \/ Mut("ignoreFenceId"))
                         /\ (s.inc = inc \/ Mut("ignoreIncarnation"))
                         /\ (s.boot = boot \/ Mut("ignoreBoot"))
    /\ st' = "lifting" /\ gone' = fen
    /\ LET on == {x \in Names : ent[x] = "on"} IN
       /\ air' = air \cup {H(x) : x \in on} \cup {C(a) : a \in cbl}
       /\ rmv' = [x \in Names |-> IF x \in on /\ rmv[x] = "no" THEN "open" ELSE rmv[x]]
    /\ UNCHANGED <<fid, fen, ent, use, cbl, late, repl, stalls, host>>
\* A removal takes effect: the first of a sender, or a late one.
Remove(x) ==
    /\ x \in air \cup late
    /\ \/ x \in air /\ air' = air \ {x} /\ late' = IF Copies THEN late \cup {x} ELSE late
       \/ x \in late /\ UNCHANGED air /\ late' = IF Copies THEN late ELSE late \ {x}
    /\ ent' = [y \in Names |-> IF H(y) = x /\ ent[y] = "on" THEN "none" ELSE ent[y]]
    /\ cbl' = {a \in cbl : C(a) # x}
    /\ UNCHANGED <<st, fid, fen, use, rmv, gone, repl, stalls, host>>
\* The sender stalls, dies or gives up; another one sends the removal again.
\* What the first one sent may still take effect. Its name is spoilt.
Stall ==
    /\ stalls < MaxStalls /\ stalls' = stalls + 1
    /\ \E x \in Names : /\ rmv[x] = "open" /\ rmv' = [rmv EXCEPT ![x] = "spoilt"]
                        /\ late' = late \cup {H(x)} /\ air' = air \cup {H(x)}
    /\ UNCHANGED <<st, fid, fen, ent, use, cbl, gone, repl, host>>
\* The answer is recorded: this sender's removal took effect.
Answer(x) ==
    /\ rmv[x] = "open" /\ H(x) \notin air /\ rmv' = [rmv EXCEPT ![x] = "no"]
    /\ UNCHANGED <<st, fid, fen, ent, use, cbl, air, late, gone, repl, stalls, host>>
\* The host gets work again: every entry is seen gone, every removal of the
\* newest sender answered, and (ended) a name is left for the next Fence.
Ready ==
    /\ st = "lifting" /\ air = {} /\ \A x \in Names : ent[x] = "none" /\ rmv[x] # "open"
    /\ Rule = "ended" => (\E x \in Names : rmv[x] = "no") \/ Mut("readyWithoutName") \/ Mut("reuseSpoilt")
    /\ st' = "ready"
    /\ UNCHANGED <<fence, host>>
\* liftWhilePending: the host is ready while an entry is still on its way.
ReadyEarly ==
    /\ Mut("liftWhilePending") /\ st = "lifting" /\ air = {} /\ st' = "ready"
    /\ UNCHANGED <<fence, host>>

Next ==
    \/ Issue \/ Lose \/ Replace \/ Return \/ Reboot \/ PluginForgets \/ Tell \/ Sign \/ Lift
    \/ Stall \/ Ready \/ ReadyEarly
    \/ \E a \in Atts : StageBegin(a) \/ StageEnd(a) \/ Record(a) \/ Clean(a) \/ Remove(C(a))
    \/ \E x \in Names : Apply(x) \/ Remove(H(x)) \/ Answer(x)
Fairness ==
    /\ WF_vars(Issue) /\ WF_vars(Replace) /\ WF_vars(Return) /\ WF_vars(Tell)
    /\ WF_vars(Sign) /\ WF_vars(Lift) /\ WF_vars(Ready)
    /\ \A x \in Names : WF_vars(Apply(x)) /\ WF_vars(Answer(x)) /\ WF_vars(H(x) \in air /\ Remove(H(x)))
    /\ \A a \in Atts : /\ WF_vars(StageBegin(a)) /\ WF_vars(StageEnd(a)) /\ WF_vars(Clean(a))
                       /\ WF_vars(Record(a)) /\ WF_vars(C(a) \in air /\ Remove(C(a)))
Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
\* No old client writes beside the replacement.
NoOldWriter == \A a \in repl : Used(a) => a \in cbl \/ \E x \in Names : ent[x] = "on"
\* A host that is ready for new disks can write: no entry is left or on its way.
ReadyCanWrite == st = "ready" => \A x \in Names : ent[x] = "none"
\* A Fence never waits for a removal: with no name left, nothing is left to exclude.
FenceNeverWaits == (Rule = "ended" /\ fid > 0 /\ use = 0) => fen \subseteq gone
\* Nothing is given to a host whose Fence still stands.
IssuedUnfenced == [][n' > n => \A x \in Names : ent[x] = "none"]_vars
\* The host always gets back to ready, and nothing old is left on it.
Rejoins == <>[](st = "ready" /\ \A a \in fen : map[a] = "none")
=============================================================================
