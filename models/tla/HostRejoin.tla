----------------------------- MODULE HostRejoin -----------------------------
(***************************************************************************)
(* A lost host comes back, or one restarts uncleanly (M5 plan 10.22). Core *)
(* names a generation of the host; every client of the host announces the  *)
(* name of the generation its credential was given under. A Fence blocks   *)
(* the generations on the provider's own record of the fenced attachments, *)
(* for good. The host gets work again only under a new generation, so the  *)
(* rejoin removes no block. Only an operator may, and the generation then  *)
(* counts as ended: no grant under it, and no Fence rests on it again.     *)
(*                                                                         *)
(* The adversary: a command once sent to the backend may take effect at    *)
(* any later step, and with Copies any number of times (Ceph: MonClient    *)
(* and Monitor send again). A Stage may land while the host is lost, with  *)
(* stageAnyGeneration always: tickets outlive users. A statement may come  *)
(* at any time, repeatedly. A caller restored from a backup presents an    *)
(* older generation. krbd has no latch: an old mapping writes whenever its *)
(* name is not blocked.                                                    *)
(*                                                                         *)
(* Mutation liftAndReuse is the design before: the host keeps its name and *)
(* the block is lifted at the rejoin.                                      *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS
    Atts,      \* the attachments the host gets, in this order: 1..n
    MaxGen,    \* generations of the host: bounds its losses and restarts
    Copies,    \* a command may take effect more than once
    Mutation
MutationSet == {"none", "liftAndReuse", "keepGeneration", "grantBeforeRecord", "unnamedClient",
                "replaceBeforeListed", "fenceByCaller", "deadNamesTheHost", "reuseEnded",
                "readyUnclean", "issueAnyGeneration", "stageAnyGeneration"}   \* these three pass NoOldWriter: safety does not rest on them (README)
ASSUME Mutation \in MutationSet /\ Copies \in BOOLEAN
Mut(x) == Mutation = x
Gens == 1..MaxGen

VARIABLES
    st,     \* the host for core: "ready" | "lost" | "rejoining"
    gen,    \* its generation
    boot, born,   \* the kernel's boot; the boot each generation was made in
    n, of,  \* attachments issued so far: 1..n; the generation of each one's credential
    rec,    \* the generation on the provider's record of each; 0: none
    map, name,    \* per attachment, in the kernel: "none" | "staging" | "rw"; what its client announces
    fen, owed,    \* the attachments fenced so far; the generations a Fence owes a block
    sent,   \* commands sent whose effect may still come: <<"add" or "rm", generation>>
    blk,    \* the generations on the backend's blocklist
    repl,   \* the fenced attachments whose volume has another writer
    stm,    \* statements ever signed: a generation whose boot is over
    ended,  \* the generations whose block an operator removed
    out     \* the attachments that the operator's word settled
host == <<st, gen, boot, born>>
op == <<ended, out>>
prov == <<fen, owed, repl>>
backend == <<sent, blk>>
vars == <<host, n, of, rec, map, name, prov, backend, stm, op>>

Init ==
    /\ st = "ready" /\ gen = 1 /\ boot = 1 /\ born = [g \in Gens |-> 1]
    /\ n = 0 /\ of = [a \in Atts |-> 0] /\ rec = of /\ name = of /\ map = [a \in Atts |-> "none"]
    /\ fen = {} /\ owed = {} /\ sent = {} /\ blk = {} /\ repl = {} /\ stm = {}
    /\ ended = {} /\ out = {}

\* AuthorizeHost: the record, then the credential. The caller may be restored and
\* name an older generation g; the provider refuses one it owes a block, and one
\* that ended.
Issue(g) ==
    /\ st = "ready" /\ n + 1 \in Atts /\ g <= gen
    /\ g \notin owed \/ Mut("issueAnyGeneration")
    /\ g \notin ended \/ Mut("reuseEnded")
    /\ n' = n + 1 /\ of' = [of EXCEPT ![n + 1] = g]
    /\ rec' = IF Mut("grantBeforeRecord") THEN rec ELSE [rec EXCEPT ![n + 1] = g]
    /\ UNCHANGED <<host, map, name, prov, backend, stm>>
\* The plugin of a host that is back stages under its own generation only.
StageBegin(a) ==
    /\ of[a] # 0 /\ map[a] = "none" /\ a \notin out   \* its user is deleted
    /\ of[a] = gen \/ st = "lost" \/ Mut("stageAnyGeneration")
    /\ map' = [map EXCEPT ![a] = "staging"]
    /\ name' = [name EXCEPT ![a] = IF Mut("unnamedClient") THEN 0 ELSE of[a]]
    /\ UNCHANGED <<host, n, of, rec, prov, backend, stm>>
StageEnd(a) ==
    /\ map[a] = "staging" /\ map' = [map EXCEPT ![a] = "rw"]
    /\ UNCHANGED <<host, n, of, rec, name, prov, backend, stm>>
CanWrite(a) == map[a] = "rw" /\ name[a] \notin blk
\* The cleanup; a forced unmap works under the block.
Clean(a) ==
    /\ a \in fen /\ map[a] = "rw" /\ map' = [map EXCEPT ![a] = "none"]
    /\ UNCHANGED <<host, n, of, rec, name, prov, backend, stm>>

\* A generation that ended owes nothing: the operator's word settled what it had.
Block(all) ==
    LET gs == IF Mut("reuseEnded") THEN all ELSE all \ ended IN
    owed' = owed \cup gs /\ sent' = sent \cup {<<"add", g>> : g \in gs \ owed}
\* The host is lost, also during a rejoin or with attachments the last Fence did
\* not name. The record says which generations; what the caller names comes on top.
Lose ==
    /\ st # "lost" \/ fen # 1..n
    /\ st' = "lost" /\ fen' = 1..n
    /\ Block(IF Mut("fenceByCaller") THEN {gen} ELSE ({rec[a] : a \in 1..n \ out} \ {0}) \cup {gen})
    /\ UNCHANGED <<gen, boot, born, n, of, rec, map, name, blk, repl, stm>>
Effect(c) ==
    /\ c \in sent /\ sent' = IF Copies THEN sent ELSE sent \ {c}
    /\ blk' = IF c[1] = "add" THEN blk \cup {c[2]} ELSE blk \ {c[2]}
    /\ UNCHANGED <<host, n, of, rec, map, name, prov, stm>>
\* The Fence is OK, and the volume gets its next writer, once the block was read back.
Replace(a) ==
    /\ a \in fen \ repl /\ repl' = repl \cup {a}
    /\ \/ rec[a] \in blk
       \/ a \in out
       \/ Mut("replaceBeforeListed") /\ rec[a] \in owed
       \/ Mut("grantBeforeRecord") /\ rec[a] = 0
       \/ Mut("fenceByCaller") /\ gen \in blk
    /\ UNCHANGED <<host, n, of, rec, map, name, fen, owed, backend, stm>>

NewGeneration ==
    IF Mut("keepGeneration") \/ Mut("liftAndReuse") THEN UNCHANGED <<gen, born>>
    ELSE gen < MaxGen /\ gen' = gen + 1 /\ born' = [born EXCEPT ![gen + 1] = boot']
\* Back without a reboot; a reboot on the way is Reboot.
Return ==
    /\ st = "lost" /\ st' = "rejoining" /\ UNCHANGED boot /\ NewGeneration
    /\ UNCHANGED <<n, of, rec, map, name, prov, backend, stm>>
Reboot ==
    /\ boot < MaxGen /\ boot' = boot + 1 /\ map' = [a \in Atts |-> "none"]
    /\ IF st = "lost" THEN UNCHANGED <<gen, born>> ELSE NewGeneration
    /\ UNCHANGED <<st, n, of, rec, name, prov, backend, stm>>
\* An unclean restart without a Fence (HostRestarted): the plugin of the new
\* boot names the generation that is dead, never "the host".
SignDead(g) ==
    /\ st # "lost" /\ g < gen /\ born[g] < boot /\ stm' = stm \cup {g}
    /\ UNCHANGED <<host, n, of, rec, map, name, prov, backend>>
BlockDead(s) ==
    /\ s \in stm
    /\ LET g == IF Mut("deadNamesTheHost") THEN gen ELSE s IN
       fen' = fen \cup {a \in Atts : rec[a] = g} /\ Block({g})
    /\ UNCHANGED <<host, n, of, rec, map, name, blk, repl, stm>>
\* The host gets work again: it says that nothing old is left.
Ready ==
    /\ st = "rejoining" /\ st' = "ready"
    /\ (\A a \in fen : map[a] = "none") \/ Mut("readyUnclean")
    /\ IF Mut("liftAndReuse")
       THEN sent' = sent \cup {<<"rm", g>> : g \in owed} /\ owed' = {}
       ELSE UNCHANGED <<sent, owed>>
    /\ UNCHANGED <<gen, boot, born, n, of, rec, map, name, fen, blk, repl, stm>>

\* An operator removes a block, on evidence that no client of the generation is
\* left. Their users are deleted first, so none comes back. The generation ends
\* for good, in the write before the removal is sent.
OperatorRemoves(g) ==
    /\ g \in owed /\ g \in blk
    /\ \A a \in Atts : of[a] = g => map[a] = "none"
    /\ ended' = ended \cup {g} /\ out' = out \cup {a \in Atts : rec[a] = g}
    /\ owed' = owed \ {g} /\ sent' = sent \cup {<<"rm", g>>}
    /\ UNCHANGED <<host, n, of, rec, map, name, fen, blk, repl, stm>>

Machine ==
    \/ Lose \/ Return \/ Reboot \/ Ready
    \/ \E g \in Gens : Issue(g) \/ SignDead(g) \/ BlockDead(g)
                       \/ Effect(<<"add", g>>) \/ Effect(<<"rm", g>>)
    \/ \E a \in Atts : StageBegin(a) \/ StageEnd(a) \/ Clean(a) \/ Replace(a)
Next == (Machine /\ UNCHANGED op) \/ \E g \in Gens : OperatorRemoves(g)
Fairness ==
    /\ WF_vars(Return /\ UNCHANGED op) /\ SF_vars(Ready /\ UNCHANGED op)
    /\ \A g \in Gens : WF_vars(<<"add", g>> \in sent /\ g \notin blk /\ Effect(<<"add", g>>) /\ UNCHANGED op)
    /\ \A a \in Atts : WF_vars((StageEnd(a) \/ Clean(a)) /\ UNCHANGED op) /\ WF_vars(Replace(a) /\ UNCHANGED op)
Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
\* No old client writes beside the replacement.
NoOldWriter == \A a \in repl : ~CanWrite(a)
\* A host that gets work can write under its generation, now and later.
ReadyCanWrite == st = "ready" => gen \notin blk \cup owed
\* Only an operator takes a block away.
OnlyOperator == [][blk \ blk' \subseteq ended]_vars
\* A fenced volume always gets its next writer, and needs no operator for it.
Replaced == \A a \in Atts : (a \in fen) ~> (a \in repl)
\* A host that is back gets work again, or is lost again.
Rejoins == (st = "rejoining") ~> (st # "rejoining")
=============================================================================
