----------------------------- MODULE HostRejoin -----------------------------
(***************************************************************************)
(* A lost host comes back, or one restarts uncleanly (M5 plan 10.22). A    *)
(* host works under a name, its generation; every client of it announces   *)
(* the generation that its credential was given under. A provider blocks   *)
(* the generations on its own record of the fenced attachments, for good.  *)
(* The host gets work again only under a new name.                         *)
(*                                                                         *)
(* A lost host may also be back before anything was cut off, and then goes *)
(* on under its name. One conditional write on the Host decides: either    *)
(* its generation is over, or the loss is cleared. Nobody asks a provider  *)
(* to block a generation before that write, whoever makes the Fence. Two   *)
(* cases cannot keep to it, and in both the provider's refusal of the      *)
(* name is the proof that it is over: the loss of the whole cell, which    *)
(* nobody can ask, and a cell restored from before the write.              *)
(*                                                                         *)
(* The adversary: a command once sent to the backend may take effect at    *)
(* any later step, and with Copies any number of times (Ceph: MonClient    *)
(* and Monitor send again). Requests of a client that is gone may still    *)
(* arrive. A Stage may land while the host is lost, with                   *)
(* stageAnyGeneration always: tickets outlive users. Statements and Fences *)
(* may come late and repeatedly. A restored caller presents an older       *)
(* generation. krbd has no latch: an old mapping writes whenever its name  *)
(* is not blocked.                                                         *)
(*                                                                         *)
(* Mutation liftAndReuse is the design before: the host keeps its name and *)
(* the block is lifted at the rejoin.                                      *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS
    Atts,      \* the attachments the host gets, in this order: 1..n
    MaxGen,    \* names of the host: bounds its losses and restarts
    Copies,    \* a command may take effect more than once
    Two,       \* each attachment has a provider of its own
    CellLoss, Restores, Operator,   \* which of these happen
    Mutation
MutationSet == {"none", "liftAndReuse", "keepGeneration", "grantBeforeRecord", "unnamedClient",
                "replaceBeforeListed", "fenceByCaller", "recordWins", "deadNamesTheHost", "reuseEnded",
                "fenceBeforeEnd", "ignoreRefusal", "closeWithoutBlock",
                "readyUnclean", "issueAnyGeneration", "stageAnyGeneration"}   \* these three pass NoOldWriter: safety does not rest on them (README)
ASSUME Mutation \in MutationSet /\ {Copies, Two, CellLoss, Restores, Operator} \subseteq BOOLEAN
Mut(x) == Mutation = x
Gens == 1..MaxGen
P(a) == IF Two THEN a ELSE 1
Provs == {P(a) : a \in Atts}
Names == Provs \X Gens   \* a generation at a provider

VARIABLES
    st,     \* the host for core: "ready" | "lost" | "rejoining"
    gen,    \* the generation its Host shows
    over,   \* the generations that a write on the Host ended
    top,    \* the names 1..top were made
    cur,    \* of them, those made in the present boot
    n, of,  \* attachments issued so far: 1..n; the generation of each one's credential
    rec,    \* the generation on the provider's record of each; 0: none
    map, name,    \* per attachment, in the kernel: "none" | "rw"; what its client announces
    late,   \* attachments whose client is gone, with requests that may still arrive
    fen, owed,    \* the attachments fenced so far; what each provider owes a block, and refuses
    settled,      \* attachments the host let go of with every request answered; never staged again
    sent,   \* commands sent whose effect may still come: <<"add" or "rm", name>>
    blk,    \* the backends' blocklists
    repl,   \* attachments whose volume has another writer
    restored,     \* the cell was restored
    forgot,       \* the names that it does not know since
    ended, out    \* names whose block an operator removed; the attachments that this settled
host == <<st, gen, over, top, cur>>
node == <<map, name, late>>
prov == <<fen, owed, settled, repl>>
backend == <<sent, blk>>
odd == <<restored, forgot, ended, out>>
vars == <<host, n, of, rec, node, prov, backend, odd>>

Init ==
    /\ st = "ready" /\ gen = 1 /\ over = {} /\ top = 1 /\ cur = {1}
    /\ n = 0 /\ of = [a \in Atts |-> 0] /\ rec = of /\ name = of /\ map = [a \in Atts |-> "none"]
    /\ late = {} /\ fen = {} /\ owed = {} /\ settled = {} /\ sent = {} /\ blk = {} /\ repl = {}
    /\ restored = FALSE /\ forgot = {} /\ ended = {} /\ out = {}

\* AuthorizeHost: the record, then the credential. The caller may be restored and
\* name an older generation g; the provider refuses one it owes a block, and one
\* that ended.
Issue(g) ==
    /\ st = "ready" /\ n + 1 \in Atts /\ g <= top
    /\ <<P(n + 1), g>> \notin owed \/ Mut("issueAnyGeneration")
    /\ <<P(n + 1), g>> \notin ended \/ Mut("reuseEnded")
    /\ n' = n + 1 /\ of' = [of EXCEPT ![n + 1] = g]
    /\ rec' = IF Mut("grantBeforeRecord") THEN rec ELSE [rec EXCEPT ![n + 1] = g]
    /\ UNCHANGED <<host, node, prov, backend, odd>>
\* The plugin of a host that works stages under the host's generation only.
Stage(a) ==
    /\ of[a] # 0 /\ map[a] = "none" /\ a \notin out \cup settled
    /\ \/ of[a] = gen /\ st = "ready"
       \/ st = "lost" \/ Mut("stageAnyGeneration")
    /\ map' = [map EXCEPT ![a] = "rw"]
    /\ name' = [name EXCEPT ![a] = IF Mut("unnamedClient") THEN 0 ELSE of[a]]
    /\ UNCHANGED <<host, n, of, rec, late, prov, backend, odd>>
\* a's client, or a request it left behind, can still write.
CanWrite(a) == (map[a] = "rw" \/ a \in late) /\ <<P(a), name[a]>> \notin blk
\* The host lets go of what is not of its generation, or is fenced, and of all it has
\* before it takes a new name. A forced unmap works under the block, but then not every
\* request was answered.
Clean(a) ==
    /\ a \in fen \/ of[a] # gen \/ gen \in over \/ st = "rejoining"
    /\ map[a] = "rw" /\ map' = [map EXCEPT ![a] = "none"]
    /\ late' \in {late \cup {a}} \cup (IF CanWrite(a) THEN {late} ELSE {})
    /\ UNCHANGED <<host, n, of, rec, name, prov, backend, odd>>
\* The statement for one volume: let go of, every request answered.
Settle(a) ==
    /\ a \in 1..n /\ (of[a] # gen \/ gen \in over \/ st = "rejoining")
    /\ map[a] = "none" /\ a \notin late \cup settled
    /\ settled' = settled \cup {a}
    /\ UNCHANGED <<host, n, of, rec, node, fen, owed, repl, backend, odd>>

\* A name that ended owes nothing: the operator's word settled what it had.
Block(all) ==
    LET gs == IF Mut("reuseEnded") THEN all ELSE all \ ended IN
    owed' = owed \cup gs /\ sent' = sent \cup {<<"add", g>> : g \in gs \ owed}
RecordOf(as) == {<<P(a), rec[a]>> : a \in {b \in as : rec[b] # 0}}

\* The hostwatch declares the host lost, also during a rejoin.
Lose == st # "lost" /\ st' = "lost" /\ UNCHANGED <<gen, over, top, cur, n, of, rec, node, prov, backend, odd>>
\* The two conditional writes on the Host, of which only one succeeds (HostLost.tla
\* has their steps). An order to end the generation may be late: End needs none.
End ==
    /\ st = "lost" /\ gen \notin over /\ over' = over \cup {gen}
    /\ UNCHANGED <<st, gen, top, cur, n, of, rec, node, prov, backend, odd>>
ClearLoss ==
    /\ st = "lost" /\ gen \notin over /\ gen \in cur /\ st' = "ready"
    /\ UNCHANGED <<gen, over, top, cur, n, of, rec, node, prov, backend, odd>>
\* The hostwatch's answer: End, or the Host shows another name.
Over(g) == g \in over \/ g # gen \/ (Mut("fenceBeforeEnd") /\ st = "lost")
\* A Fence of a lost host, by the cell or by central, at any time once the generation g
\* that it names is over. Its range covers whatever the host has, also under a name
\* that the caller does not know of: the host may have come back and got work again. The
\* provider ends g where its record says g. For an attachment under another name
\* nothing is proven, and nothing changes here (the Fence of a live host).
Fence(g) ==
    LET open == 1..n \ (settled \cup out)
        as == IF Mut("recordWins") \/ Mut("fenceByCaller") THEN open
              ELSE {a \in open : rec[a] = g \/ (rec[a] = 0 /\ of[a] = g)} IN
    /\ g <= top /\ Over(g)
    /\ ~ as \subseteq fen /\ fen' = fen \cup as
    /\ Block(IF Mut("fenceByCaller") THEN {<<P(a), g>> : a \in as} ELSE RecordOf(as))
    /\ UNCHANGED <<host, n, of, rec, node, settled, repl, blk, odd>>
\* Central declares the whole cell lost and fences what it had there. Nobody can
\* write on the Host, and its hosts may work.
LoseCell ==
    LET as == 1..n \ (settled \cup out) IN
    /\ CellLoss /\ ~ as \subseteq fen /\ fen' = fen \cup as
    /\ Block(RecordOf(as))
    /\ UNCHANGED <<host, n, of, rec, node, settled, repl, blk, odd>>
\* The cell is restored: its Host shows an earlier name, or forgot that it is over.
\* A name of another boot is replaced before any work (see Rejoin).
Restore(g) ==
    /\ Restores /\ ~restored /\ restored' = TRUE /\ g <= top
    /\ gen' = g /\ over' = over \ {g} /\ forgot' = (g + 1)..top
    /\ st' = IF g \in cur THEN "ready" ELSE "lost"
    /\ UNCHANGED <<top, cur, n, of, rec, node, prov, backend, ended, out>>

Effect(c) ==
    /\ c \in sent /\ sent' = IF Copies THEN sent ELSE sent \ {c}
    /\ blk' = IF c[1] = "add" THEN blk \cup {c[2]} ELSE blk \ {c[2]}
    /\ UNCHANGED <<host, n, of, rec, node, prov, odd>>
\* The volume gets its next writer, once its host settled it, or the block was read back.
Replace(a) ==
    /\ a \in (fen \cup settled) \ repl /\ repl' = repl \cup {a}
    /\ \/ a \in settled \cup out
       \/ <<P(a), rec[a]>> \in blk
       \/ Mut("replaceBeforeListed") /\ <<P(a), rec[a]>> \in owed
       \/ Mut("grantBeforeRecord") /\ rec[a] = 0
       \/ Mut("fenceByCaller") /\ \E g \in Gens : <<P(a), g>> \in blk
    /\ UNCHANGED <<host, n, of, rec, node, fen, owed, settled, backend, odd>>

NewName == top < MaxGen /\ top' = top + 1 /\ gen' = top + 1
\* A host that works has a new name before anything else in a new boot.
Reboot ==
    /\ map' = [a \in Atts |-> "none"]
    /\ late' = late \cup {a \in Atts : map[a] # "none"}
    /\ IF st = "ready" THEN NewName /\ cur' = {top + 1} ELSE UNCHANGED <<gen, top>> /\ cur' = {}
    /\ UNCHANGED <<st, over, n, of, rec, name, prov, backend, odd>>
\* An unclean restart without a Fence: the plugin of the new boot says that
\* generation s is over, by its name, never "the host". It comes with a volume's
\* release, and closes every binding of s on that provider's record. It needs a block if
\* one of them is not settled.
BlockDead(p, s) ==
    LET g == IF Mut("deadNamesTheHost") THEN gen ELSE s
        as == {a \in 1..n \ (settled \cup out) : P(a) = p /\ rec[a] = g} IN
    /\ s <= top /\ s \notin cur /\ ~ as \subseteq fen /\ fen' = fen \cup as
    /\ IF Mut("closeWithoutBlock")
       THEN settled' = settled \cup as /\ UNCHANGED <<owed, sent>>
       ELSE UNCHANGED settled /\ Block(RecordOf(as))
    /\ UNCHANGED <<host, n, of, rec, node, repl, blk, odd>>

\* The host is back and its generation is over, or was of another boot.
Return ==
    /\ st = "lost" /\ (gen \in over \/ gen \notin cur)
    /\ st' = "rejoining"
    /\ UNCHANGED <<gen, over, top, cur, n, of, rec, node, prov, backend, odd>>
\* A provider refuses the generation that the host works under: that is the proof
\* that it is over, also without a word of the cell.
Refused(p) ==
    /\ st = "ready" /\ <<p, gen>> \in owed \cup ended /\ ~Mut("ignoreRefusal")
    /\ st' = "rejoining" /\ over' = over \cup {gen}
    /\ UNCHANGED <<gen, top, cur, n, of, rec, node, prov, backend, odd>>
\* The host let go of everything old, takes a new name and gets work again.
Rejoin ==
    /\ st = "rejoining" /\ st' = "ready"
    /\ (\A a \in Atts : map[a] = "none") \/ Mut("readyUnclean")
    /\ IF Mut("liftAndReuse")
       THEN /\ sent' = sent \cup {<<"rm", g>> : g \in owed} /\ owed' = {}
            /\ over' = over \ {gen} /\ UNCHANGED <<gen, top, cur>>
       ELSE /\ IF Mut("keepGeneration") THEN UNCHANGED <<gen, top, cur>>
               ELSE NewName /\ cur' = cur \cup {top + 1}
            /\ UNCHANGED <<over, sent, owed>>
    /\ UNCHANGED <<n, of, rec, node, fen, settled, repl, blk, odd>>

\* An operator removes a block, on evidence that no client of the generation is
\* left. Their users are deleted first, so none comes back. The name ends for
\* good, in the write before the removal is sent.
OperatorRemoves(x) ==
    LET as == {a \in 1..n : <<P(a), rec[a]>> = x} IN
    /\ Operator /\ x \in owed /\ x \in blk
    /\ \A a \in as : map[a] = "none" /\ a \notin late
    /\ ended' = ended \cup {x} /\ out' = out \cup as
    /\ owed' = owed \ {x} /\ sent' = sent \cup {<<"rm", x>>}
    /\ UNCHANGED <<host, n, of, rec, node, fen, settled, repl, blk, restored, forgot>>

Next ==
    \/ Lose \/ End \/ ClearLoss \/ LoseCell \/ Return \/ Reboot \/ Rejoin
    \/ \E g \in Gens : Issue(g) \/ Restore(g) \/ Fence(g)
    \/ \E p \in Provs : Refused(p) \/ (\E g \in Gens : BlockDead(p, g))
    \/ \E x \in Names : Effect(<<"add", x>>) \/ Effect(<<"rm", x>>) \/ OperatorRemoves(x)
    \/ \E a \in Atts : Stage(a) \/ Clean(a) \/ Settle(a) \/ Replace(a)
Fairness ==
    /\ WF_vars(Return) /\ SF_vars(Rejoin)
    /\ \A g \in Gens : WF_vars(g \notin forgot /\ Fence(g))   \* a caller names what its grants say
    /\ \A p \in Provs : WF_vars(Refused(p))
    /\ \A x \in Names : WF_vars(<<"add", x>> \in sent /\ x \notin blk /\ Effect(<<"add", x>>))
    /\ \A a \in Atts : WF_vars(Clean(a)) /\ WF_vars(Replace(a))
Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
Usable(g) == \A p \in Provs : <<p, g>> \notin blk \cup owed
\* No old client writes beside the next writer.
NoOldWriter == \A a \in repl : ~CanWrite(a)
\* Nothing blocks the generation a host works under. Not so if the cell was lost or
\* restored: nobody asked it, or it forgot. Then Renews holds.
ReadyCanWrite == st = "ready" => Usable(gen)
\* A new name is refused by nobody, so a refusal costs one name and never repeats.
FreshIsUsable == \A g \in Gens : g > top => Usable(g)
\* Only an operator takes a block away.
OnlyOperator == [][blk \ blk' \subseteq ended]_vars
\* A fenced volume always gets its next writer, and needs no operator for it.
Replaced == \A a \in Atts : (a \in fen) ~> (a \in repl)
\* What the host had under a name that is over is closed without an operator, unless the
\* cell was restored and does not know the name. Then the host has to come back and say
\* so, or an operator decides (ClosedAlways fails).
Open(a) == a \in 1..n /\ rec[a] # 0 /\ Over(rec[a])
Closed == \A a \in Atts : Open(a) ~> (a \in repl \cup settled \cup out \/ rec[a] \in forgot \/ ~Over(rec[a]))
ClosedAlways == \A a \in Atts : Open(a) ~> (a \in repl \cup settled \cup out \/ ~Over(rec[a]))
\* A host that is back gets work again, or is lost again.
Rejoins == (st = "rejoining") ~> (st # "rejoining" \/ top = MaxGen)
\* A host whose generation is refused does not stay with it.
Renews == (st = "ready" /\ ~Usable(gen)) ~> (st # "ready" \/ Usable(gen))
=============================================================================
