----------------------------- MODULE HostRejoin -----------------------------
(***************************************************************************)
(* A lost host comes back, or one restarts uncleanly (M5 plan 10.22). A    *)
(* host works under a name, its generation. A provider that ends one puts  *)
(* the name on its record and refuses it from then on. That cuts nobody    *)
(* off: each attachment has an address of its own, which its clients       *)
(* announce, and only the entry for that address on the backend's          *)
(* blocklist does. The call that relies on the end for a volume makes the  *)
(* entry of this volume's attachment, and reads it back before it answers. *)
(* Until then the host's clients on its other volumes go on writing. The   *)
(* host gets work again only under a new name.                             *)
(*                                                                         *)
(* A lost host may also be back before anything was cut off, and then goes *)
(* on under its name. One conditional write on the Host decides: either    *)
(* its generation is over, or the loss is cleared. Nobody asks a provider  *)
(* to end a generation before that write, whoever makes the Fence. Two     *)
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
(* generation. krbd has no latch: an old mapping writes whenever its       *)
(* address is not blocked.                                                 *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS
    Atts,      \* the attachments the host gets, in this order: 1..n, each of a volume of its own
    MaxGen,    \* names of the host: bounds its losses and restarts
    Copies,    \* a command may take effect more than once
    Two,       \* each attachment has a provider of its own
    CellLoss, Restores, Operator,   \* which of these happen
    Forgets,   \* a provider may lose its record of ended names, once
    Mutation
MutationSet == {"none", "liftAndReuse", "keepGeneration", "grantBeforeRecord", "unnamedClient",
                "replaceBeforeListed", "endedIsEnough", "recordWins", "deadNamesTheHost", "reuseAddress",
                "fenceBeforeEnd", "ignoreRefusal", "closeWithoutEntry",
                "readyUnclean", "issueAnyGeneration", "stageAnyGeneration"}   \* these three pass NoOldWriter: safety does not rest on them (README)
ASSUME Mutation \in MutationSet /\ {Copies, Two, CellLoss, Restores, Operator, Forgets} \subseteq BOOLEAN
Mut(x) == Mutation = x
Gens == 1..MaxGen
P(a) == IF Two THEN a ELSE 1
Provs == {P(a) : a \in Atts}
\* The address of an attachment's clients. No two ever have the same.
Addr(a) == IF Mut("reuseAddress") THEN 1 ELSE a

VARIABLES
    st,     \* the host for core: "ready" | "lost" | "rejoining"
    gen,    \* the generation its Host shows
    over,   \* the generations that a write on the Host ended
    top,    \* the names 1..top were made
    cur,    \* of them, those made in the present boot
    n, of,  \* attachments issued so far: 1..n; the generation of each one's credential
    rec,    \* the generation on the volume's record of each; 0: neither it nor the address is
    map,    \* per attachment, in the kernel: "none" | "rw"
    late,   \* attachments whose client is gone, with requests that may still arrive
    dead,   \* the names on each provider's record as ended: <<provider, generation>>
    fen,    \* attachments whose entry is on record: somebody relies on it
    settled,      \* attachments the host let go of with every request answered; never staged again
    repl,   \* attachments whose volume has another writer
    sent,   \* commands sent whose effect may still come: <<"add" or "rm", address>>
    blk,    \* the backends' blocklists: addresses
    restored,     \* the cell was restored
    forgot,       \* the names that it does not know since
    lossy,        \* the providers that lost their record of ended names
    out     \* attachments whose entry an operator removed
host == <<st, gen, over, top, cur>>
node == <<map, late>>
prov == <<dead, fen, settled, repl>>
backend == <<sent, blk>>
odd == <<restored, forgot, lossy, out>>
vars == <<host, n, of, rec, node, prov, backend, odd>>

Init ==
    /\ st = "ready" /\ gen = 1 /\ over = {} /\ top = 1 /\ cur = {1}
    /\ n = 0 /\ of = [a \in Atts |-> 0] /\ rec = of /\ map = [a \in Atts |-> "none"]
    /\ late = {} /\ dead = {} /\ fen = {} /\ settled = {} /\ sent = {} /\ blk = {} /\ repl = {}
    /\ restored = FALSE /\ forgot = {} /\ lossy = {} /\ out = {}

\* AuthorizeHost: the record, then the credential. The caller may be restored and
\* name an older generation g; the provider refuses one that has ended.
Issue(g) ==
    /\ st = "ready" /\ n + 1 \in Atts /\ g <= top
    /\ <<P(n + 1), g>> \notin dead \/ Mut("issueAnyGeneration")
    /\ n' = n + 1 /\ of' = [of EXCEPT ![n + 1] = g]
    /\ rec' = IF Mut("grantBeforeRecord") THEN rec ELSE [rec EXCEPT ![n + 1] = g]
    /\ UNCHANGED <<host, node, prov, backend, odd>>
\* The plugin of a host that works stages under the host's generation only.
Stage(a) ==
    /\ of[a] # 0 /\ map[a] = "none" /\ a \notin out \cup settled
    /\ \/ of[a] = gen /\ st = "ready"
       \/ st = "lost" \/ Mut("stageAnyGeneration")
    /\ map' = [map EXCEPT ![a] = "rw"]
    /\ UNCHANGED <<host, n, of, rec, late, prov, backend, odd>>
\* a's client, or a request it left behind, can still write.
CanWrite(a) == (map[a] = "rw" \/ a \in late) /\ (Addr(a) \notin blk \/ Mut("unnamedClient"))
\* The host lets go of what is not of its generation, or is fenced, and of all it has
\* before it takes a new name. A forced unmap works under the block, but then not every
\* request was answered.
Clean(a) ==
    /\ a \in fen \/ of[a] # gen \/ gen \in over \/ st = "rejoining"
    /\ map[a] = "rw" /\ map' = [map EXCEPT ![a] = "none"]
    /\ late' \in {late \cup {a}} \cup (IF CanWrite(a) THEN {late} ELSE {})
    /\ UNCHANGED <<host, n, of, rec, prov, backend, odd>>
\* The statement for one volume: let go of, every request answered.
Settle(a) ==
    /\ a \in 1..n /\ (of[a] # gen \/ gen \in over \/ st = "rejoining")
    /\ map[a] = "none" /\ a \notin late \cup settled
    /\ settled' = settled \cup {a}
    /\ UNCHANGED <<host, n, of, rec, node, dead, fen, repl, backend, odd>>

Open == 1..n \ (settled \cup out)
\* The provider puts the entry of a on record, and orders it.
Cut(a) == fen' = fen \cup {a} /\ sent' = sent \cup {<<"add", Addr(a)>>}
\* The provider ends the generation it has on record for a: its name, nothing more.
Die(a) == dead' = dead \cup {<<P(a), rec[a]>>}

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
\* A Fence of one volume, by the cell or by central, at any time, which calls the host
\* lost under g: only once g is over. The provider ends g if its record says g. The
\* host may be back under a name that the caller does not know of, and work: then only
\* the volume's own attachment is cut off, as in the Fence of a live host. With g = 0
\* the Fence calls nobody lost.
Fence(g, a) ==
    /\ a \in Open /\ (g = 0 \/ (g <= top /\ Over(g)))
    /\ IF rec[a] # 0 /\ (rec[a] = g \/ (Mut("recordWins") /\ g # 0)) THEN Die(a) ELSE UNCHANGED dead
    /\ a \notin fen \/ dead' # dead
    /\ IF rec[a] = 0 THEN fen' = fen \cup {a} /\ UNCHANGED sent   \* no address on record: nothing to block
       ELSE IF a \in fen THEN UNCHANGED <<fen, sent>> ELSE Cut(a)
    /\ UNCHANGED <<host, n, of, rec, node, settled, repl, blk, odd>>
\* Central declares the whole cell lost and fences what it had there, volume by volume.
\* Nobody can write on the Host, and its hosts may work.
LoseCell(a) ==
    /\ CellLoss /\ a \in Open \ fen /\ rec[a] # 0
    /\ Die(a) /\ Cut(a)
    /\ UNCHANGED <<host, n, of, rec, node, settled, repl, blk, odd>>
\* Any other call that relies on the end of a's generation: the next holder's
\* AuthorizeHost or Promote, a Delegate, a release with CUT_OFF.
Rely(a) ==
    /\ a \in Open \ fen /\ <<P(a), rec[a]>> \in dead
    /\ Cut(a)
    /\ UNCHANGED <<host, n, of, rec, node, dead, settled, repl, blk, odd>>
\* The cell is restored: its Host shows an earlier name, or forgot that it is over.
\* A name of another boot is replaced before any work (see Rejoin).
Restore(g) ==
    /\ Restores /\ ~restored /\ restored' = TRUE /\ g <= top
    /\ gen' = g /\ over' = over \ {g} /\ forgot' = (g + 1)..top
    /\ st' = IF g \in cur THEN "ready" ELSE "lost"
    /\ UNCHANGED <<top, cur, n, of, rec, node, prov, backend, lossy, out>>
\* A provider loses its record of ended names. Each volume's own record stays, and so
\* do the entries.
LoseRecord(p) ==
    /\ Forgets /\ p \notin lossy /\ lossy' = lossy \cup {p}
    /\ dead' = {x \in dead : x[1] # p} /\ dead' # dead
    /\ UNCHANGED <<host, n, of, rec, node, fen, settled, repl, backend, restored, forgot, out>>

Effect(c) ==
    /\ c \in sent /\ sent' = IF Copies THEN sent ELSE sent \ {c}
    /\ blk' = IF c[1] = "add" THEN blk \cup {c[2]} ELSE blk \ {c[2]}
    /\ UNCHANGED <<host, n, of, rec, node, prov, odd>>
\* The volume gets its next writer, once its host settled it, or its entry was read back.
Replace(a) ==
    /\ a \in 1..n \ repl /\ repl' = repl \cup {a}
    /\ \/ a \in settled \cup out
       \/ a \in fen /\ Addr(a) \in blk
       \/ Mut("replaceBeforeListed") /\ a \in fen
       \/ Mut("endedIsEnough") /\ <<P(a), rec[a]>> \in dead
       \/ Mut("grantBeforeRecord") /\ a \in fen /\ rec[a] = 0
    /\ UNCHANGED <<host, n, of, rec, node, dead, fen, settled, backend, odd>>

NewName == top < MaxGen /\ top' = top + 1 /\ gen' = top + 1
\* A host that works has a new name before anything else in a new boot.
Reboot ==
    /\ map' = [a \in Atts |-> "none"]
    /\ late' = late \cup {a \in Atts : map[a] # "none"}
    /\ IF st = "ready" THEN NewName /\ cur' = {top + 1} ELSE UNCHANGED <<gen, top>> /\ cur' = {}
    /\ UNCHANGED <<st, over, n, of, rec, prov, backend, odd>>
\* An unclean restart without a Fence: the plugin of the new boot says in the release
\* of a volume that its generation is over, by its name, never "the host".
Release(a) ==
    LET s == IF Mut("deadNamesTheHost") THEN gen ELSE of[a] IN
    /\ a \in Open \ fen /\ rec[a] = of[a] /\ of[a] \notin cur
    /\ dead' = dead \cup {<<P(a), s>>}
    /\ IF Mut("closeWithoutEntry")
       THEN settled' = settled \cup {a} /\ UNCHANGED <<fen, sent>>
       ELSE UNCHANGED settled /\ Cut(a)
    /\ UNCHANGED <<host, n, of, rec, node, repl, blk, odd>>

\* The host is back and its generation is over, or was of another boot.
Return ==
    /\ st = "lost" /\ (gen \in over \/ gen \notin cur)
    /\ st' = "rejoining"
    /\ UNCHANGED <<gen, over, top, cur, n, of, rec, node, prov, backend, odd>>
\* A provider refuses the generation that the host works under: that is the proof
\* that it is over, also without a word of the cell.
Refused(p) ==
    /\ st = "ready" /\ <<p, gen>> \in dead /\ ~Mut("ignoreRefusal")
    /\ st' = "rejoining" /\ over' = over \cup {gen}
    /\ UNCHANGED <<gen, top, cur, n, of, rec, node, prov, backend, odd>>
\* The host let go of everything old, takes a new name and gets work again. Mutation
\* liftAndReuse is the design before: it keeps its name, and the blocks are lifted.
Rejoin ==
    /\ st = "rejoining" /\ st' = "ready"
    /\ (\A a \in Atts : map[a] = "none") \/ Mut("readyUnclean")
    /\ IF Mut("liftAndReuse")
       THEN /\ sent' = sent \cup {<<"rm", Addr(a)>> : a \in fen} /\ dead' = {}
            /\ over' = over \ {gen} /\ UNCHANGED <<gen, top, cur>>
       ELSE /\ IF Mut("keepGeneration") THEN UNCHANGED <<gen, top, cur>>
               ELSE NewName /\ cur' = cur \cup {top + 1}
            /\ UNCHANGED <<over, sent, dead>>
    /\ UNCHANGED <<n, of, rec, node, fen, settled, repl, blk, odd>>

\* An operator removes an entry, on evidence that no client of the attachment is left.
\* Its user is deleted first, so none comes back.
OperatorRemoves(a) ==
    /\ Operator /\ a \in fen \ out /\ Addr(a) \in blk
    /\ map[a] = "none" /\ a \notin late
    /\ out' = out \cup {a} /\ sent' = sent \cup {<<"rm", Addr(a)>>}
    /\ UNCHANGED <<host, n, of, rec, node, prov, blk, restored, forgot, lossy>>

Next ==
    \/ Lose \/ End \/ ClearLoss \/ Return \/ Reboot \/ Rejoin
    \/ \E g \in Gens : Issue(g) \/ Restore(g)
    \/ \E p \in Provs : Refused(p) \/ LoseRecord(p)
    \/ \E a \in Atts :
        \/ Effect(<<"add", a>>) \/ Effect(<<"rm", a>>) \/ OperatorRemoves(a)
        \/ Stage(a) \/ Clean(a) \/ Settle(a) \/ Replace(a)
        \/ LoseCell(a) \/ Rely(a) \/ Release(a)
        \/ \E g \in 0..MaxGen : Fence(g, a)
Fairness ==
    /\ WF_vars(Return) /\ SF_vars(Rejoin)
    /\ \A p \in Provs : WF_vars(Refused(p))
    /\ \A a \in Atts :
        /\ \A g \in Gens : WF_vars(g \notin forgot /\ Fence(g, a))   \* a caller names what its grants say
        /\ WF_vars(<<"add", a>> \in sent /\ a \notin blk /\ Effect(<<"add", a>>))
        /\ WF_vars(Clean(a)) /\ WF_vars(Replace(a))
Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
Usable(g) == \A p \in Provs : <<p, g>> \notin dead
\* No old client writes beside the next writer.
NoOldWriter == \A a \in repl : ~CanWrite(a)
\* No provider refuses the generation a host works under. Not so if the cell was lost or
\* restored: nobody asked it, or it forgot. Then Renews holds.
ReadyCanWrite == st = "ready" => Usable(gen)
\* A new name is refused by nobody, so a refusal costs one name and never repeats.
FreshIsUsable == \A g \in Gens : g > top => Usable(g)
\* The end of a generation, or the Fence of another volume, cuts off nobody by itself.
OnlyItsOwn == \A a \in 1..n : a \notin fen => Addr(a) \notin blk
\* Only an operator takes an entry away.
OnlyOperator == [][blk \ blk' \subseteq {Addr(a) : a \in out}]_vars
\* A fenced volume always gets its next writer, and needs no operator for it.
Replaced == \A a \in Atts : (a \in fen) ~> (a \in repl)
\* What the host had under a name that is over is closed without an operator, unless the
\* cell was restored and does not know the name. Then the host has to come back and say
\* so, or an operator decides (ClosedAlways fails).
Bound(a) == a \in 1..n /\ rec[a] # 0 /\ Over(rec[a])
Closed == \A a \in Atts : Bound(a) ~> (a \in repl \cup settled \cup out \/ rec[a] \in forgot \/ ~Over(rec[a]))
ClosedAlways == \A a \in Atts : Bound(a) ~> (a \in repl \cup settled \cup out \/ ~Over(rec[a]))
\* A host that is back gets work again, or is lost again.
Rejoins == (st = "rejoining") ~> (st # "rejoining" \/ top = MaxGen)
\* A host whose generation is refused does not stay with it.
Renews == (st = "ready" /\ ~Usable(gen)) ~> (st # "ready" \/ Usable(gen))
\* For the check that the weaker promise is what the model has: a client of an ended
\* generation writes on, while another volume of it has its next writer.
OthersOut == ~(\E a, b \in Atts : a \in repl /\ a \notin settled /\ rec[a] = rec[b] /\ <<P(b), rec[b]>> \in dead /\ CanWrite(b))
=============================================================================
