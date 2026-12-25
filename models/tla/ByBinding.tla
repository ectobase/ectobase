----------------------------- MODULE ByBinding -----------------------------
(***************************************************************************)
(* One volume at a provider that keeps no record of ended generations (M5  *)
(* plan 10.22). Its record of the volume has the bindings: attachments,    *)
(* here their epochs, each bound to a host's generation at a revision. A   *)
(* binding has a credential and an address of its own. "bs" is its history *)
(* in order; the real record keeps the last binding of each attachment.    *)
(*                                                                         *)
(* A binding is over once its host let go of it cleanly, or once the entry *)
(* for its address was recorded, made and read back. Nothing else is asked:*)
(* not whether a host is lost, nor whether a generation has ended.         *)
(*                                                                         *)
(* The adversary: every call may come from anybody, late or again. So      *)
(* Authorize names any host, any boot up to the present one and any        *)
(* revision, as a restored cell or a late command does. A Fence comes at   *)
(* any time, for a host that works too. Requests of a client that is gone  *)
(* may still arrive. The plugin's record may go with a reboot. Two         *)
(* volumes' attachments may have one address (Collide).                    *)
(*                                                                         *)
(* "may" are the clients that may write, or whose requests may still       *)
(* arrive: <<binding, boot of the host>>. It shrinks only when a host lets *)
(* go, and when an entry was read back. An entry goes only on evidence     *)
(* that no client is left, an operator's or the host's, so nothing of a   *)
(* binding that is cut is followed any further. A lost host, a failed      *)
(* flush, an early arrival, and a word on a binding that is being cut only *)
(* take steps away, so the safety runs need none of them.                  *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Hosts, MaxBoot, MaxE, MaxR,
    MaxB,       \* bindings in all
    Live,       \* a caller that does its work, for liveness; else anybody
    Restores,   \* with Live: the cell forgets what it granted
    Mutation
ASSUME Mutation \in {"none",
    "beforeReadBack",         \* a binding is over once its entry is recorded
    "staleRevision",          \* an older revision replaces a newer one
    "perAttachment",          \* a rebind does not end the binding before
    "overWithoutEntry",       \* GENERATION_OVER ends a binding without an entry
    "generationNotCompared",  \* the same revision for another boot of the host is the same binding
    "stageAnyBoot",           \* the host stages a binding made for another boot
    "grantBeforeRecord",      \* the credential goes out before the record, and the call dies between
    "unnamedClient",          \* a client does not state the address, so no entry stops it
    "reuseAddress"}           \* the bindings of the volume have one address
Mut(x) == Mutation = x
Sym == Permutations(Hosts)
I == 1..MaxB

VARIABLES
    boot,   \* per host
    down,   \* the hosts that are lost (Live)
    bs,     \* the bindings: epoch e, revision r, host h, its boot g, mode m, w: it has the right to
            \* write, st: "open" | "cutting" (its entry is on record) | "cut" (and read back) |
            \* "released" (by its host) | "unrecorded" (grantBeforeRecord: the provider has none)
    wm,     \* fenced up to this epoch
    may,    \* clients that may still write
    used,   \* per binding, the boot that staged it last by the plugin's record; 0: none
    lost,   \* bindings that the plugin's record forgot
    said,   \* the host's word on each binding, kept and shown at any time
    blk,    \* the bindings, neither cut nor released, whose address is on the blocklist
    known, want   \* Live: the bindings core knows of; it wants the volume free
vars == <<boot, down, bs, wm, may, used, lost, said, blk, known, want>>
B == 1..Len(bs)

Init == /\ boot = [h \in Hosts |-> 1] /\ down = {} /\ bs = <<>> /\ wm = 0 /\ may = {}
        /\ used = [i \in I |-> 0] /\ lost = {} /\ said = [i \in I |-> "no"] /\ blk = {}
        /\ known = {} /\ want = FALSE

Done(i) == bs[i].st \in {"released", "cut"}
Over(i) == Done(i) \/ (Mut("beforeReadBack") /\ bs[i].st = "cutting") \/ bs[i].st = "unrecorded"
\* The provider's calls. It cannot tell whether boot g of a host is over.
Authorize(e, r, h, g, m) ==
    /\ Len(bs) < MaxB /\ e > wm /\ g <= boot[h]
    /\ Live => h \notin down /\ g = boot[h] /\ ~want
    /\ \A i \in B : bs[i].w => bs[i].e <= e
    /\ \A i \in B : bs[i].e = e => /\ r > bs[i].r \/ Mut("staleRevision")
                                   /\ bs[i].m = m
                                   /\ Over(i) \/ Mut("perAttachment")
    /\ m = "active" => \A i \in B : bs[i].w /\ bs[i].e < e => Over(i)
    /\ bs' = Append(bs, [e |-> e, r |-> r, h |-> h, g |-> g, m |-> m, w |-> m = "active",
                       st |-> IF Mut("grantBeforeRecord") THEN "unrecorded" ELSE "open"])
    /\ known' = known \cup {Len(bs) + 1}
    /\ UNCHANGED <<boot, down, wm, may, used, lost, said, blk, want>>
\* A cell restored from a backup gives the host's next boot a revision that it used
\* before. The provider refuses it, for the binding on record is of another generation.
\* If it did not compare, the next boot would get the same credential and address.
SameRevision(i, g) ==
    /\ Mut("generationNotCompared") /\ i \in B /\ bs[i].st = "open" /\ bs[i].e > wm
    /\ g > bs[i].g /\ g <= boot[bs[i].h] /\ \A j \in B : bs[j].e = bs[i].e => bs[j].r <= bs[i].r
    /\ bs' = [bs EXCEPT ![i].g = g]
    /\ UNCHANGED <<boot, down, wm, may, used, lost, said, blk, known, want>>
Promote(i) ==
    /\ i \in B /\ bs[i].m = "target" /\ ~bs[i].w /\ bs[i].st = "open" /\ bs[i].e > wm
    /\ \A j \in B : bs[j].e = bs[i].e => bs[j].r <= bs[i].r
    /\ \A j \in B : bs[j].w => bs[j].e < bs[i].e /\ Over(j)
    /\ bs' = [bs EXCEPT ![i].w = TRUE]
    /\ UNCHANGED <<boot, down, wm, may, used, lost, said, blk, known, want>>
\* Unpublish, or the first half of a rebind, on the host's word. CUT_OFF counts only if the
\* address is on the blocklist, whosever entry it is; the binding gets one of its own.
Release(i) ==
    /\ i \in B /\ bs[i].st = "open"
    /\ \/ said[i] \in {"flushed", "never"} /\ bs' = [bs EXCEPT ![i].st = "released"]
       \/ said[i] = "over" /\ bs' = [bs EXCEPT ![i].st = IF Mut("overWithoutEntry") THEN "released" ELSE "cutting"]
       \/ said[i] = "cutoff" /\ i \in blk /\ bs' = [bs EXCEPT ![i].st = "cutting"]
    /\ said' = [said EXCEPT ![i] = "no"]
    /\ IF Done(i)' THEN lost' = lost \ {i} /\ blk' = blk \ {i} ELSE UNCHANGED <<lost, blk>>
    /\ UNCHANGED <<boot, down, wm, may, used, known, want>>
Fence(u) ==
    /\ u > wm /\ wm' = u
    /\ bs' = [i \in B |-> IF bs[i].e <= u /\ bs[i].st = "open" /\ bs[i].w THEN [bs[i] EXCEPT !.st = "cutting"] ELSE bs[i]]
    /\ UNCHANGED <<boot, down, may, used, lost, said, blk, known, want>>
\* The entry. A call that dies in between is repeated.
Add(i) == /\ i \in B /\ bs[i].st = "cutting" /\ i \notin blk
          /\ blk' = blk \cup {i} \cup (IF Mut("reuseAddress") THEN {j \in B : bs[j].st = "open"} ELSE {})
          /\ UNCHANGED <<boot, down, bs, wm, may, used, lost, said, known, want>>
ReadBack(i) == /\ i \in B /\ bs[i].st = "cutting" /\ i \in blk /\ bs' = [bs EXCEPT ![i].st = "cut"]
               /\ may' = (IF Mut("unnamedClient") THEN may ELSE {c \in may : c[1] # i}) /\ used' = (IF Mut("unnamedClient") THEN used ELSE [used EXCEPT ![i] = 0]) /\ lost' = lost \ {i}
               /\ said' = [said EXCEPT ![i] = "no"] /\ blk' = blk \ {i}
               /\ UNCHANGED <<boot, down, wm, known, want>>
\* The entry of another volume's attachment that has the same address, and its end. It
\* stays as long as this binding has it on record too.
Collide(i) == /\ ~Live /\ i \in B /\ i \notin blk /\ bs[i].st = "open" /\ blk' = blk \cup {i}
              /\ UNCHANGED <<boot, down, bs, wm, may, used, lost, said, known, want>>
CollisionEnds(i) == /\ ~Live /\ i \in blk /\ bs[i].st = "open" /\ blk' = blk \ {i}
                    /\ UNCHANGED <<boot, down, bs, wm, may, used, lost, said, known, want>>

\* The host. It stages only what is bound to its present boot: the computelet compares the
\* generation with that of its Host, which has the boot's id. The plugin compares too, but
\* only as long as it has its record. It asks no provider, so also a fenced binding is
\* staged. The user of a released one is deleted. A plugin that lost its record may stage
\* what it had let go of.
Stage(i) ==
    /\ i \in B /\ bs[i].h \notin down /\ ~Done(i)
    /\ bs[i].g = boot[bs[i].h] \/ Mut("stageAnyBoot")
    /\ (used[i] = 0 /\ said[i] = "no") \/ i \in lost
    /\ used' = [used EXCEPT ![i] = boot[bs[i].h]] /\ lost' = lost \ {i}
    /\ may' = may \cup {<<i, boot[bs[i].h]>>}
    /\ UNCHANGED <<boot, down, bs, wm, said, blk, known, want>>
Reboot(h) ==
    /\ boot[h] < MaxBoot /\ boot' = [boot EXCEPT ![h] = @ + 1] /\ down' = down \ {h}
    /\ lost' \in {lost} \cup (IF Live THEN {} ELSE {lost \cup {i \in B : bs[i].h = h /\ ~Done(i)}})
    /\ UNCHANGED <<bs, wm, may, used, said, blk, known, want>>
Die(h) == /\ Live /\ h \notin down /\ down' = down \cup {h}
          /\ UNCHANGED <<boot, bs, wm, may, used, lost, said, blk, known, want>>
\* "flushed": every client is gone and every request answered. "over": the plugin's own
\* record is of an earlier boot; nobody knows of its requests.
Say(i) ==
    /\ i \in B \ lost /\ said[i] = "no" /\ bs[i].h \notin down /\ bs[i].st = "open"
    /\ LET now == boot[bs[i].h]
           word == IF used[i] = 0 THEN "never" ELSE IF used[i] < now THEN "over" ELSE IF i \in blk THEN "cutoff" ELSE "flushed"
       IN /\ said' = [said EXCEPT ![i] = word]
          /\ may' = IF word = "flushed" THEN may \ {<<i, now>>} ELSE may
    /\ UNCHANGED <<boot, down, bs, wm, used, lost, blk, known, want>>

\* Core, for liveness: it releases or fences what it knows of.
Forget == /\ Restores /\ known # {} /\ known' = {} /\ UNCHANGED <<boot, down, bs, wm, may, used, lost, said, blk, want>>
Want == /\ Live /\ bs # <<>> /\ ~want /\ want' = TRUE /\ UNCHANGED <<boot, down, bs, wm, may, used, lost, said, blk, known>>
CoreFence(i) == want /\ i \in known /\ i \in B /\ bs[i].h \in down /\ Fence(bs[i].e)
CoreRelease(i) == want /\ i \in known /\ Release(i)

Next == \/ \E e \in 1..MaxE, r \in 1..MaxR, h \in Hosts, g \in 1..MaxBoot, m \in {"active", "target"} : Authorize(e, r, h, g, m)
        \/ \E i \in I : \/ Promote(i) \/ Add(i) \/ ReadBack(i) \/ Collide(i) \/ CollisionEnds(i)
                        \/ Stage(i) \/ Say(i) \/ \E g \in 1..MaxBoot : SameRevision(i, g)
                        \/ IF Live THEN CoreRelease(i) \/ CoreFence(i) ELSE Release(i)
        \/ \E h \in Hosts : Reboot(h) \/ Die(h)
        \/ ~Live /\ \E u \in 1..MaxE : Fence(u)
        \/ Forget \/ Want
Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ \A i \in I : /\ WF_vars(want /\ Say(i)) /\ WF_vars(CoreRelease(i)) /\ WF_vars(CoreFence(i))
                                 /\ WF_vars(Add(i)) /\ WF_vars(ReadBack(i))

Writes(c) == (c[1] \notin blk \/ Mut("unnamedClient")) /\ bs[c[1]].w
\* Once a later holder has the right to write, no client of one before it writes. Of two
\* bindings of one epoch the higher revision is later; else the one that was made later.
Before(i, j) == \/ bs[i].e < bs[j].e
                \/ bs[i].e = bs[j].e /\ (bs[i].r < bs[j].r \/ (bs[i].r = bs[j].r /\ i < j))
OneWriter == \A c \in may : Writes(c) => \A j \in B : bs[j].w => ~Before(c[1], j)
\* Once a later boot of the host uses a binding, no request of an earlier one arrives.
OneBoot == \A c \in may : Writes(c) => c[2] = used[c[1]]
\* The end of a binding cuts off no other one of the volume.
OnlyItsOwn == [][\A i \in B : i \in blk' \ blk => bs[i].st = "cutting" \/ Collide(i)]_vars
\* The next holder is never kept out for good.
NextGetsIn == want ~> (\A i \in B : bs[i].w => Over(i))
=============================================================================
