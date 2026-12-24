--------------------------- MODULE WriterHandoff ---------------------------
(***************************************************************************)
(* Effective storage writer authority across live migration hops, modelled *)
(* separately from guest execution ([af] §4.24, §4.25). One Machine with    *)
(* Volumes migrates hop by hop: hop 0 on h1, hop 1 on h2, hop 2 on h3,     *)
(* hop 3 back on h1 (A -> B -> C -> A). Every hop k has its own attachment *)
(* epoch, its own CephX user per volume (caps), and its own krbd client    *)
(* instance per volume (blocklisted per instance).                         *)
(*                                                                         *)
(* The four irreversible milestones are separate actions:                  *)
(*   SourceSuccess   source migration success: ends ordinary rollback;     *)
(*   Commit          central's epoch commit: logical ownership;            *)
(*   Verify .. Grant the storage handoff, per volume: the old writer is    *)
(*                   excluded for good, then the destination authorized;   *)
(*   RuntimePromote  permits execution.                                    *)
(*                                                                         *)
(* The Ceph handoff (approved for qualification):                          *)
(*  - the target is staged without write authority: read-only caps, a     *)
(*    read-only map (no lock, no watch);                                   *)
(*  - VolumeRuntime.Promote (central): persist the intent; blocklist the   *)
(*    old sessions and read the blocklist back; revoke the old            *)
(*    credentials; break the lock only if the verified old holder owns    *)
(*    it; grant the destination write (caps);                             *)
(*  - VolumePlugin.Promote (node): map rw -o exclusive, swap the dm table;*)
(*  - MachineRuntime.Promote: only after every volume and the network.     *)
(*                                                                         *)
(* krbd has no blocklist latch: a client whose entry is gone writes again, *)
(* whatever its user's caps and whoever holds the exclusive lock. Its      *)
(* delayed writes land unless it is blocklisted when they arrive.          *)
(*                                                                         *)
(* Handover = "signed" (M5 plan 10.20; the retirement design 3.2): the     *)
(* source lets go and its host's plugin signs that it did. Its steps:      *)
(* Freeze, Success, then per volume Refuse (first), Flush, Unmap,          *)
(* Sign; the provider's TakeStatement stands in for Intent .. Revoke, and  *)
(* no blocklist entry is made. Every plugin step reads only durable state  *)
(* and the kernel's, so a restart between two steps changes nothing; a     *)
(* restart during the flush leaves its outcome "unsure". No statement by   *)
(* the deadline (any time after the commit): Intent .. Grant, a Fence.     *)
(* The gate on the target's host (Decide; contracts 13.7, 13.15) decides   *)
(* once, before any plugin's Promote, and records it first: the memory     *)
(* resumes only if every acknowledged write is at the OSDs; otherwise      *)
(* ColdStart boots from the disk, as after a crash.                        *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS
    Volumes,      \* e.g. {"v1", "v2"}
    NHops,        \* 1..3: the number of migration hops
    Faults,       \* budget of fault actions
    FaultKinds,   \* subset of FaultSet
    FenceMode,    \* "evidence" (the fix), "expiry" (today's provider), "renew"
    Handover,     \* "fence" ([af] 4.24), "signed" (M5 plan 10.20: the source lets go and signs)
    Order,        \* when the source may let go: "afterFreeze", "afterSuccess", "afterCommit"
    Durable,      \* the volumes whose acknowledged writes are at the OSDs (README)
    Drained,      \* the volumes whose runtime has no request on its way when the migration succeeds
    Refusal,      \* what refuses to stage an attachment after a reboot of its host, where its plugin
                  \* knows nothing of it any more: "name", its generation's, or "nothing"
    Mutation      \* "none", or one check dropped (README, mutations)

FaultSet == {"partition", "providerDown", "oobRemove", "reboot", "reuse", "remap",
             "flushFail", "cancel", "targetLoss", "lie", "unknown",
             "deadline", "drop"}  \* these two are switches, not counted in Faults
MutationSet == {"none", "signWithoutRefusal", "acceptOtherEpoch", "acceptOtherVolume",
                "trustCarrier", "acceptUnsure", "resumeUnsure", "retryFlush", "releaseBlocks",
                "unknownIsComplete", "durableExcusesUnknown", "anyIsComplete",
                "grantBeforeCommit", "liftOnAnySign", "stageReadWrite", "skipVerify", "noRevoke", "breakAnyLock",
                "partialResume", "incarnationIsEvidence", "hostWideBlocklist"}
ASSUME NHops \in 1..3 /\ FaultKinds \subseteq FaultSet
ASSUME FenceMode \in {"evidence", "expiry", "renew"} /\ Mutation \in MutationSet
ASSUME Handover \in {"fence", "signed"} /\ Order \in {"afterFreeze", "afterSuccess", "afterCommit"}
ASSUME Durable \subseteq Volumes /\ Drained \subseteq Volumes /\ Refusal \in {"name", "nothing"}
S == Handover = "signed"

Hops == 0..NHops
Hosts == {"h1", "h2", "h3"}
HostOf(k) == IF k \in {0, 3} THEN "h1" ELSE IF k = 1 THEN "h2" ELSE "h3"
None == -1
NoLock == [k |-> None, r |-> 0]

VARIABLES
    cur,     \* the hop whose guest holds execution (the last promoted)
    g,       \* per hop: the guest: "none" | "awaiting" | "paused" | "running" | "frozen"
    owner,   \* central's committed epoch (a hop)
    net,     \* the hop that holds the network identity
    m,       \* per hop, volume: its krbd client: "none" | "ro" | "rw"
    rm,      \* per hop, volume: a second rw instance mapped by the old node (remap)
    infl,    \* per hop, volume: a write of the client in flight (delayed I/O)
    caps,    \* per hop, volume: the attachment user's caps: "none" | "ro" | "rw"
    mi,      \* per hop: the host incarnation its clients were mapped under
    bl,      \* per volume: the hops whose client Ceph has blocklisted
    blq,     \* per volume: blocklist additions requested, not yet applied
    obl,     \* per volume: the provider's durable fence obligations (hops)
    lock,    \* per volume: the exclusive lock's holder [k, r] or NoLock
    auth,    \* per volume: the provider's durable record of the authorized writer
    hs,      \* per volume: the current handoff's step
    old,     \* per volume: the verified old holder of the current handoff
    part,    \* per host: partitioned from the cluster
    inc,     \* per host: its incarnation
    down,    \* the storage provider (central) is down
    stale,   \* a write landed from a client that was not the authorized writer
    stm,     \* the statements ever signed: [k, v, fl]; anybody may show one at any time
    ref,     \* per hop, volume: its plugin refuses to stage it again
    fl,      \* per hop, volume: the source's flush: "no" | "ok" | "unsure"
    dirty,   \* per volume: a write acknowledged to the guest is not at the OSDs
    con,     \* per volume: how the source ended, as the provider answers the Promote:
             \* "flushed", "unknown" (the last writer was not the source), or "no"
    gate,    \* per hop: what its host decided and recorded: "none" | "memory" | "disk"
    pend,    \* per volume: the guest's memory waits for a request only the source had
    hung,    \* a guest's memory went on that waits for such a request
    dl,      \* the <<volume, hop>> fenced because the deadline passed
    lost,    \* a guest's memory went on without a write that was acknowledged to it, or
             \* over a volume that another than the source wrote last
    budget

dec == <<gate, pend, hung>>
sig == <<stm, ref, fl, dirty, con, dl, lost, dec>>
vars == <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
          part, inc, down, stale, budget, sig>>

Init ==
    /\ cur = 0 /\ owner = 0 /\ net = 0
    /\ g = [k \in Hops |-> IF k = 0 THEN "running" ELSE "none"]
    /\ m = [k \in Hops |-> [v \in Volumes |-> IF k = 0 THEN "rw" ELSE "none"]]
    /\ rm = [k \in Hops |-> [v \in Volumes |-> FALSE]]
    /\ infl = [k \in Hops |-> [v \in Volumes |-> FALSE]]
    /\ caps = [k \in Hops |-> [v \in Volumes |-> IF k = 0 THEN "rw" ELSE "none"]]
    /\ mi = [k \in Hops |-> 1]
    /\ bl = [v \in Volumes |-> {}] /\ blq = [v \in Volumes |-> {}] /\ obl = [v \in Volumes |-> {}]
    /\ lock = [v \in Volumes |-> [k |-> 0, r |-> 0]]
    /\ auth = [v \in Volumes |-> 0]
    /\ hs = [v \in Volumes |-> "idle"] /\ old = [v \in Volumes |-> None]
    /\ part = [h \in Hosts |-> FALSE] /\ inc = [h \in Hosts |-> 1]
    /\ down = FALSE /\ stale = FALSE /\ budget = Faults
    /\ stm = {} /\ dl = {} /\ lost = FALSE
    /\ ref = [k \in Hops |-> [v \in Volumes |-> FALSE]]
    /\ fl = [k \in Hops |-> [v \in Volumes |-> "no"]]
    /\ dirty = [v \in Volumes |-> FALSE] /\ con = [v \in Volumes |-> "no"]
    /\ gate = [k \in Hops |-> "none"] /\ pend = [v \in Volumes |-> FALSE] /\ hung = FALSE

Fault(f) == f \in FaultKinds /\ budget > 0 /\ budget' = budget - 1
Nx == cur + 1

\* Effective write authority: a client that is mapped read-write, or has a
\* write in flight, and is not blocklisted (no latch: caps and the lock do
\* not matter); a remapped instance is a new client nobody blocklisted.
Writers(v) ==
    {[k |-> k, r |-> 0] : k \in {j \in Hops : (m[j][v] = "rw" \/ infl[j][v]) /\ j \notin bl[v]}}
    \cup {[k |-> k, r |-> 1] : k \in {j \in Hops : rm[j][v]}}

-----------------------------------------------------------------------------
(* The migration hop and its milestones.                                    *)
Stage ==
    /\ Nx \in Hops /\ g[cur] = "running" /\ g[Nx] = "none" /\ ~down
    /\ g' = [g EXCEPT ![Nx] = "awaiting"]
    \* today's provider (stageReadWrite): a normal read-write map, no -o exclusive
    /\ m' = [m EXCEPT ![Nx] = [v \in Volumes |-> IF Mutation = "stageReadWrite" THEN "rw" ELSE "ro"]]
    /\ caps' = [caps EXCEPT ![Nx] = [v \in Volumes |-> IF Mutation = "stageReadWrite" THEN "rw" ELSE "ro"]]
    /\ mi' = [mi EXCEPT ![Nx] = inc[HostOf(Nx)]]
    /\ UNCHANGED <<cur, owner, net, rm, infl, bl, blq, obl, lock, auth, hs, old, part, inc, down, stale, budget, sig>>

\* Milestone 1: the source is frozen for good, the target holds the guest paused.
SourceSuccess ==
    /\ ~S /\ Nx \in Hops /\ g[Nx] = "awaiting" /\ g[cur] = "running"
    /\ g' = [g EXCEPT ![cur] = "frozen", ![Nx] = "paused"]
    /\ UNCHANGED <<cur, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget, sig>>

\* Signed: the freeze and the success are two steps, because until the success
\* the migration can fail and the source's guest goes on (Cancel). The success
\* is final: the source never runs again (Migration.tla, the point of no return).
Freeze ==
    /\ S /\ Nx \in Hops /\ g[Nx] = "awaiting" /\ g[cur] = "running"
    /\ g' = [g EXCEPT ![cur] = "halted"]
    /\ UNCHANGED <<cur, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget, sig>>
Success ==
    /\ S /\ Nx \in Hops /\ g[Nx] = "awaiting" /\ g[cur] = "halted"
    /\ \A v \in Drained : ~infl[cur][v]
    /\ g' = [g EXCEPT ![cur] = "frozen", ![Nx] = "paused"]
    /\ pend' = [v \in Volumes |-> infl[cur][v]]
    /\ UNCHANGED <<cur, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget, stm, ref, fl, dirty, con, dl, lost, gate, hung>>
Cancel ==
    /\ S /\ Fault("cancel") /\ g[cur] = "halted"
    /\ g' = [g EXCEPT ![cur] = "running"]
    /\ UNCHANGED <<cur, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, sig>>
\* The target's paused guest dies: its memory is gone, a crash.
TargetLoss ==
    /\ S /\ Nx \in Hops /\ Fault("targetLoss") /\ g[Nx] = "paused"
    /\ g' = [g EXCEPT ![Nx] = "dead"]
    /\ UNCHANGED <<cur, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, sig>>
\* A carrier reports a success that did not happen.
LieCommit ==
    /\ S /\ Nx \in Hops /\ Fault("lie") /\ g[Nx] = "awaiting" /\ owner = cur
    /\ owner' = Nx
    /\ UNCHANGED <<cur, g, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, sig>>

\* Milestone 2: central commits the target epoch (after a TargetLoss: the
\* recovery's epoch, for a cold start).
Commit ==
    /\ Nx \in Hops /\ g[Nx] \in {"paused", "dead"} /\ owner = cur
    /\ owner' = Nx
    /\ UNCHANGED <<cur, g, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget, sig>>

\* Milestone 3, per volume (VolumeRuntime.Promote, central; each step idempotent).
Intent(v) ==
    /\ owner = Nx /\ hs[v] = "idle" /\ ~down
    /\ S => "deadline" \in FaultKinds   \* the deadline may pass at any time
    /\ hs' = [hs EXCEPT ![v] = "intent"] /\ old' = [old EXCEPT ![v] = auth[v]]
    /\ dl' = IF S THEN dl \cup {<<v, auth[v]>>} ELSE dl
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth,
                   part, inc, down, stale, budget, stm, ref, fl, dirty, con, lost, dec>>

\* Signed: what the provider checks of a statement somebody shows it.
Shown(v) ==
    \/ Mutation = "trustCarrier"
    \/ \E s \in stm : /\ (s.k = auth[v] \/ Mutation = "acceptOtherEpoch")
                     /\ (s.v = v \/ Mutation = "acceptOtherVolume")
                     /\ (s.fl = "ok" \/ Mutation = "acceptUnsure")
\* The release: the holder goes in the same write; the lock is free or the
\* released client's; its user is deleted later (LateRevoke), outside the pause.
TakeStatement(v) ==
    /\ S /\ Nx \in Hops /\ hs[v] = "idle" /\ ~down /\ Shown(v)
    /\ owner = Nx \/ Mutation = "grantBeforeCommit"
    /\ hs' = [hs EXCEPT ![v] = "revoked"] /\ old' = [old EXCEPT ![v] = auth[v]]
    /\ auth' = [auth EXCEPT ![v] = None] /\ con' = [con EXCEPT ![v] = "flushed"]
    /\ blq' = IF Mutation = "releaseBlocks" THEN [blq EXCEPT ![v] = @ \cup {auth[v]}] ELSE blq
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, obl, lock,
                   part, inc, down, stale, budget, stm, ref, fl, dirty, dl, lost, dec>>
\* A statement that comes after the Fence began still says that the flush
\* succeeded, up to the answer of the Promote (Grant): that answer is written
\* once, and what comes later changes nothing.
Handing(v) == hs[v] \in {"intent", "adding", "excluded", "revoked", "lockfree"}
Learn(v) ==
    /\ S /\ Handing(v) /\ ~down /\ con[v] = "no" /\ [k |-> old[v], v |-> v, fl |-> "ok"] \in stm
    /\ con' = [con EXCEPT ![v] = "flushed"]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget, stm, ref, fl, dirty, dl, lost, dec>>
\* The provider names as the last writer one that is not the source, or none:
\* what it says of that one says nothing of the source.
NotTheSource(v) ==
    /\ S /\ Handing(v) /\ con[v] # "unknown" /\ Fault("unknown")
    /\ con' = [con EXCEPT ![v] = "unknown"]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, stm, ref, fl, dirty, dl, lost, dec>>
LateRevoke(j, v) ==
    /\ S /\ ~down /\ j # auth[v] /\ caps[j][v] # "none" /\ \E s \in stm : s.k = j /\ s.v = v
    /\ caps' = [caps EXCEPT ![j][v] = "none"]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget, sig>>

BlTargets(v) ==
    IF Mutation = "hostWideBlocklist" THEN {j \in Hops : HostOf(j) = HostOf(old[v])} ELSE {old[v]}

BlAdd(v) ==
    /\ hs[v] = "intent" /\ ~down
    /\ blq' = [blq EXCEPT ![v] = @ \cup BlTargets(v)]
    /\ obl' = IF FenceMode = "expiry" THEN obl ELSE [obl EXCEPT ![v] = @ \cup BlTargets(v)]
    /\ hs' = [hs EXCEPT ![v] = "adding"]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, lock, auth, old,
                   part, inc, down, stale, budget, sig>>

\* Ceph applies a requested blocklist entry (the OSD map).
BlApply(v, j) ==
    /\ j \in blq[v]
    /\ blq' = [blq EXCEPT ![v] = @ \ {j}] /\ bl' = [bl EXCEPT ![v] = @ \cup {j}]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget, sig>>

\* Evidence that a client can no longer write: its map is gone (a source
\* retire, a reboot), with nothing remapped or in flight.
Evidence(j, v) ==
    \/ ~S /\ m[j][v] = "none" /\ ~rm[j][v] /\ ~infl[j][v]
    \/ Mutation = "incarnationIsEvidence" /\ inc[HostOf(j)] # mi[j]
    \* signed: only a statement that the flush succeeded; without that, a
    \* write may still be on its way after the unmap (Unmap)
    \/ S /\ [k |-> j, v |-> v, fl |-> "ok"] \in stm
\* Signed: what lifts an entry. After an unsure flush also: the OSDs have
\* dropped what the closed client had sent (README, abstractions).
LiftEvidence(j, v) ==
    IF ~S THEN Evidence(j, v)
    ELSE \/ Evidence(j, v)
         \/ ((\E s \in stm : s.k = j /\ s.v = v) /\ ~infl[j][v])
         \/ Mutation = "liftOnAnySign" /\ stm # {}

\* The blocklist is read back: the old writer is excluded (the irreversible
\* step). Evidence that it is gone (a reboot) also counts: its entry may
\* already have been released on that evidence.
Verify(v) ==
    /\ hs[v] = "adding" /\ ~down
    /\ \/ old[v] \in bl[v] \/ Evidence(old[v], v) \/ Mutation = "skipVerify"
       \/ S /\ old[v] \notin obl[v]   \* it was added and already lifted on evidence
    /\ hs' = [hs EXCEPT ![v] = "excluded"] /\ auth' = [auth EXCEPT ![v] = None]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, old,
                   part, inc, down, stale, budget, sig>>

Revoke(v) ==
    /\ hs[v] = "excluded" /\ ~down
    /\ caps' = IF Mutation = "noRevoke" THEN caps ELSE [caps EXCEPT ![old[v]][v] = "none"]
    /\ hs' = [hs EXCEPT ![v] = "revoked"]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, mi, bl, blq, obl, lock, auth, old,
                   part, inc, down, stale, budget, sig>>

\* Break the lock only if the verified old holder owns it; anyone else: fail.
BreakLock(v) ==
    /\ hs[v] = "revoked" /\ ~down
    /\ IF lock[v] \in {NoLock, [k |-> old[v], r |-> 0]} \/ Mutation = "breakAnyLock"
       THEN lock' = [lock EXCEPT ![v] = NoLock] /\ hs' = [hs EXCEPT ![v] = "lockfree"]
       ELSE UNCHANGED lock /\ hs' = [hs EXCEPT ![v] = "failed"]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, auth, old,
                   part, inc, down, stale, budget, sig>>

Grant(v) ==
    /\ hs[v] = "lockfree" /\ ~down
    /\ caps' = [caps EXCEPT ![Nx][v] = "rw"] /\ auth' = [auth EXCEPT ![v] = Nx]
    /\ hs' = [hs EXCEPT ![v] = "granted"]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, mi, bl, blq, obl, lock, old,
                   part, inc, down, stale, budget, sig>>

\* VolumePlugin.Promote (node): map rw -o exclusive (needs rw caps and a free
\* lock), swap the dm table onto it; the read-only map goes. Signed: behind the
\* gate. (After a decision for the disk, or a TargetLoss, these are the maps of
\* the recovery's epoch.)
NodePromote(v) ==
    /\ hs[v] = "granted" /\ caps[Nx][v] = "rw" /\ lock[v] = NoLock /\ ~part[HostOf(Nx)]
    /\ S => (gate[Nx] # "none" \/ g[Nx] = "dead")
    /\ m' = [m EXCEPT ![Nx][v] = "rw"] /\ lock' = [lock EXCEPT ![v] = [k |-> Nx, r |-> 0]]
    /\ hs' = [hs EXCEPT ![v] = "active"]
    /\ UNCHANGED <<cur, g, owner, net, rm, infl, caps, mi, bl, blq, obl, auth, old,
                   part, inc, down, stale, budget, sig>>

NetPromote ==
    /\ owner = Nx /\ net # Nx
    /\ net' = Nx
    /\ UNCHANGED <<cur, g, owner, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget, sig>>

\* The guest's memory matches the volume: the source wrote it last, and the disk
\* has every write acknowledged to the guest, as the source stated a flush that
\* succeeded, or its runtime writes through to the OSDs. The runtime's word is
\* about the source's writes alone: it says nothing of another last writer.
Settled(v) ==
    \/ con[v] = "flushed"
    \/ v \in Durable /\ (con[v] = "no" \/ Mutation = "durableExcusesUnknown")
    \/ Mutation = "unknownIsComplete" /\ con[v] = "unknown"
\* The gate of the target's host: every volume's Promote is answered, and no
\* plugin has promoted. One write to the host's journal; all that follows reads
\* it from there, so a restart in between changes nothing.
Decide ==
    /\ S /\ Nx \in Hops /\ g[Nx] = "paused" /\ gate[Nx] = "none" /\ owner = Nx
    /\ \A v \in Volumes : hs[v] = "granted"
    /\ gate' = [gate EXCEPT ![Nx] =
           IF \/ \A v \in Volumes : Settled(v)
              \/ Mutation = "anyIsComplete" /\ \E v \in Volumes : Settled(v)
              \/ Mutation = "resumeUnsure"
           THEN "memory" ELSE "disk"]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget, stm, ref, fl, dirty, con, dl, lost, pend, hung>>

\* Milestone 4: MachineRuntime.Promote, only after every volume and the network.
RuntimePromote ==
    /\ Nx \in Hops /\ owner = Nx /\ g[Nx] = "paused" /\ net = Nx
    /\ IF Mutation = "partialResume" THEN \E v \in Volumes : hs[v] = "active"
                                     ELSE \A v \in Volumes : hs[v] = "active"
    /\ S => gate[Nx] = "memory"
    /\ g' = [g EXCEPT ![Nx] = "running"] /\ cur' = Nx
    /\ hs' = [v \in Volumes |-> "idle"]
    /\ lost' = (lost \/ \E v \in Volumes : dirty[v] \/ con[v] = "unknown")
    /\ hung' = (hung \/ \E v \in Volumes : pend[v])
    /\ dirty' = [v \in Volumes |-> FALSE] /\ con' = [v \in Volumes |-> "no"]
    /\ pend' = [v \in Volumes |-> FALSE]
    /\ UNCHANGED <<owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, old,
                   part, inc, down, stale, budget, stm, ref, fl, dl, gate>>

\* The way out: central's recovery ends the paused guest, if there is one,
\* and boots the Machine from its disks, as after a crash. No memory goes on
\* that relies on a write the disk does not have.
ColdStart ==
    /\ S /\ Nx \in Hops /\ owner = Nx /\ net = Nx /\ \A v \in Volumes : hs[v] = "active"
    /\ g[Nx] = "dead" \/ (g[Nx] = "paused" /\ gate[Nx] = "disk")
    /\ g' = [g EXCEPT ![Nx] = "running"] /\ cur' = Nx
    /\ hs' = [v \in Volumes |-> "idle"]
    /\ dirty' = [v \in Volumes |-> FALSE] /\ con' = [v \in Volumes |-> "no"]
    /\ pend' = [v \in Volumes |-> FALSE]
    /\ UNCHANGED <<owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, old,
                   part, inc, down, stale, budget, stm, ref, fl, dl, lost, gate, hung>>

-----------------------------------------------------------------------------
(* Writes, retirement and fence release.                                    *)
Issue(k, v) ==
    /\ g[k] = "running" /\ m[k][v] = "rw" /\ ~infl[k][v] /\ fl[k][v] = "no"
    /\ infl' = [infl EXCEPT ![k][v] = TRUE]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget, sig>>

\* A write reaches the OSDs: rejected if its client is blocklisted, else it
\* lands (stale if the client is not the authorized writer).
Land(k, v) ==
    /\ infl[k][v] /\ ~part[HostOf(k)]
    /\ infl' = [infl EXCEPT ![k][v] = FALSE]
    /\ stale' = (stale \/ (k \notin bl[v] /\ auth[v] # k))
    /\ UNCHANGED <<cur, g, owner, net, m, rm, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, budget, sig>>

\* A remapped instance writes (its client is not the authorized writer).
RemapWrite(k, v) ==
    /\ rm[k][v] /\ ~part[HostOf(k)] /\ ~stale
    /\ stale' = TRUE
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, budget, sig>>

\* Signed: a cache acknowledges a write that is not at the OSDs yet.
CacheAck(v) ==
    /\ S /\ v \notin Durable /\ g[cur] = "running" /\ m[cur][v] = "rw" /\ fl[cur][v] = "no" /\ ~dirty[v]
    /\ dirty' = [dirty EXCEPT ![v] = TRUE]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget, stm, ref, fl, con, dl, lost, dec>>

\* When the source's plugin is asked to let go. A lying carrier asks any time.
MayLetGo(j) ==
    \/ j < cur
    \/ j = cur /\ "lie" \in FaultKinds
    \/ j = cur /\ Nx \in Hops /\ ((g[j] = "halted" /\ Order = "afterFreeze")
                                 \/ (g[j] = "frozen" /\ (owner = Nx \/ Order # "afterCommit")))
\* The refusal comes first: from here there is no way back.
Refuse(j, v) ==
    /\ S /\ MayLetGo(j) /\ ~ref[j][v] /\ Mutation # "signWithoutRefusal"
    /\ ref' = [ref EXCEPT ![j][v] = TRUE]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget, stm, fl, dirty, con, dl, lost, dec>>
Refused(j, v) == S /\ (ref[j][v] \/ (Mutation = "signWithoutRefusal" /\ MayLetGo(j)))
\* Suspend the dm device (waits for what is in flight) and flush. A flush
\* that failed is not repeated: the kernel reports a write-back error once,
\* and the next flush succeeds without the data (retryFlush). A volume that
\* never had a cache may repeat it.
Flush(j, v) ==
    /\ Refused(j, v) /\ m[j][v] = "rw" /\ ~part[HostOf(j)] /\ j \notin bl[v]
    /\ fl[j][v] = "no" \/ (fl[j][v] = "unsure" /\ (v \in Durable \/ Mutation = "retryFlush"))
    /\ fl' = [fl EXCEPT ![j][v] = "ok"] /\ infl' = [infl EXCEPT ![j][v] = FALSE]
    /\ stale' = (stale \/ (infl[j][v] /\ auth[v] # j))
    /\ dirty' = IF j = cur /\ fl[j][v] = "no" THEN [dirty EXCEPT ![v] = FALSE] ELSE dirty
    /\ UNCHANGED <<cur, g, owner, net, m, rm, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, budget, stm, ref, con, dl, lost, dec>>
\* It failed, or the plugin restarted before it recorded the outcome. A cut-off
\* client waits (krbd has no time limit of its own); a blocklisted one fails.
FlushFails(j, v) ==
    /\ Refused(j, v) /\ m[j][v] = "rw" /\ fl[j][v] = "no"
    /\ \/ (~part[HostOf(j)] /\ j \in bl[v] /\ UNCHANGED budget)
       \/ Fault("flushFail")
    /\ fl' = [fl EXCEPT ![j][v] = "unsure"]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, stm, ref, dirty, con, dl, lost, dec>>
\* The dm error table, then the unmap (forced after an unsure flush). It gives
\* the lock back if it can. A write already sent (infl) may still land.
Unmap(j, v) ==
    /\ Refused(j, v) /\ m[j][v] # "none" /\ fl[j][v] # "no"
    /\ m' = [m EXCEPT ![j][v] = "none"]
    /\ lock' = IF lock[v] = [k |-> j, r |-> 0] /\ ~part[HostOf(j)] /\ j \notin bl[v]
               THEN [lock EXCEPT ![v] = NoLock] ELSE lock
    /\ UNCHANGED <<cur, g, owner, net, rm, infl, caps, mi, bl, blq, obl, auth, hs, old,
                   part, inc, down, stale, budget, sig>>
\* The statement, for what the kernel's list shows is gone. After a reboot it is
\* "unsure", whatever was said before.
Says(j, v) == [k |-> j, v |-> v, fl |-> IF fl[j][v] = "ok" THEN "ok" ELSE "unsure"]
Sign(j, v) ==
    /\ Refused(j, v) /\ m[j][v] = "none" /\ ~rm[j][v] /\ Says(j, v) \notin stm
    /\ stm' = stm \cup {Says(j, v)}
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget, ref, fl, dirty, con, dl, lost, dec>>

\* Source retire: dm error table, then unmap (in-flight writes are aborted):
\* the evidence that the client can no longer write.
Retire(j, v) ==
    /\ ~S /\ j < cur /\ m[j][v] # "none" /\ ~part[HostOf(j)]
    /\ m' = [m EXCEPT ![j][v] = "none"] /\ infl' = [infl EXCEPT ![j][v] = FALSE]
    /\ UNCHANGED <<cur, g, owner, net, rm, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget, sig>>

\* Fixed (evidence, renew): a fence entry is released only on evidence, and
\* only once a pending addition of it has applied (else it leaks: finding S3).
Release(v, j) ==
    /\ FenceMode # "expiry" /\ ~down /\ j \in obl[v] /\ j \notin blq[v] /\ LiftEvidence(j, v)
    /\ obl' = [obl EXCEPT ![v] = @ \ {j}] /\ bl' = [bl EXCEPT ![v] = @ \ {j}]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, blq, lock, auth, hs, old,
                   part, inc, down, stale, budget, sig>>

\* The provider re-establishes an owed entry that is missing (and reports
\* the incident when it was removed out of band).
Reestablish(v, j) ==
    /\ FenceMode # "expiry" /\ ~down /\ j \in obl[v] \ (bl[v] \cup blq[v])
    /\ blq' = [blq EXCEPT ![v] = @ \cup {j}]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget, sig>>

\* An entry lapses. expiry (today): its derived duration passes while the
\* fenced host is partitioned or stalled. renew: entries are renewed while
\* the provider is up, so one lapses only during a provider outage longer
\* than the duration. evidence (the fix): entries never lapse.
Expire(v, j) ==
    /\ j \in bl[v]
    /\ \/ FenceMode = "expiry" /\ part[HostOf(j)]
       \/ FenceMode = "renew" /\ down
    /\ bl' = [bl EXCEPT ![v] = @ \ {j}]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget, sig>>

-----------------------------------------------------------------------------
(* Faults.                                                                  *)
OobRemove(v, j) ==
    /\ Fault("oobRemove") /\ j \in bl[v]
    /\ bl' = [bl EXCEPT ![v] = @ \ {j}]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, sig>>

Partition(h) ==
    /\ Fault("partition") /\ ~part[h]
    /\ part' = [part EXCEPT ![h] = TRUE]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   inc, down, stale, sig>>
\* Healing is the old client reconnecting: its delayed writes can land.
Heal(h) ==
    /\ part[h]
    /\ part' = [part EXCEPT ![h] = FALSE]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   inc, down, stale, budget, sig>>

ProviderDown ==
    /\ Fault("providerDown") /\ ~down
    /\ down' = TRUE
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, stale, sig>>
ProviderUp ==
    /\ down
    /\ down' = FALSE
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, stale, budget, sig>>

\* A host with no live guest reboots: its clients are gone (evidence). Signed: its
\* plugin forgets how each flush went and that it refused to stage the attachment.
Reboot(h) ==
    /\ Fault("reboot")
    /\ \A k \in Hops : HostOf(k) = h => g[k] \in {"none", "frozen"}
    /\ m' = [k \in Hops |-> IF HostOf(k) = h THEN [v \in Volumes |-> "none"] ELSE m[k]]
    /\ rm' = [k \in Hops |-> IF HostOf(k) = h THEN [v \in Volumes |-> FALSE] ELSE rm[k]]
    \* signed: what the client had already sent may still land
    /\ infl' = [k \in Hops |-> IF HostOf(k) = h /\ ~S THEN [v \in Volumes |-> FALSE] ELSE infl[k]]
    /\ ref' = [k \in Hops |-> IF HostOf(k) = h /\ g[k] = "frozen"
                              THEN [v \in Volumes |-> S /\ Refusal = "name"] ELSE ref[k]]
    /\ fl' = [k \in Hops |-> IF S /\ HostOf(k) = h /\ g[k] = "frozen"
                             THEN [v \in Volumes |-> "unsure"] ELSE fl[k]]
    /\ UNCHANGED <<cur, g, owner, net, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, stm, dirty, con, dl, lost, dec>>

\* The same host reused with a new incarnation, without a reboot: its old
\* clients live on.
Reuse(h) ==
    /\ Fault("reuse") /\ inc[h] = 1
    /\ inc' = [inc EXCEPT ![h] = 2]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, down, stale, sig>>

\* The old node maps the image read-write again (a retry, its reconciler):
\* a new client instance, possible only with rw caps and a free lock.
Remap(j, v) ==
    /\ Fault("remap") /\ j < Nx /\ (j # auth[v] \/ S) /\ ~ref[j][v] /\ caps[j][v] = "rw" /\ lock[v] = NoLock
    /\ ~rm[j][v] /\ ~part[HostOf(j)]
    /\ rm' = [rm EXCEPT ![j][v] = TRUE] /\ lock' = [lock EXCEPT ![v] = [k |-> j, r |-> 1]]
    /\ UNCHANGED <<cur, g, owner, net, m, infl, caps, mi, bl, blq, obl, auth, hs, old,
                   part, inc, down, stale, sig>>

-----------------------------------------------------------------------------
Next ==
    \/ Stage \/ SourceSuccess \/ Commit \/ NetPromote \/ RuntimePromote
    \/ Freeze \/ Success \/ Cancel \/ TargetLoss \/ LieCommit \/ Decide \/ ColdStart
    \/ ProviderDown \/ ProviderUp
    \/ \E h \in Hosts : Partition(h) \/ Heal(h) \/ Reboot(h) \/ Reuse(h)
    \/ \E v \in Volumes :
         \/ Intent(v) \/ BlAdd(v) \/ Verify(v) \/ Revoke(v) \/ BreakLock(v) \/ Grant(v)
         \/ NodePromote(v) \/ TakeStatement(v) \/ Learn(v) \/ NotTheSource(v) \/ CacheAck(v)
         \/ \E j \in Hops : BlApply(v, j) \/ Release(v, j) \/ Reestablish(v, j) \/ Expire(v, j)
                            \/ OobRemove(v, j) \/ Retire(j, v) \/ Remap(j, v)
                            \/ Issue(j, v) \/ Land(j, v) \/ RemapWrite(j, v)
                            \/ Refuse(j, v) \/ Flush(j, v) \/ FlushFails(j, v) \/ Unmap(j, v)
                            \/ Sign(j, v) \/ LateRevoke(j, v)

Fairness ==
    /\ WF_vars(Stage) /\ WF_vars(SourceSuccess) /\ WF_vars(Commit) /\ WF_vars(NetPromote)
    /\ WF_vars(RuntimePromote) /\ WF_vars(ProviderUp)
    /\ WF_vars(Freeze) /\ WF_vars(Success) /\ WF_vars(Decide) /\ WF_vars(ColdStart)
    /\ \A h \in Hosts : WF_vars(Heal(h))
    /\ \A v \in Volumes :
         /\ WF_vars(Intent(v)) /\ WF_vars(BlAdd(v)) /\ WF_vars(Verify(v)) /\ WF_vars(Revoke(v))
         /\ WF_vars(BreakLock(v)) /\ WF_vars(Grant(v)) /\ WF_vars(NodePromote(v))
         /\ \A j \in Hops : WF_vars(BlApply(v, j)) /\ WF_vars(Release(v, j))
                            /\ WF_vars(Reestablish(v, j)) /\ WF_vars(Retire(j, v))
                            /\ WF_vars(Refuse(j, v)) /\ WF_vars(Flush(j, v) \/ FlushFails(j, v))
                            /\ WF_vars(Unmap(j, v)) /\ WF_vars(Sign(j, v)) /\ WF_vars(LateRevoke(j, v))
                            /\ WF_vars(S /\ Land(j, v))
         \* a carrier that drops every statement (drop): only the deadline helps
         /\ WF_vars(TakeStatement(v) /\ "drop" \notin FaultKinds) /\ WF_vars(Learn(v))

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
(* Properties.                                                              *)
\* At most one effective writer per volume.
WriterAuthority == \A v \in Volumes : Cardinality(Writers(v)) <= 1

\* Every effective writer is the one the provider's durable record names.
OnlyAuthorizedWriter == \A v \in Volumes : Writers(v) \subseteq {[k |-> auth[v], r |-> 0]}

\* No write lands from a client that is not the authorized writer (delayed
\* I/O across the handoff, a reconnecting old client, a remapped instance).
NoStaleWrite == ~stale

\* A guest executes only with valid execution ownership, every writable
\* volume authorized to it, and its network identity.
ExecutionAuthorized ==
    \A k \in Hops : g[k] = "running" =>
        /\ owner = k /\ net = k
        /\ \A v \in Volumes : auth[v] = k /\ m[k][v] = "rw" /\ k \notin bl[v]

\* The milestones in order; none implies the next.
MilestoneOrder ==
    \A k \in Hops \ {0} :
        /\ owner >= k => g[k - 1] = "frozen"
        /\ \A v \in Volumes : auth[v] = k => owner >= k
        /\ g[k] = "running" => \A v \in Volumes : auth[v] = k

\* Every breach of writer authority is detectable from durable state: an
\* owed entry is missing.
BreachDetectable ==
    ~WriterAuthority => \E v \in Volumes : obl[v] \ bl[v] # {}

\* The migrations complete, and leave no stale mapping, fence entry,
\* credential or authority behind.
Clean ==
    /\ cur = NHops
    /\ \A v \in Volumes :
         /\ bl[v] = {} /\ blq[v] = {} /\ obl[v] = {}
         /\ \A j \in Hops \ {NHops} : m[j][v] = "none" /\ ~rm[j][v] /\ caps[j][v] = "none"
Completes == <>Clean

\* Signed. No guest's memory goes on without a write acknowledged to it, nor
\* over a volume that may hold another's.
NoLostAck == ~lost
\* No guest's memory goes on that waits for a request which only the source had.
NoLostRequest == ~hung
\* An exclusion exists only for a volume whose deadline passed ...
ZeroUnlessDeadline ==
    \A v \in Volumes : \A j \in bl[v] \cup blq[v] \cup obl[v] : <<v, j>> \in dl
\* ... and where none does, there is none, not for a moment.
ZeroExclusions == \A v \in Volumes : bl[v] = {} /\ blq[v] = {} /\ obl[v] = {}
\* The guest runs at the end, whatever the carriers do.
Resumes == <>(cur = NHops)
\* Reachability (configurations that must fail).
NeverMixed == ~(\E v, w \in Volumes : <<v, 0>> \in dl /\ <<w, 0>> \notin dl /\ cur = 1)
NeverCold == ~ENABLED ColdStart

=============================================================================
