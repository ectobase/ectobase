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
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS
    Volumes,      \* e.g. {"v1", "v2"}
    NHops,        \* 1..3: the number of migration hops
    Faults,       \* budget of fault actions
    FaultKinds,   \* subset of FaultSet
    FenceMode,    \* "evidence" (the fix), "expiry" (today's provider), "renew"
    Mutation      \* "none", or one check dropped (README, mutations)

FaultSet == {"partition", "providerDown", "oobRemove", "reboot", "reuse", "remap"}
MutationSet == {"none", "stageReadWrite", "skipVerify", "noRevoke", "breakAnyLock",
                "partialResume", "incarnationIsEvidence", "hostWideBlocklist"}
ASSUME NHops \in 1..3 /\ FaultKinds \subseteq FaultSet
ASSUME FenceMode \in {"evidence", "expiry", "renew"} /\ Mutation \in MutationSet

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
    budget

vars == <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
          part, inc, down, stale, budget>>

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
    /\ UNCHANGED <<cur, owner, net, rm, infl, bl, blq, obl, lock, auth, hs, old, part, inc, down, stale, budget>>

\* Milestone 1: the source is frozen for good, the target holds the guest paused.
SourceSuccess ==
    /\ Nx \in Hops /\ g[Nx] = "awaiting" /\ g[cur] = "running"
    /\ g' = [g EXCEPT ![cur] = "frozen", ![Nx] = "paused"]
    /\ UNCHANGED <<cur, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget>>

\* Milestone 2: central commits the target epoch.
Commit ==
    /\ Nx \in Hops /\ g[Nx] = "paused" /\ owner = cur
    /\ owner' = Nx
    /\ UNCHANGED <<cur, g, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget>>

\* Milestone 3, per volume (VolumeRuntime.Promote, central; each step idempotent).
Intent(v) ==
    /\ owner = Nx /\ hs[v] = "idle" /\ ~down
    /\ hs' = [hs EXCEPT ![v] = "intent"] /\ old' = [old EXCEPT ![v] = auth[v]]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth,
                   part, inc, down, stale, budget>>

BlTargets(v) ==
    IF Mutation = "hostWideBlocklist" THEN {j \in Hops : HostOf(j) = HostOf(old[v])} ELSE {old[v]}

BlAdd(v) ==
    /\ hs[v] = "intent" /\ ~down
    /\ blq' = [blq EXCEPT ![v] = @ \cup BlTargets(v)]
    /\ obl' = IF FenceMode = "expiry" THEN obl ELSE [obl EXCEPT ![v] = @ \cup BlTargets(v)]
    /\ hs' = [hs EXCEPT ![v] = "adding"]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, lock, auth, old,
                   part, inc, down, stale, budget>>

\* Ceph applies a requested blocklist entry (the OSD map).
BlApply(v, j) ==
    /\ j \in blq[v]
    /\ blq' = [blq EXCEPT ![v] = @ \ {j}] /\ bl' = [bl EXCEPT ![v] = @ \cup {j}]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget>>

\* Evidence that a client can no longer write: its map is gone (a source
\* retire, a reboot), with nothing remapped or in flight.
Evidence(j, v) ==
    \/ m[j][v] = "none" /\ ~rm[j][v] /\ ~infl[j][v]
    \/ Mutation = "incarnationIsEvidence" /\ inc[HostOf(j)] # mi[j]

\* The blocklist is read back: the old writer is excluded (the irreversible
\* step). Evidence that it is gone (a reboot) also counts: its entry may
\* already have been released on that evidence.
Verify(v) ==
    /\ hs[v] = "adding" /\ ~down
    /\ old[v] \in bl[v] \/ Evidence(old[v], v) \/ Mutation = "skipVerify"
    /\ hs' = [hs EXCEPT ![v] = "excluded"] /\ auth' = [auth EXCEPT ![v] = None]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, old,
                   part, inc, down, stale, budget>>

Revoke(v) ==
    /\ hs[v] = "excluded" /\ ~down
    /\ caps' = IF Mutation = "noRevoke" THEN caps ELSE [caps EXCEPT ![old[v]][v] = "none"]
    /\ hs' = [hs EXCEPT ![v] = "revoked"]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, mi, bl, blq, obl, lock, auth, old,
                   part, inc, down, stale, budget>>

\* Break the lock only if the verified old holder owns it; anyone else: fail.
BreakLock(v) ==
    /\ hs[v] = "revoked" /\ ~down
    /\ IF lock[v] \in {NoLock, [k |-> old[v], r |-> 0]} \/ Mutation = "breakAnyLock"
       THEN lock' = [lock EXCEPT ![v] = NoLock] /\ hs' = [hs EXCEPT ![v] = "lockfree"]
       ELSE UNCHANGED lock /\ hs' = [hs EXCEPT ![v] = "failed"]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, auth, old,
                   part, inc, down, stale, budget>>

Grant(v) ==
    /\ hs[v] = "lockfree" /\ ~down
    /\ caps' = [caps EXCEPT ![Nx][v] = "rw"] /\ auth' = [auth EXCEPT ![v] = Nx]
    /\ hs' = [hs EXCEPT ![v] = "granted"]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, mi, bl, blq, obl, lock, old,
                   part, inc, down, stale, budget>>

\* VolumePlugin.Promote (node): map rw -o exclusive (needs rw caps and a free
\* lock), swap the dm table onto it; the read-only map goes.
NodePromote(v) ==
    /\ hs[v] = "granted" /\ caps[Nx][v] = "rw" /\ lock[v] = NoLock /\ ~part[HostOf(Nx)]
    /\ m' = [m EXCEPT ![Nx][v] = "rw"] /\ lock' = [lock EXCEPT ![v] = [k |-> Nx, r |-> 0]]
    /\ hs' = [hs EXCEPT ![v] = "active"]
    /\ UNCHANGED <<cur, g, owner, net, rm, infl, caps, mi, bl, blq, obl, auth, old,
                   part, inc, down, stale, budget>>

NetPromote ==
    /\ owner = Nx /\ net # Nx
    /\ net' = Nx
    /\ UNCHANGED <<cur, g, owner, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget>>

\* Milestone 4: MachineRuntime.Promote, only after every volume and the network.
RuntimePromote ==
    /\ Nx \in Hops /\ owner = Nx /\ g[Nx] = "paused" /\ net = Nx
    /\ IF Mutation = "partialResume" THEN \E v \in Volumes : hs[v] = "active"
                                     ELSE \A v \in Volumes : hs[v] = "active"
    /\ g' = [g EXCEPT ![Nx] = "running"] /\ cur' = Nx
    /\ hs' = [v \in Volumes |-> "idle"]
    /\ UNCHANGED <<owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, old,
                   part, inc, down, stale, budget>>

-----------------------------------------------------------------------------
(* Writes, retirement and fence release.                                    *)
Issue(k, v) ==
    /\ g[k] = "running" /\ m[k][v] = "rw" /\ ~infl[k][v]
    /\ infl' = [infl EXCEPT ![k][v] = TRUE]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget>>

\* A write reaches the OSDs: rejected if its client is blocklisted, else it
\* lands (stale if the client is not the authorized writer).
Land(k, v) ==
    /\ infl[k][v] /\ ~part[HostOf(k)]
    /\ infl' = [infl EXCEPT ![k][v] = FALSE]
    /\ stale' = (stale \/ (k \notin bl[v] /\ auth[v] # k))
    /\ UNCHANGED <<cur, g, owner, net, m, rm, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, budget>>

\* A remapped instance writes (its client is not the authorized writer).
RemapWrite(k, v) ==
    /\ rm[k][v] /\ ~part[HostOf(k)] /\ ~stale
    /\ stale' = TRUE
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, budget>>

\* Source retire: dm error table, then unmap (in-flight writes are aborted):
\* the evidence that the client can no longer write.
Retire(j, v) ==
    /\ j < cur /\ m[j][v] # "none" /\ ~part[HostOf(j)]
    /\ m' = [m EXCEPT ![j][v] = "none"] /\ infl' = [infl EXCEPT ![j][v] = FALSE]
    /\ UNCHANGED <<cur, g, owner, net, rm, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget>>

\* Fixed (evidence, renew): a fence entry is released only on evidence, and
\* only once a pending addition of it has applied (else it leaks: finding S3).
Release(v, j) ==
    /\ FenceMode # "expiry" /\ ~down /\ j \in obl[v] /\ j \notin blq[v] /\ Evidence(j, v)
    /\ obl' = [obl EXCEPT ![v] = @ \ {j}] /\ bl' = [bl EXCEPT ![v] = @ \ {j}]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, blq, lock, auth, hs, old,
                   part, inc, down, stale, budget>>

\* The provider re-establishes an owed entry that is missing (and reports
\* the incident when it was removed out of band).
Reestablish(v, j) ==
    /\ FenceMode # "expiry" /\ ~down /\ j \in obl[v] \ (bl[v] \cup blq[v])
    /\ blq' = [blq EXCEPT ![v] = @ \cup {j}]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, obl, lock, auth, hs, old,
                   part, inc, down, stale, budget>>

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
                   part, inc, down, stale, budget>>

-----------------------------------------------------------------------------
(* Faults.                                                                  *)
OobRemove(v, j) ==
    /\ Fault("oobRemove") /\ j \in bl[v]
    /\ bl' = [bl EXCEPT ![v] = @ \ {j}]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale>>

Partition(h) ==
    /\ Fault("partition") /\ ~part[h]
    /\ part' = [part EXCEPT ![h] = TRUE]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   inc, down, stale>>
\* Healing is the old client reconnecting: its delayed writes can land.
Heal(h) ==
    /\ part[h]
    /\ part' = [part EXCEPT ![h] = FALSE]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   inc, down, stale, budget>>

ProviderDown ==
    /\ Fault("providerDown") /\ ~down
    /\ down' = TRUE
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, stale>>
ProviderUp ==
    /\ down
    /\ down' = FALSE
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, stale, budget>>

\* A host with no live guest reboots: its clients are gone (evidence).
Reboot(h) ==
    /\ Fault("reboot")
    /\ \A k \in Hops : HostOf(k) = h => g[k] \in {"none", "frozen"}
    /\ m' = [k \in Hops |-> IF HostOf(k) = h THEN [v \in Volumes |-> "none"] ELSE m[k]]
    /\ rm' = [k \in Hops |-> IF HostOf(k) = h THEN [v \in Volumes |-> FALSE] ELSE rm[k]]
    /\ infl' = [k \in Hops |-> IF HostOf(k) = h THEN [v \in Volumes |-> FALSE] ELSE infl[k]]
    /\ UNCHANGED <<cur, g, owner, net, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, inc, down, stale>>

\* The same host reused with a new incarnation, without a reboot: its old
\* clients live on.
Reuse(h) ==
    /\ Fault("reuse") /\ inc[h] = 1
    /\ inc' = [inc EXCEPT ![h] = 2]
    /\ UNCHANGED <<cur, g, owner, net, m, rm, infl, caps, mi, bl, blq, obl, lock, auth, hs, old,
                   part, down, stale>>

\* The old node maps the image read-write again (a retry, its reconciler):
\* a new client instance, possible only with rw caps and a free lock.
Remap(j, v) ==
    /\ Fault("remap") /\ j < Nx /\ j # auth[v] /\ caps[j][v] = "rw" /\ lock[v] = NoLock
    /\ ~rm[j][v] /\ ~part[HostOf(j)]
    /\ rm' = [rm EXCEPT ![j][v] = TRUE] /\ lock' = [lock EXCEPT ![v] = [k |-> j, r |-> 1]]
    /\ UNCHANGED <<cur, g, owner, net, m, infl, caps, mi, bl, blq, obl, auth, hs, old,
                   part, inc, down, stale>>

-----------------------------------------------------------------------------
Next ==
    \/ Stage \/ SourceSuccess \/ Commit \/ NetPromote \/ RuntimePromote
    \/ ProviderDown \/ ProviderUp
    \/ \E h \in Hosts : Partition(h) \/ Heal(h) \/ Reboot(h) \/ Reuse(h)
    \/ \E v \in Volumes :
         \/ Intent(v) \/ BlAdd(v) \/ Verify(v) \/ Revoke(v) \/ BreakLock(v) \/ Grant(v)
         \/ NodePromote(v)
         \/ \E j \in Hops : BlApply(v, j) \/ Release(v, j) \/ Reestablish(v, j) \/ Expire(v, j)
                            \/ OobRemove(v, j) \/ Retire(j, v) \/ Remap(j, v)
                            \/ Issue(j, v) \/ Land(j, v) \/ RemapWrite(j, v)

Fairness ==
    /\ WF_vars(Stage) /\ WF_vars(SourceSuccess) /\ WF_vars(Commit) /\ WF_vars(NetPromote)
    /\ WF_vars(RuntimePromote) /\ WF_vars(ProviderUp)
    /\ \A h \in Hosts : WF_vars(Heal(h))
    /\ \A v \in Volumes :
         /\ WF_vars(Intent(v)) /\ WF_vars(BlAdd(v)) /\ WF_vars(Verify(v)) /\ WF_vars(Revoke(v))
         /\ WF_vars(BreakLock(v)) /\ WF_vars(Grant(v)) /\ WF_vars(NodePromote(v))
         /\ \A j \in Hops : WF_vars(BlApply(v, j)) /\ WF_vars(Release(v, j))
                            /\ WF_vars(Reestablish(v, j)) /\ WF_vars(Retire(j, v))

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

=============================================================================
