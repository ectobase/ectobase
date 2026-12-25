----------------------------- MODULE TicketRule -----------------------------
(***************************************************************************)
(* The end of an entry on Ceph's blocklist without anybody's word. An      *)
(* entry goes once nobody can open a connection with the old rights any    *)
(* more, and nobody has an old one open:                                   *)
(*                                                                         *)
(*  1. the Fence as ever: the entry, and the user's end;                   *)
(*  2. N: the highest secret that seals tickets, read together with the    *)
(*     user's end. No ticket with the old rights has a higher one;         *)
(*  3. the monitors have no secret below N + 2 any more;                   *)
(*  4. a new key for the provider's own user, then a login with it. Only a  *)
(*     monitor that has seen 3 knows the key. A login asks for no lease:   *)
(*     a monitor that does not know yet that it lags, or that a session of *)
(*     another one moves to, would hand out an old ticket. The pass makes  *)
(*     the key itself, after its own 3, and keeps it to itself: one that   *)
(*     finds its key replaced, or dies, begins anew;                       *)
(*  5. with that ticket a question to every OSD of the map: no connection  *)
(*     of the user, by its name. An OSD keeps the last few secrets,        *)
(*     without gaps. One that takes the new ticket has none up to N;       *)
(*  6. the user goes, if the Fence kept it for its host;                   *)
(*  7. the obligation goes, and the entry with the last one. The pass may  *)
(*     die before this: the obligation leads the next one to the user.     *)
(*                                                                         *)
(* If the highest number is below N, the numbers began anew (an operator   *)
(* threw all secrets away): N is read again. Secrets are told apart here   *)
(* by a serial that goes on; the provider sees only the numbers.           *)
(*                                                                         *)
(* A kept user can log in at any time and gets tickets of now, without the *)
(* right to write. Its connections look like the old ones in step 5, so    *)
(* they keep the entry. One that it opens later does no harm.              *)
(*                                                                         *)
(* A monitor that lags still gives tickets to a user that is over, but     *)
(* only with secrets that it knew before: none is above N.                 *)
(*                                                                         *)
(* Nothing is changed at an OSD. N is on the provider's record, for each   *)
(* obligation; any process goes on from there. An OSD that does not        *)
(* answer, or does not take the ticket, stops the pass.                    *)
(*                                                                         *)
(* Two attachments of different volumes may state one address: they share  *)
(* the entry. The clients never let go: they connect with any ticket they  *)
(* have, at any time, also halfway, and keep a connection as long as they  *)
(* like. The commit of an entry, and the locks of who adds and who removes *)
(* one, are one step here (entries.go has them). An OSD that is marked     *)
(* down applies nothing: its peers refuse it, which needs a pool of size 2 *)
(* or more.                                                                *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Atts, Osds, Procs,
    Max,        \* the last secret the monitors make
    Restarts,   \* the numbers may begin anew, once
    Calls,      \* calls that end or give rights, in their steps; {}: a Fence is what FenceIt does
    Mutation    \* "none", or the check that is left out

Mut(x) == Mutation = x

VARIABLES
    \* the monitors
    hi,         \* they have the secrets {hi - 1, hi}, and seal tickets with either
    base,       \* the number of secret s is s - base
    user,       \* per attachment: "none" | "rw" | "kept" (only ExcludedCaps) | "gone" (deleted)
    last,       \* the highest secret there was as the user lost its rights
    key,        \* the highest secret there was as the provider's user got its present key
    listed,     \* the entry is on the blocklist
    map,        \* the OSDs in the map
    up,         \* of them, those marked up
    \* the OSDs
    alive,      \* the processes that run, whatever the map says
    sec,        \* the secrets an OSD has: {sec - 1, sec}; 0: none
    pend,       \* an answer with secrets on its way to it, likewise; 0: none
    stray,      \* one of a session that is over, likewise: thrown away as it arrives
    conn,       \* per OSD and attachment, a connection with the right to write:
                \* "none" | "half" (the ticket is checked, no address stated) | "open";
                \* or one without it, of a kept user: "idle"
    \* the provider's record
    rec,        \* the obligation: "none" | "owed" | "in" (the entry was seen) | "gone"
    n,          \* N; 0: not read yet
    relied,     \* the Fence was answered: another writes
    loc,        \* what a process does now, lost with it
    \* the calls, and what they go by
    lock,       \* the call that has the volume's lock; 0: none
    raise,      \* on the volume's record: a call may still give the user rights
    call        \* what a call does now, lost with it
mons == <<hi, base, user, last, key, listed>>
place == <<map, up, alive>>
osd == <<sec, pend, stray, conn>>
prov == <<rec, n, relied>>
calls == <<lock, raise, call>>
vars == <<mons, place, osd, prov, loc, calls>>

Idle == [s |-> "idle", a |-> 0, v |-> 0, todo |-> {}]
NoCall == [s |-> "idle", a |-> 0, r |-> FALSE, u |-> "none"]
Init ==
    /\ hi = 2 /\ base = 0 /\ user = [a \in Atts |-> "none"] /\ last = [a \in Atts |-> 0] /\ key = 2 /\ listed = FALSE
    /\ map = Osds /\ up = Osds /\ alive = Osds
    /\ sec = [o \in Osds |-> 2] /\ pend = [o \in Osds |-> 0] /\ stray = [o \in Osds |-> 0]
    /\ conn = [o \in Osds |-> [a \in Atts |-> "none"]]
    /\ rec = [a \in Atts |-> "none"] /\ n = [a \in Atts |-> 0]
    /\ relied = [a \in Atts |-> FALSE]
    /\ loc = [p \in Procs |-> Idle]
    /\ lock = 0 /\ raise = [a \in Atts |-> FALSE] /\ call = [c \in Calls |-> NoCall]

----------------------------------------------------------------------------
\* Ceph
Rotate == hi < Max /\ hi' = hi + 1 /\ UNCHANGED <<base, user, last, key, listed, place, osd, prov, loc, calls>>
\* An operator has the monitors throw all of them away: the numbers begin at 1.
Anew == Restarts /\ base = 0 /\ hi + 2 <= Max /\ base' = hi /\ hi' = hi + 2 /\ UNCHANGED <<user, last, key, listed, place, osd, prov, loc, calls>>
\* An OSD asks its monitor for the secrets when it likes, and the answer takes its time.
Ask(o) ==
    /\ o \in alive /\ pend[o] = 0 /\ sec[o] # hi
    /\ \E v \in IF Mut("monitorLags") THEN 2..hi ELSE {hi} : pend' = [pend EXCEPT ![o] = v]
    /\ UNCHANGED <<mons, place, sec, stray, conn, prov, loc, calls>>
Deliver(o) ==
    /\ pend[o] # 0 /\ sec' = [sec EXCEPT ![o] = pend[o]] /\ pend' = [pend EXCEPT ![o] = 0]
    /\ UNCHANGED <<mons, place, stray, conn, prov, loc, calls>>
\* It changes the monitor. The connection to the one before is not its session's any more,
\* and what arrives over it is thrown away (MonClient::ms_dispatch).
Switch(o) ==
    /\ pend[o] # 0 /\ stray[o] = 0 /\ pend' = [pend EXCEPT ![o] = 0]
    /\ stray' = IF Mut("strayCounts") THEN [stray EXCEPT ![o] = pend[o]] ELSE stray
    /\ UNCHANGED <<mons, place, sec, conn, prov, loc, calls>>
Stray(o) ==
    /\ stray[o] # 0 /\ sec' = [sec EXCEPT ![o] = stray[o]] /\ stray' = [stray EXCEPT ![o] = 0]
    /\ UNCHANGED <<mons, place, pend, conn, prov, loc, calls>>
\* The map loses sight of an OSD that runs on with all it has, and sees it again.
MarkDown(o) == o \in up /\ up' = up \ {o} /\ UNCHANGED <<mons, map, alive, osd, prov, loc, calls>>
MarkUp(o) == o \in (map \cap alive) \ up /\ up' = up \cup {o} /\ UNCHANGED <<mons, map, alive, osd, prov, loc, calls>>
\* Its process ends, and may start again: without connections or secrets.
Stop(o) ==
    /\ o \in alive /\ alive' = alive \ {o} /\ up' = up \ {o}
    /\ sec' = [sec EXCEPT ![o] = 0] /\ pend' = [pend EXCEPT ![o] = 0] /\ stray' = [stray EXCEPT ![o] = 0]
    /\ conn' = [conn EXCEPT ![o] = [a \in Atts |-> "none"]]
    /\ UNCHANGED <<mons, map, prov, loc, calls>>
Start(o) == o \in map \ alive /\ alive' = alive \cup {o} /\ UNCHANGED <<mons, map, up, osd, prov, loc, calls>>
\* An operator removes one for good. Its process may run on: nobody ever listens to it.
Purge(o) ==
    /\ o \in map \ up /\ Cardinality(map) > 1 /\ map' = map \ {o}
    /\ UNCHANGED <<mons, up, alive, osd, prov, loc, calls>>

----------------------------------------------------------------------------
\* The attachments and their clients
\* AuthorizeHost gives a user, with the address that the others have too.
Grant(a) == user[a] = "none" /\ user' = [user EXCEPT ![a] = "rw"] /\ UNCHANGED <<hi, base, last, key, listed, place, osd, prov, loc, calls>>
\* The tickets that its client may have, by the secret that seals them. Any monitor gives one, also
\* one that lags, and that so does not know of the user's end: it may have all there ever were.
Over(a) == user[a] \in {"kept", "gone"}
Tickets(a) == 1..(IF user[a] = "none" THEN 0 ELSE IF user[a] = "rw" THEN hi ELSE last[a])
\* An OSD looks at the ticket's seal, and at nothing else.
Connect(o, a) ==
    /\ o \in alive /\ conn[o][a] = "none" /\ sec[o] # 0
    /\ Tickets(a) \cap {sec[o] - 1, sec[o]} # {}
    /\ conn' = [conn EXCEPT ![o][a] = "half"]
    /\ UNCHANGED <<mons, place, sec, pend, stray, prov, loc, calls>>
\* A kept user logs in anew, and its tickets outlive it. No right comes with them.
Idler(o, a) ==
    /\ o \in alive /\ conn[o][a] = "none" /\ sec[o] # 0 /\ Over(a)
    /\ conn' = [conn EXCEPT ![o][a] = "idle"]
    /\ UNCHANGED <<mons, place, sec, pend, stray, prov, loc, calls>>
State(o, a) ==
    /\ conn[o][a] = "half" /\ conn' = [conn EXCEPT ![o][a] = "open"]
    /\ UNCHANGED <<mons, place, sec, pend, stray, prov, loc, calls>>
Close(o, a) ==
    /\ conn[o][a] # "none" /\ conn' = [conn EXCEPT ![o][a] = "none"]
    /\ UNCHANGED <<mons, place, sec, pend, stray, prov, loc, calls>>

----------------------------------------------------------------------------
\* The provider. Every step below is one transaction on the record, or one question.
Owed(a) == rec[a] \in {"owed", "in"}
Owe(a) ==
    /\ user[a] # "none" /\ rec[a] = "none" /\ rec' = [rec EXCEPT ![a] = "owed"]
    /\ UNCHANGED <<mons, place, osd, n, relied, loc, calls>>
Add == (\E a \in Atts : Owed(a)) /\ ~listed /\ listed' = TRUE /\ UNCHANGED <<hi, base, user, last, key, place, osd, prov, loc, calls>>
Seen(a) ==
    /\ rec[a] = "owed" /\ listed /\ rec' = [rec EXCEPT ![a] = "in"]
    /\ UNCHANGED <<mons, place, osd, n, relied, loc, calls>>
Answer(a) ==
    /\ rec[a] = "in" /\ ~relied[a] /\ relied' = [relied EXCEPT ![a] = TRUE]
    /\ UNCHANGED <<mons, place, osd, rec, n, loc, calls>>
EndUser(a) ==
    /\ rec[a] = "in" /\ user[a] = "rw" /\ (\E u \in {"kept", "gone"} : user' = [user EXCEPT ![a] = u])
    /\ last' = [last EXCEPT ![a] = hi] /\ UNCHANGED <<hi, base, key, listed, place, osd, prov, loc, calls>>

Do(p, l) == loc' = [loc EXCEPT ![p] = l]
At(p, s) == loc[p].s = s
\* Step 2: one answer of the leading monitor has the users and the secrets.
ReadN(p, a) ==
    /\ At(p, "idle") /\ rec[a] = "in" /\ (n[a] = 0 \/ (hi - base < n[a] /\ ~Mut("nKept")))
    /\ Over(a) \/ Mut("nBeforeTheUsersEnd")
    /\ Do(p, [Idle EXCEPT !.s = "n", !.a = a, !.v = hi - base])
    /\ UNCHANGED <<mons, place, osd, prov, calls>>
WriteN(p) ==
    /\ At(p, "n") /\ Do(p, Idle)
    /\ LET a == loc[p].a IN
       n' = IF rec[a] = "in" /\ (n[a] = 0 \/ loc[p].v < n[a]) THEN [n EXCEPT ![a] = loc[p].v] ELSE n
    /\ UNCHANGED <<mons, place, osd, rec, relied, calls>>
\* Step 3, and the map. The monitors have {hi - 1, hi}.
Dead(a) == n[a] # 0 /\ hi - 1 - base >= (IF Mut("oneSoonEnough") THEN n[a] + 1 ELSE n[a] + 2)
Asked == IF Mut("downLeftOut") THEN up ELSE IF Mut("purgedAsked") THEN Osds ELSE map
Begin(p, a) ==
    /\ At(p, "idle") /\ rec[a] = "in" /\ n[a] # 0 /\ (Dead(a) \/ Mut("ticketsLive"))
    /\ Do(p, [Idle EXCEPT !.s = "key", !.a = a, !.todo = Asked])
    /\ UNCHANGED <<mons, place, osd, prov, calls>>
\* Step 4. The key is in the state that the monitors have now, and in later ones until
\* another pass replaces it. A new user for each pass is the same step: a monitor whose state is
\* from before it does not know the user, as it would not know the key, and refuses the login.
\* "oldKey": the pass takes the one that it finds.
NewKey(p) ==
    /\ At(p, "key") /\ key' = (IF Mut("oldKey") THEN key ELSE hi)
    /\ Do(p, [loc[p] EXCEPT !.s = "login", !.v = key'])
    /\ UNCHANGED <<hi, base, user, last, listed, place, osd, prov, calls>>
\* A monitor in any of those states takes the login, and seals the ticket with either secret.
\* (That a replaced key fails is left out: it only makes a pass begin anew, as Drop does.)
Login(p, s) ==
    /\ At(p, "login") /\ \E m \in loc[p].v..hi : s \in {m - 1, m}
    /\ Do(p, [loc[p] EXCEPT !.s = "look", !.v = s])
    /\ UNCHANGED <<mons, place, osd, prov, calls>>
\* Step 5. An OSD that is marked down, or does not run, cannot be asked, and one that does not
\* have the ticket's secret refuses.
Answers(o) == o \in up \cap alive
Takes(o, s) == sec[o] # 0 /\ s \in {sec[o] - 1, sec[o]}
Silent(o) == Mut("silenceIsConsent") /\ ~Answers(o)
Sees(o, a) == IF Mut("byAddress") THEN conn[o][a] = "open" ELSE conn[o][a] # "none"
Look(p, o) ==
    /\ At(p, "look") /\ o \in loc[p].todo
    /\ \/ Silent(o) \/ (Mut("refusalIgnored") /\ ~Takes(o, loc[p].v))
       \/ Answers(o) /\ Takes(o, loc[p].v) /\ (~Sees(o, loc[p].a) \/ Mut("connectionsStay"))
    /\ Do(p, [loc[p] EXCEPT !.todo = @ \ {o}])
    /\ UNCHANGED <<mons, place, osd, prov, calls>>
\* Step 6.
EndKept(p) ==
    /\ At(p, "look") /\ loc[p].todo = {} /\ user[loc[p].a] = "kept"
    /\ user' = [user EXCEPT ![loc[p].a] = "gone"]
    /\ UNCHANGED <<hi, base, last, key, listed, place, osd, prov, loc, calls>>
\* Step 7. The entry goes only with the last obligation, and Owe waits for that.
Release(p) ==
    /\ At(p, "look") /\ loc[p].todo = {} /\ Do(p, Idle)
    /\ user[loc[p].a] # "kept" \/ Mut("userLast")
    /\ LET a == loc[p].a
           left == [b \in Atts |-> IF b = a \/ (Mut("oneForAll") /\ Owed(b)) THEN "gone" ELSE rec[b]] IN
       /\ rec[a] = "in" /\ rec' = left
       /\ listed' = (listed /\ \E b \in Atts : left[b] \in {"owed", "in"})
    /\ UNCHANGED <<hi, base, user, last, key, place, osd, n, relied, calls>>
\* An answered removal takes effect once more, as the monitors may have been sent it twice. It hits only
\* an attachment with the same address that was fenced since: an assumption, see README.
RemovedAgain ==
    /\ Mut("removedAgain") /\ listed /\ (\E a \in Atts : rec[a] = "gone") /\ listed' = FALSE
    /\ UNCHANGED <<hi, base, user, last, key, place, osd, prov, loc, calls>>
\* A process gives a pass up, or dies: at any step.
Drop(p) == ~At(p, "idle") /\ Do(p, Idle) /\ UNCHANGED <<mons, place, osd, prov, calls>>

----------------------------------------------------------------------------
\* The calls of core, one step at a time. Two things give a user rights that it had once, or
\* never yet: a repeated AuthorizeHost, and the Promote of a target. A Fence takes them away. All
\* of them take the volume's lock, and the lock may be lost: a call that was frozen goes on beside
\* the next one. Only a write to the volume's record fails then. The obligations are on another
\* record, and the monitors know nothing of either.
\*
\* The rule: a user that an obligation names never gets rights again. What orders the two is
\*   - the giver writes "raise" on the volume's record, and then looks for an obligation;
\*   - the Fence writes its obligation, sees that it still has the lock, and then ends the user.
\*     It has read the volume's record under that lock. With "raise" there it deletes the user, and
\*     a command that comes late finds none. Without it no giver is under way, and the next
\*     one, which needs the lock, finds the obligation.
To(c, s) == call' = [call EXCEPT ![c].s = s]
In(c, s) == call[c].s = s
Leave(c) == call' = [call EXCEPT ![c] = NoCall] /\ lock' = (IF lock = c THEN 0 ELSE lock)
\* The Fence's epoch on the volume's record refuses both from then on.
Take(c, a, s) ==
    /\ In(c, "idle") /\ user[a] # "none" /\ ~relied[a] /\ lock' = c
    /\ call' = [call EXCEPT ![c] = [s |-> s, a |-> a, r |-> raise[a], u |-> user[a]]]
    /\ UNCHANGED <<mons, place, osd, prov, loc, raise>>
\* The Fence.
FOwe(c) ==
    /\ In(c, "owe") /\ To(c, "list")
    /\ LET a == call[c].a IN rec' = (IF rec[a] = "none" THEN [rec EXCEPT ![a] = "owed"] ELSE rec)
    /\ UNCHANGED <<mons, place, osd, n, relied, loc, lock, raise>>
FList(c) ==
    /\ In(c, "list") /\ To(c, "hold")
    /\ LET a == call[c].a IN
       /\ rec' = (IF rec[a] = "owed" THEN [rec EXCEPT ![a] = "in"] ELSE rec)
       /\ listed' = (listed \/ Owed(a))
    /\ UNCHANGED <<hi, base, user, last, key, place, osd, n, relied, loc, lock, raise>>
FHold(c) ==
    /\ In(c, "hold")
    /\ IF lock = c \/ Mut("lockNotSeen") THEN To(c, "end") /\ UNCHANGED lock ELSE Leave(c)
    /\ UNCHANGED <<mons, place, osd, prov, loc, raise>>
FEnd(c) ==
    /\ In(c, "end") /\ To(c, "save")
    /\ LET a == call[c].a IN
       /\ user' = [user EXCEPT ![a] = IF @ = "gone" \/ (call[c].r /\ ~Mut("raiseNotSeen")) THEN "gone" ELSE "kept"]
       /\ last' = (IF user[a] = "rw" THEN [last EXCEPT ![a] = hi] ELSE last)
    /\ UNCHANGED <<hi, base, key, listed, place, osd, prov, loc, lock, raise>>
FSave(c) ==
    /\ In(c, "save") /\ Leave(c)
    /\ relied' = (IF lock = c THEN [relied EXCEPT ![call[c].a] = TRUE] ELSE relied)
    /\ UNCHANGED <<mons, place, osd, rec, n, loc, raise>>
\* The call that gives rights. With "raise" there before it writes nothing, and may have lost the lock.
\* The mark is written under the lock: that alone keeps apart a call that asks first ("askedFirst") and the Fence.
\* Without that ("askedFirstNoLock") the order counts.
AskedFirst == Mut("askedFirst") \/ Mut("askedFirstNoLock")
GMark(c) ==
    /\ In(c, "mark")
    /\ IF lock = c \/ call[c].r \/ Mut("askedFirstNoLock")
       THEN raise' = [raise EXCEPT ![call[c].a] = TRUE] /\ To(c, IF AskedFirst THEN "give" ELSE "ask") /\ UNCHANGED lock
       ELSE Leave(c) /\ UNCHANGED raise
    /\ UNCHANGED <<mons, place, osd, prov, loc>>
GAsk(c) ==
    /\ In(c, "ask")
    /\ To(c, IF Owed(call[c].a) /\ ~Mut("givenAgain") THEN "unmark" ELSE IF AskedFirst THEN "mark" ELSE "give")
    /\ UNCHANGED <<mons, place, osd, prov, loc, lock, raise>>
\* A user that is gone does not come back: its name is never used again.
GGive(c) ==
    /\ In(c, "give") /\ To(c, "given")
    /\ LET a == call[c].a IN user' = (IF user[a] = "gone" THEN user ELSE [user EXCEPT ![a] = "rw"])
    /\ UNCHANGED <<hi, base, last, key, listed, place, osd, prov, loc, lock, raise>>
\* The grant is refused after all, and the call puts back what the user had.
GBack(c) ==
    /\ In(c, "given") /\ To(c, "unmark")
    /\ LET a == call[c].a IN
       /\ user' = (IF user[a] = "gone" THEN user ELSE [user EXCEPT ![a] = call[c].u])
       /\ last' = (IF user[a] = "rw" /\ call[c].u = "kept" THEN [last EXCEPT ![a] = hi] ELSE last)
    /\ UNCHANGED <<hi, base, key, listed, place, osd, prov, loc, lock, raise>>
\* "raise" goes only if it was not there before: the call that wrote it may still come.
GUnmark(c) ==
    /\ (In(c, "unmark") \/ In(c, "given")) /\ Leave(c)
    /\ raise' = (IF lock = c THEN [raise EXCEPT ![call[c].a] = call[c].r] ELSE raise)
    /\ UNCHANGED <<mons, place, osd, prov, loc>>
\* It dies, or gives up. What it sent before arrived; a command that is still on its way is a call
\* that is frozen before the step.
Die(c) == ~In(c, "idle") /\ Leave(c) /\ UNCHANGED <<mons, place, osd, prov, loc, raise>>
CallStep(c) ==
    \/ \E a \in Atts : Take(c, a, "owe") \/ Take(c, a, IF AskedFirst THEN "ask" ELSE "mark")
    \/ FOwe(c) \/ FList(c) \/ FHold(c) \/ FEnd(c) \/ FSave(c)
    \/ GMark(c) \/ GAsk(c) \/ GGive(c) \/ GBack(c) \/ GUnmark(c) \/ Die(c)

Ceph == Rotate \/ Anew \/ \E o \in Osds : Ask(o) \/ Deliver(o) \/ Switch(o) \/ Stray(o) \/ MarkDown(o) \/ MarkUp(o) \/ Stop(o) \/ Start(o) \/ Purge(o)
Client == \E a \in Atts : Grant(a) \/ \E o \in Osds : Connect(o, a) \/ Idler(o, a) \/ State(o, a) \/ Close(o, a)
FenceIt == Calls = {} /\ (Add \/ \E a \in Atts : Owe(a) \/ Seen(a) \/ Answer(a) \/ EndUser(a))
Pass(p) ==
    \/ WriteN(p) \/ NewKey(p) \/ EndKept(p) \/ Release(p) \/ \E s \in 1..Max : Login(p, s)
    \/ \E a \in Atts : ReadN(p, a) \/ Begin(p, a)
    \/ \E o \in Osds : Look(p, o)
Next == Ceph \/ Client \/ FenceIt \/ (\E c \in Calls : CallStep(c)) \/ RemovedAgain \/ \E p \in Procs : Pass(p) \/ Drop(p)
Spec == Init /\ [][Next]_vars
\* For the mutations of the calls: the OSDs run and answer all the time, and no user is idle. That leaves
\* behaviours out, so it is only for what has to fail: each trace that it finds is one of Spec, too.
SteadyOsds ==
    \/ Rotate \/ \E o \in Osds : Ask(o) \/ Deliver(o)
    \/ \E a \in Atts : Grant(a) \/ \E o \in Osds : Connect(o, a) \/ State(o, a)
    \/ (\E c \in Calls : CallStep(c)) \/ \E p \in Procs : Pass(p)
SteadySpec == Init /\ [][SteadyOsds]_vars

----------------------------------------------------------------------------
\* A client that states its address reaches an OSD that applies what it sends.
CanWrite(a) == ~listed /\ \E o \in up \cap alive : conn[o][a] = "open"
\* Once the Fence was answered, the old holder never writes again.
NoLateWrite == \A a \in Atts : relied[a] => ~CanWrite(a)
\* An obligation goes only once nobody can ever come back with the old rights.
GoneIsGone == \A a \in Atts : rec[a] = "gone" =>
    /\ Over(a)
    /\ \A o \in map : /\ conn[o][a] \in {"none", "idle"}
                      /\ Tickets(a) \cap {sec[o] - 1, sec[o], pend[o] - 1, pend[o], hi - 1, hi} = {}
\* A kept user does not outlive its obligation: nobody would delete it any more.
NoUserLeft == \A a \in Atts : rec[a] = "gone" => user[a] = "gone"
\* While one is owed, the entry that was seen stays.
OwedIsListed == \A a \in Atts : rec[a] = "in" => listed
\* What step 5 rests on: an OSD that takes a ticket of now has none of the old secrets.
TakenIsFresh == \A a \in Atts, o \in Osds : Over(a) /\ Dead(a) /\ (Takes(o, hi - 1) \/ Takes(o, hi)) => Tickets(a) \cap {sec[o] - 1, sec[o]} = {}
\* To be violated: the rule does end an entry, also beside a connection of another's.
NeverGoes == ~(\E a \in Atts : rec[a] = "gone" /\ relied[a])
NeverIdle == ~(\E a \in Atts : rec[a] = "gone" /\ relied[a] /\ \E o \in up : conn[o][a] = "idle")
NeverGoesBeside == ~(\E a, b \in Atts : a # b /\ rec[a] = "gone" /\ user[b] = "rw" /\ \E o \in map : conn[o][b] = "open")
\* To be violated: a call finds the obligation, with a user that was kept, and gives nothing.
NeverRefused == ~(\E c \in Calls : In(c, "unmark") /\ user[call[c].a] = "kept" /\ rec[call[c].a] = "in")

----------------------------------------------------------------------------
\* The entry goes by itself, once the client has let go for good and every OSD of the
\* map answers from then on, whatever was before. (Max ends the model's secrets, so only an N counts
\* that they can still leave behind, and only once the numbers cannot begin anew any more.)
Blocked(p) == At(p, "look") /\ \E o \in loc[p].todo : ~Answers(o) \/ ~Takes(o, loc[p].v) \/ Sees(o, loc[p].a)
GiveUp(p) == Blocked(p) /\ Drop(p)
Fair ==
    /\ WF_vars(Rotate)
    /\ \A o \in Osds : WF_vars(Ask(o)) /\ WF_vars(Deliver(o))
    /\ \A p \in Procs : WF_vars(Pass(p)) /\ WF_vars(GiveUp(p))
FairSpec == Spec /\ Fair
Calm == \A o \in map : Answers(o) /\ \A a \in Atts : conn[o][a] = "none"
Steady == <>[]Calm /\ (\A o \in Osds : <>[][~Switch(o)]_vars) /\ \A p \in Procs : <>[][Drop(p) => Blocked(p)]_vars
Counts(a) == n[a] # 0 /\ base + n[a] <= Max - 3 /\ (Restarts => base # 0)
Goes == Steady => \A a \in Atts : [](Counts(a) => <>(rec[a] = "gone"))
\* An N of before the numbers began anew does not stay: the monitors may take months to get there.
NotOfBefore == Steady => \A a \in Atts : [](rec[a] = "in" /\ n[a] > hi - base => <>(rec[a] = "gone" \/ n[a] <= hi - base))

=============================================================================
