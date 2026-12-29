// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/util/uuid"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// DefaultJournalDir is the operation journal's directory: persistent across
// reboots (cell allocation and fencing design §4.19).
const DefaultJournalDir = "/var/lib/ectobase/computelet/journal"

// AnnotationJournal is the host Lease's annotation that names the journal a
// host is expected to have, <journalID>/<generation> (design §4.19, T5): the
// evidence of a journal lives outside its filesystem. hvadmission lets the
// hypervisor set it when absent and raise its generation; only a cell admin
// changes its journalID or removes it.
const AnnotationJournal = runtimev1alpha1.AnnotationJournal

// The journal directory's files.
const (
	journalFile       = "journal"
	journalInitMarker = "initialized"
)

const (
	// journalRetention is how long a closed, resolved entry is kept.
	journalRetention = 7 * 24 * time.Hour
	// journalCompactAfter is how many appends a compaction follows.
	journalCompactAfter = 1024
	// maxResolutions is how many resolutions an inventory reports.
	maxResolutions = 16
)

// JournalOp is a runtime or plugin call the journal records.
type JournalOp string

// The journaled calls (design §4.19, "Records"). Every call that can
// create, start or attach is recorded before it is made; every release too.
// The migration calls (Migrate, CancelMigration, keyed by their attempt;
// PrepareMigration and Promote, keyed by the target's machine or grant)
// are journaled by the migration path.
const (
	JournalCreateMachine    JournalOp = "CreateMachine"
	JournalUpdatePower      JournalOp = "UpdatePower"
	JournalAttachInterface  JournalOp = "AttachInterface"
	JournalAttachVolume     JournalOp = "AttachVolume"
	JournalAttach           JournalOp = "Attach"
	JournalStage            JournalOp = "Stage"
	JournalDetachInterface  JournalOp = "DetachInterface"
	JournalDetachVolume     JournalOp = "DetachVolume"
	JournalDetach           JournalOp = "Detach"
	JournalUnstage          JournalOp = "Unstage"
	JournalDeleteMachine    JournalOp = "DeleteMachine"
	JournalMigrate          JournalOp = "Migrate"
	JournalCancelMigration  JournalOp = "CancelMigration"
	JournalPrepareMigration JournalOp = "PrepareMigration"
	// JournalPromote is a migration target's Promote: of the machine (a
	// key without Kind), or of one of its interfaces or volumes (its Kind).
	JournalPromote JournalOp = "Promote"
	// JournalKeepMemory is no call: it records, once and before the first
	// Promote, that a migration target goes on with the guest's memory (see
	// Journal.KeepMemory). That it does not is a Promote Failed with
	// ReasonMemoryDropped.
	JournalKeepMemory JournalOp = "KeepMemory"
)

// opens is the attach that each release closes: the release's Done closes
// every open entry of its key.
var opens = map[JournalOp]JournalOp{
	JournalDetachInterface: JournalAttachInterface,
	JournalDetachVolume:    JournalAttachVolume,
	JournalDetach:          JournalAttach,
	JournalUnstage:         JournalStage,
}

// attaches says whether op opens an attachment: it counts as possibly
// attached from its intent until a release of its key is Done.
func attaches(op JournalOp) bool {
	return slices.Contains(slices.Collect(maps.Values(opens)), op)
}

// releases says whether op releases: it is made even when its intent cannot
// be recorded, and never leaves an unresolved operation.
func releases(op JournalOp) bool {
	_, ok := opens[op]
	return ok || op == JournalDeleteMachine
}

// JournalState is what the journal knows of a call's outcome (design §4.19,
// §4.22.3): persisted with every record and read back unchanged.
type JournalState string

const (
	// JournalPending: the call is issued, its outcome not known yet. A
	// Pending entry of an earlier session reads back Uncertain.
	JournalPending JournalState = "Pending"
	// JournalUncertain: the call may have taken effect, and no answer said
	// how. Reported as an unresolved operation until resolved.
	JournalUncertain JournalState = "Uncertain"
	// JournalCompletionPending: an uncertain completion that may be
	// repeated safely (§4.22.3); not an unresolved operation. Set by the
	// migration path.
	JournalCompletionPending JournalState = "CompletionPending"
	// JournalCompleted: the call's effect is established (Done).
	JournalCompleted JournalState = "Completed"
	// JournalFailed: the call definitely had no effect, or (an attach
	// answered with an error) is held open until released.
	JournalFailed JournalState = "Failed"
)

// The kinds of attachment a key names.
const (
	AttachmentNetwork = "Network"
	AttachmentVolume  = "Volume"
)

// JournalKey is what a call acts on, stable across sessions (design §4.19):
// for a machine its ref and epoch; for an attachment the copy (its ERI
// machine id), epoch, interface or volume name, plugin, and the grant (its
// ERI attachment id). A migration attempt (M3) keys on its attempt id and
// endpoint as well.
type JournalKey struct {
	// Machine is the ERI machine id (see machineID), MachineUID the
	// Machine's UID, Epoch the instance's or (a volume plugin's) the volume's
	// epoch.
	Machine    string `json:"machine,omitempty"`
	MachineUID string `json:"machineUID,omitempty"`
	Epoch      int64  `json:"epoch,omitempty"`
	// Kind (AttachmentNetwork, AttachmentVolume), Attachment (the ERI
	// attachment id), Name (the interface or volume) and Plugin name a
	// plugin attachment.
	Kind       string `json:"kind,omitempty"`
	Attachment string `json:"attachment,omitempty"`
	Name       string `json:"name,omitempty"`
	Plugin     string `json:"plugin,omitempty"`
	// Attempt and Endpoint name a migration attempt.
	Attempt  string `json:"attempt,omitempty"`
	Endpoint string `json:"endpoint,omitempty"`
	// Intent is a runtime AttachInterface's or AttachVolume's device: a
	// fingerprint of its non-secret fields (fingerprint), so that a device
	// of the same name with other content, another attachment's, is another
	// key; its Attachment is the device's attachment_id, when it has one.
	// Generation is an UpdatePower's (0: none).
	Intent     string `json:"intent,omitempty"`
	Generation int64  `json:"generation,omitempty"`
}

// JournalEntry is one recorded call.
type JournalEntry struct {
	// ID is the entry's number, higher than that of every entry before it, also of
	// those that were dropped. It is the order of an AttachVolume or a DetachVolume
	// (AttachVolumeRequest.order).
	ID      uint64 `json:"id"`
	Session string `json:"session"`
	HostUID string `json:"hostUID,omitempty"`
	// Boot is the host's boot that the call was made in, "" if that is not known. A
	// call ends with the process that took it, so one of an earlier boot is on its
	// way no more (M5 contracts, 13.17.13).
	Boot  string       `json:"boot,omitempty"`
	Op    JournalOp    `json:"op"`
	Key   JournalKey   `json:"key"`
	State JournalState `json:"state"`
	// Open: an attach that counts as possibly attached until a Done release
	// of its key.
	Open    bool       `json:"open,omitempty"`
	BegunAt time.Time  `json:"begunAt"`
	EndedAt *time.Time `json:"endedAt,omitempty"`
	Message string     `json:"message,omitempty"`
	// Phase is the ERI MigrationPhase a migration call's answer named, if
	// any.
	Phase string `json:"phase,omitempty"`
	// Resolved: an uncertain entry the computelet (the machine listed, the
	// attachment released) or an operator (an audit record) resolved.
	Resolved string `json:"resolved,omitempty"`
	// Completion: when its intent was recorded, the call was an idempotent
	// completion of a committed migration, every condition of [af] §4.22.3
	// checked (see CompletionConditions). Left open, it is
	// CompletionPending, not Uncertain, also when read back by a later
	// session: the classification is the record's, never re-derived.
	Completion bool `json:"completion,omitempty"`
	// Promised is the provider (its Identity's) whose endpoint listed the
	// operation in eri.ectobase.dev/safe-retry when the call was made; ""
	// when it did not. Only a call made under the promise is resolved by a
	// repeat or a release, and only while the same provider still promises
	// it (EndSafe): a promise gained later says nothing of the copies an
	// older version left in flight, one lost since keeps no tombstone.
	Promised string `json:"promised,omitempty"`
	// Reason is why a Failed call failed for good: ReasonExecutionStateLost
	// for a Promote whose machine's received execution state is gone,
	// ReasonMemoryDropped for one that may not go on with it. No Promote of its
	// key is made again (PromoteBarred).
	Reason string `json:"reason,omitempty"`
}

// ReasonExecutionStateLost is the Reason of a Promote answered
// EXECUTION_STATE_LOST, or whose machine it observed shows the loss ([af]
// §4.22.2, "The recovery path").
const ReasonExecutionStateLost = "ExecutionStateLost"

// ReasonMemoryDropped is the Reason of a Promote that is not made because the
// guest's memory may not match its volumes (see memoryMatches).
const ReasonMemoryDropped = runtimev1alpha1.ReasonMemoryDropped

// retainedUntilRetired says whether e is kept until its machine is
// retired (Forget), however old: a migration call (its record binds the
// attempt to its machine and endpoint), the decision to keep a guest's memory
// (it is not made again), and a Promote of an execution state that is lost or
// dropped (it keeps its key from being promoted again).
func (e *JournalEntry) retainedUntilRetired() bool {
	return (e.Key.Attempt != "" || e.Op == JournalKeepMemory || e.bars()) && e.Resolved != resolvedRetired
}

// bars says whether e is a runtime Promote that Failed for good.
func (e *JournalEntry) bars() bool {
	return e.Op == JournalPromote && e.Key.Kind == "" && (e.Reason == ReasonExecutionStateLost || e.Reason == ReasonMemoryDropped)
}

// pendingState is what a call left Pending becomes once no answer can come
// (its session ended): a release Failed (its key stays open), a completion
// CompletionPending, anything else Uncertain.
func (e *JournalEntry) pendingState() JournalState {
	switch {
	case releases(e.Op):
		return JournalFailed
	case e.Completion:
		return JournalCompletionPending
	}
	return JournalUncertain
}

// unresolved says whether e is an unresolved operation.
func (e *JournalEntry) unresolved() bool { return e.State == JournalUncertain && e.Resolved == "" }

// unanswered includes a call still in flight and one that needs its
// completion confirmed, as well as an unresolved operation.
func (e *JournalEntry) unanswered() bool {
	return e.State == JournalPending || e.unresolved() || e.State == JournalCompletionPending && e.Resolved == ""
}

// closed says whether e may be dropped once old enough: neither open nor
// unresolved, nor a completion still pending, nor retained until its
// machine is retired.
func (e *JournalEntry) closed() bool {
	if e.retainedUntilRetired() {
		return false
	}
	return !e.Open && !e.unanswered()
}

// answer is what an answered entry says: all that a reader of the journal looks at,
// but not when, in which session and in which words.
type answer struct {
	op                    JournalOp
	key                   JournalKey
	hostUID, boot, reason string
	state                 JournalState
	open, notFound        bool
}

// answer is e's, if it may replace an older entry of the same, or be replaced: e was
// answered, needed no resolution, and is no migration's call.
func (e *JournalEntry) answer() (a answer, ok bool) {
	switch e.Op {
	case JournalPrepareMigration, JournalPromote, JournalMigrate, JournalCancelMigration, JournalKeepMemory:
		return a, false
	}
	if e.State != JournalCompleted && e.State != JournalFailed || e.Resolved != "" || e.Key.Attempt != "" {
		return a, false
	}
	return answer{op: e.Op, key: e.Key, hostUID: e.HostUID, boot: e.Boot, reason: e.Reason,
		state: e.State, open: e.Open, notFound: e.Message == answeredNotFound}, true
}

// replaced are the IDs of the entries of which a newer one says the same. The computelet
// repeats its calls for every running machine at each resync, and each repeat has an
// entry of its own, as a crash may leave it without an answer (models/tla,
// JournalResolution).
func replaced(entries map[uint64]*JournalEntry) []uint64 {
	newest := map[answer]uint64{}
	for id, e := range entries {
		if a, ok := e.answer(); ok {
			newest[a] = max(newest[a], id)
		}
	}
	var out []uint64
	for id, e := range entries {
		if a, ok := e.answer(); ok && id != newest[a] {
			out = append(out, id)
		}
	}
	return out
}

// How the computelet resolves an uncertain call (design §4.19,
// §4.22.1).
const (
	// resolvedAnswered: a later call of the same attempt was answered, which
	// established the attempt's outcome at the provider.
	resolvedAnswered = "answered"
	// resolvedRetired: the attempt's source machine was deleted; its epoch
	// is retired, and no call names the attempt again.
	resolvedRetired = "retired"
	// resolvedListed: the runtime lists what the call would have done: the
	// machine a create made, the attempt a Migrate started, the device an AttachVolume or
	// AttachInterface plugged or the machine a power-on started (ResolveListed).
	resolvedListed = "listed"
	// resolvedRetried: a repeat of the call with the same key was answered
	// OK by an endpoint that lists the operation in
	// eri.ectobase.dev/safe-retry: its effect is established, and a delayed
	// copy of the call never undoes a later release (EndSafe).
	resolvedRetried = "retried"
	// resolvedReleased: a release of the attachment's identity was Done, at
	// an endpoint that lists the attach in eri.ectobase.dev/safe-retry or in a
	// later boot than the attach's: the attachment is gone, and a delayed copy
	// of the attach is refused, or there is none.
	resolvedReleased = "released"
	// resolvedDeleted: DeleteMachine of the call's machine was answered, OK or
	// NotFound: no call about it has an effect any more, however late, at any
	// MachineRuntime (machine.proto, DeleteMachine).
	resolvedDeleted = "deleted"
	// resolvedPoweredOff: a power-off of a later generation was answered OK by an
	// endpoint that lists UpdatePower in eri.ectobase.dev/safe-retry: a copy of the
	// power-on that comes now is refused (PoweredOff).
	resolvedPoweredOff = "powered-off"
	// resolvedByOperator precedes the outcome that an operator found (ResolveJournal).
	resolvedByOperator = "operator:"
)

// answeredNotFound is the message of a release whose endpoint says that there is no
// such thing: it answered NotFound, or a plugin said NEVER_STAGED (sessionConn.forgot).
const answeredNotFound = "NotFound"

// The audit record kinds.
const (
	AuditInit    = "Init"
	AuditResolve = "Resolve"
)

// JournalAudit is an audited record: the journal's initialisation (and the
// journal it replaces), or an operator's resolution of an entry.
type JournalAudit struct {
	Kind      string    `json:"kind"`
	Operator  string    `json:"operator"`
	At        time.Time `json:"at"`
	BootID    string    `json:"bootID,omitempty"`
	Replacing string    `json:"replacing,omitempty"`
	Entry     uint64    `json:"entry,omitempty"`
	Op        JournalOp `json:"op,omitempty"`
	Outcome   string    `json:"outcome,omitempty"`
	Reason    string    `json:"reason,omitempty"`
}

// journalHeader opens a journal file.
type journalHeader struct {
	JournalID  string    `json:"journalID"`
	Generation int64     `json:"generation"`
	Created    time.Time `json:"created"`
	// Next is the number of the next entry when the file was written: the entries in
	// it may be older than others that were dropped.
	Next uint64 `json:"next,omitempty"`
}

// journalLine is one line of the file: "<crc32 hex> <json>\n".
type journalLine struct {
	Header *journalHeader `json:"header,omitempty"`
	Entry  *JournalEntry  `json:"entry,omitempty"`
	Audit  *JournalAudit  `json:"audit,omitempty"`
	// Runtime is the machine runtime that has machines from here on, "" for
	// none (see Journal.HoldRuntime).
	Runtime *string `json:"runtime,omitempty"`
	// HostGeneration is the name that the host works under from here on (see
	// Journal.TakeGeneration).
	HostGeneration *journalHostGeneration `json:"hostGeneration,omitempty"`
}

// journalHostGeneration is a name of the host, and the boot it was taken in.
type journalHostGeneration struct {
	Name   string `json:"name"`
	BootID string `json:"bootID"`
}

// journalMarker is `journal init`'s marker.
type journalMarker struct {
	JournalID string       `json:"journalID"`
	Audit     JournalAudit `json:"audit"`
}

// The InventoryComplete reasons a journal gives.
const (
	ReasonJournalUnreadable = runtimev1alpha1.ReasonJournalUnreadable
	ReasonJournalMissing    = runtimev1alpha1.ReasonJournalMissing
	ReasonJournalMismatch   = runtimev1alpha1.ReasonJournalMismatch
	ReasonJournalUnwritable = runtimev1alpha1.ReasonJournalUnwritable
)

// JournalError is why a journal is not usable, with its InventoryComplete
// reason.
type JournalError struct {
	Reason string
	Err    error
}

func (e *JournalError) Error() string { return e.Reason + ": " + e.Err.Error() }
func (e *JournalError) Unwrap() error { return e.Err }

// JournalReason is err's InventoryComplete reason, "" if it has none.
func JournalReason(err error) string {
	var je *JournalError
	if errors.As(err, &je) {
		return je.Reason
	}
	return ""
}

func journalErr(reason, format string, args ...any) error {
	return &JournalError{Reason: reason, Err: fmt.Errorf(format, args...)}
}

// ErrJournalUnwritable: an intent could not be recorded durably, so the
// call is not made (a release is made anyway).
var ErrJournalUnwritable = errors.New("the operation journal cannot be written")

// ErrJournalUnverified: the journal was not verified against the host
// Lease's evidence yet, or failed it; nothing is recorded.
var ErrJournalUnverified = errors.New("the operation journal is not verified")

// Fault points of a journal's writes, for tests (Options.JournalFault).
const (
	faultAppend           = "append"
	faultAppendTorn       = "append-torn"
	faultTruncate         = "truncate"
	faultCompactWritten   = "compact-written"
	faultCompactSynced    = "compact-synced"
	faultCompactRenamed   = "compact-renamed"
	faultCompactDirSynced = "compact-dir-synced"
	// faultIntentRecorded: an intent is durable, its call not made yet.
	faultIntentRecorded = "intent-recorded"
	// faultOutcome: a call was answered, its outcome not recorded yet.
	faultOutcome = "outcome"
)

// The fault points Options.JournalFault is asked at (design §7 #38): an
// error there fails the write, as a full filesystem (ENOSPC) does, or
// stands for the computelet's crash at that point.
const (
	// JournalFaultAppend: before each record is appended.
	JournalFaultAppend = faultAppend
	// JournalFaultIntentRecorded: once an intent is durable, before its
	// call is made.
	JournalFaultIntentRecorded = faultIntentRecorded
	// JournalFaultOutcome: once a call was answered, before its outcome is
	// recorded.
	JournalFaultOutcome = faultOutcome
	// JournalFaultCompactWritten, JournalFaultCompactSynced,
	// JournalFaultCompactRenamed and JournalFaultCompactDirSynced: at each
	// step of a compaction's rewrite.
	JournalFaultCompactWritten   = faultCompactWritten
	JournalFaultCompactSynced    = faultCompactSynced
	JournalFaultCompactRenamed   = faultCompactRenamed
	JournalFaultCompactDirSynced = faultCompactDirSynced
)

// Journal is the computelet's operation journal (cell allocation and
// fencing design §4.19, T5): an append-only file of fsynced records. Each
// call that can create, start or attach, and each release, is recorded as
// an intent before it is made, and its outcome after; a crash leaves the
// intent, which the next session reads back Uncertain. It tells the
// inventory which attachments are open and which operations are
// unresolved. Without a directory (tests) it is kept in memory, usable at
// once, and names no journal on the Lease.
//
// A journal has an ID, chosen once by `journal init`, and a generation each
// compaction raises; the host Lease's AnnotationJournal names both, so a
// lost journal, another host's, or a restored older copy is told apart
// from a new host (Verify).
type Journal struct {
	dir     string
	session string
	// hostUID is the incarnation this session serves, recorded with each
	// intent.
	hostUID string
	// boot is the host's present boot, recorded with each intent.
	boot string

	mu       sync.Mutex
	disk     error // why the journal on disk was not loaded; nil once it was
	found    bool  // a journal file with a header exists
	marker   *journalMarker
	verified error // nil once Verify passed
	id       string
	gen      int64
	entries  map[uint64]*JournalEntry
	audits   []JournalAudit
	// next is the number of the next entry. It never goes back.
	next uint64
	// runtime is the provider name of the machine runtime that has machines, or
	// may have, "" for none. made counts what may have given it one.
	runtime string
	made    uint64
	// generation is the last name that the host took, nil for none.
	generation *journalHostGeneration
	appended   int
	f          *os.File
	// size is how many bytes of the file hold complete records: where the
	// next append goes. A torn tail beyond it (an append a crash or a
	// failed write cut short) is truncated before anything is appended.
	size int64
	// broken is why a write failed and left the file in a state not known;
	// nothing is recorded until Verify reads the journal again (Broken).
	broken error

	// fault, if set, fails a write at a step, a call's steps with its
	// entry (tests); now is the clock.
	fault func(step string, e *JournalEntry) error
	now   func() time.Time
	// replaced is the function of that name, or what a test compares it with.
	replaced func(map[uint64]*JournalEntry) []uint64
}

// OpenJournal reads the journal in dir for a new session. It never fails:
// what it found is judged by Verify. "" keeps the journal in memory.
func OpenJournal(dir string) *Journal {
	j := &Journal{dir: dir, session: string(uuid.NewUUID()), entries: map[uint64]*JournalEntry{}, now: time.Now, replaced: replaced, next: 1}
	if dir == "" {
		j.id, j.gen, j.found = string(uuid.NewUUID()), 1, true
		return j
	}
	j.reload()
	return j
}

// reload reads the journal from disk afresh. The caller holds j.mu, or j is
// not shared yet.
func (j *Journal) reload() {
	// Not next: a number that this process gave is given to nothing else.
	j.entries, j.audits, j.found, j.marker, j.id, j.gen = map[uint64]*JournalEntry{}, nil, false, nil, "", 0
	j.size, j.broken, j.runtime, j.generation = 0, nil, "", nil
	j.disk = j.load()
}

// Session is the session the journal records this process's calls under.
func (j *Journal) Session() string { return j.session }

// SetHostUID is the incarnation this session serves.
func (j *Journal) SetHostUID(uid string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.hostUID = uid
}

// SetBoot is the host's present boot, which the calls are recorded with.
func (j *Journal) SetBoot(id string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.boot = id
}

// load reads the journal file, or the init marker without one.
func (j *Journal) load() error {
	b, err := os.ReadFile(filepath.Join(j.dir, journalFile))
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return j.loadMarker()
	case err != nil:
		return journalErr(ReasonJournalUnreadable, "reading the journal: %w", err)
	}
	// A last line without its newline is an append a crash (or a failed
	// write) cut short: its intent's call was never made (Begin returns
	// only once it is synced). It is no record, and openAppend truncates it
	// before the next append, which would otherwise continue the torn line
	// and leave the journal unreadable.
	j.size = int64(bytes.LastIndexByte(b, '\n') + 1)
	lines := bytes.Split(b[:j.size], []byte("\n"))
	lines = lines[:len(lines)-1]
	if len(lines) == 0 {
		return j.loadMarker()
	}
	for i, raw := range lines {
		l, err := decodeLine(raw)
		if err != nil {
			return journalErr(ReasonJournalUnreadable, "the journal's line %d: %w", i+1, err)
		}
		switch {
		case i == 0 && l.Header == nil:
			return journalErr(ReasonJournalUnreadable, "the journal has no header")
		case l.Header != nil && i != 0:
			return journalErr(ReasonJournalUnreadable, "the journal's line %d is a second header", i+1)
		case l.Header != nil:
			j.id, j.gen, j.found = l.Header.JournalID, l.Header.Generation, true
			j.next = max(j.next, l.Header.Next)
		case l.Entry != nil:
			e := *l.Entry
			j.entries[e.ID] = &e
			j.next = max(j.next, e.ID+1)
		case l.Audit != nil:
			j.audits = append(j.audits, *l.Audit)
		case l.Runtime != nil:
			j.runtime = *l.Runtime
		case l.HostGeneration != nil:
			j.generation = l.HostGeneration
		default:
			return journalErr(ReasonJournalUnreadable, "the journal's line %d is empty", i+1)
		}
	}
	// A call an earlier session issued and never saw answered may have
	// taken effect: Uncertain, or CompletionPending for a completion. A
	// release that was never answered leaves its key open, and is no
	// unresolved operation.
	for _, e := range j.entries {
		if e.State == JournalPending {
			e.State, e.Message = e.pendingState(), "not answered before its session ended"
		}
	}
	return nil
}

// loadMarker reads `journal init`'s marker, if any.
func (j *Journal) loadMarker() error {
	b, err := os.ReadFile(filepath.Join(j.dir, journalInitMarker))
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return journalErr(ReasonJournalUnreadable, "reading the journal's init marker: %w", err)
	}
	m := &journalMarker{}
	if err := json.Unmarshal(b, m); err != nil || m.JournalID == "" {
		return journalErr(ReasonJournalUnreadable, "the journal's init marker is corrupt")
	}
	j.marker = m
	return nil
}

// Verify judges the journal against annotation, the host Lease's
// AnnotationJournal ("" when absent), per the table of design §4.19, and
// makes it usable if it passes. A journal that is absent where its init
// marker is present and no Lease names one is created, empty, its first
// record auditing the initialisation.
func (j *Journal) Verify(annotation string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.verified = j.verify(annotation)
	return j.verified
}

func (j *Journal) verify(annotation string) error {
	if j.dir == "" {
		return nil
	}
	// Read again: a journal opened before the host lock was taken may have
	// changed since.
	j.reload()
	if j.disk != nil {
		return j.disk
	}
	var annID string
	var annGen int64
	if annotation != "" {
		id, g, ok := strings.Cut(annotation, "/")
		gen, err := strconv.ParseInt(g, 10, 64)
		if !ok || err != nil {
			return journalErr(ReasonJournalUnreadable, "the host Lease names journal %q, not <journalID>/<generation>", annotation)
		}
		annID, annGen = id, gen
	}
	switch {
	case !j.found && annotation != "":
		return journalErr(ReasonJournalMissing, "the host Lease names journal %s, and there is none: an established host lost its journal", annotation)
	case !j.found && j.marker == nil:
		return journalErr(ReasonJournalMissing, "there is no journal, and no `journal init` marker: never silently empty")
	case !j.found:
		return j.create()
	case annotation != "" && annID != j.id:
		return journalErr(ReasonJournalMismatch, "the journal is %s, the host Lease names %s", j.id, annID)
	case annGen > j.gen:
		return journalErr(ReasonJournalUnreadable, "the journal is at generation %d, below the host Lease's %d: an older copy", j.gen, annGen)
	}
	return j.openAppend()
}

// create writes a new journal from the init marker, then consumes it.
func (j *Journal) create() error {
	j.id, j.gen = j.marker.JournalID, 1
	j.audits = []JournalAudit{j.marker.Audit}
	if err := j.rewrite(); err != nil {
		return journalErr(ReasonJournalUnwritable, "creating the journal: %w", err)
	}
	j.found = true
	if err := os.Remove(filepath.Join(j.dir, journalInitMarker)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return journalErr(ReasonJournalUnwritable, "consuming the init marker: %w", err)
	}
	if err := syncDir(j.dir); err != nil {
		return journalErr(ReasonJournalUnwritable, "%w", err)
	}
	j.marker = nil
	return j.openAppend()
}

// openAppend opens the file for appends, its torn tail, if any, first
// truncated to the complete records the journal read (size), and synced.
func (j *Journal) openAppend() error {
	if j.f != nil {
		_ = j.f.Close()
		j.f = nil
	}
	f, err := os.OpenFile(filepath.Join(j.dir, journalFile), os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return journalErr(ReasonJournalUnwritable, "opening the journal: %w", err)
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return journalErr(ReasonJournalUnwritable, "reading the journal's size: %w", err)
	}
	switch {
	case st.Size() < j.size:
		_ = f.Close()
		return journalErr(ReasonJournalUnreadable, "the journal holds %d bytes, fewer than the %d read: it changed since", st.Size(), j.size)
	case st.Size() > j.size:
		if err := j.truncate(f); err != nil {
			_ = f.Close()
			return journalErr(ReasonJournalUnwritable, "truncating the journal's torn tail: %w", err)
		}
	}
	j.f = f
	return nil
}

// truncate cuts f back to the journal's complete records, and syncs it.
func (j *Journal) truncate(f *os.File) error {
	if err := j.faultAt(faultTruncate); err != nil {
		return err
	}
	if err := f.Truncate(j.size); err != nil {
		return err
	}
	return f.Sync()
}

// Broken says whether a write failed and left the file in a state not
// known: nothing is recorded until Verify reads the journal again.
func (j *Journal) Broken() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.broken != nil
}

// Err is why the journal is not usable: nil once Verify passed.
func (j *Journal) Err() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.verified == nil && j.broken != nil {
		return journalErr(ReasonJournalUnwritable, "an earlier write failed: %w", j.broken)
	}
	if j.verified == nil && j.dir != "" && j.f == nil {
		return ErrJournalUnverified
	}
	return j.verified
}

// Annotation is the AnnotationJournal value this journal's host Lease
// carries, "" for a journal in memory or one not verified.
func (j *Journal) Annotation() string {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.dir == "" || j.verified != nil || j.broken != nil || j.f == nil {
		return ""
	}
	return fmt.Sprintf("%s/%d", j.id, j.gen)
}

// ID and Generation name the journal (InventoryJournal).
func (j *Journal) ID() (string, int64) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.id, j.gen
}

// Begin records the intent of op on key, durably, before the call: Pending
// (and, for an attach, open). A journal that cannot record it answers
// ErrJournalUnwritable (or ErrJournalUnverified): the call is not made,
// unless it releases.
func (j *Journal) Begin(op JournalOp, key JournalKey) (uint64, error) {
	return j.BeginPromised(op, key, "")
}

// BeginPromised is Begin, recording that provider promised safe retry of
// the call as it is made ("" for none; see JournalEntry.Promised).
func (j *Journal) BeginPromised(op JournalOp, key JournalKey, provider string) (uint64, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	id, err := j.begin(op, key, provider)
	return id, err
}

// begin is Begin. The caller holds j.mu.
func (j *Journal) begin(op JournalOp, key JournalKey, promised string) (uint64, error) {
	if err := j.usable(); err != nil {
		return 0, err
	}
	e := &JournalEntry{ID: j.next, Session: j.session, HostUID: j.hostUID, Boot: j.boot, Op: op, Key: key, State: JournalPending,
		Open: attaches(op), BegunAt: j.now(), Promised: promised}
	if err := j.append(journalLine{Entry: e}); err != nil {
		return 0, err
	}
	j.next++
	j.entries[e.ID] = e
	if err := j.faultFor(faultIntentRecorded, e); err != nil {
		return 0, fmt.Errorf("%w: %w", ErrJournalUnwritable, err)
	}
	return e.ID, nil
}

// Next is the number that the next entry gets, higher than that of every call made
// before. It is the order of a DetachVolume that is made without an entry, as the journal
// cannot be written: every AttachVolume sent before has a lower one, and is refused after
// it. The next one has the same, and is not.
func (j *Journal) Next() uint64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.next
}

// Above lets the next entry have a higher number than order, the highest that the machine
// runtime has on record (Machine.volume_order). It is higher than every number of this
// journal if the journal is newer than the runtime's machines, because the one before it
// was lost: the runtime would refuse each AttachVolume until the numbers got there. Nothing
// is written: the next entry has the number, and until then the runtime says it again.
func (j *Journal) Above(order uint64) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.next = max(j.next, order+1)
}

// usable refuses a journal that is not verified. The caller holds j.mu.
func (j *Journal) usable() error {
	if j.verified != nil {
		return fmt.Errorf("%w: %w", ErrJournalUnverified, j.verified)
	}
	if j.broken != nil {
		return fmt.Errorf("%w: an earlier write failed: %w", ErrJournalUnwritable, j.broken)
	}
	if j.dir != "" && j.f == nil {
		return ErrJournalUnverified
	}
	return nil
}

// End records the outcome of entry id, as EndSafe does for an endpoint
// that promises no safe retry.
func (j *Journal) End(id uint64, state JournalState, message string) error {
	return j.EndSafe(id, state, message, "")
}

// EndSafe records the outcome of entry id. An entry the journal does not
// hold (its intent was not recorded) is ignored. provider is the provider
// whose endpoint answered the call OK and lists its operation, or (a
// release) the attach it releases, in eri.ectobase.dev/safe-retry now; ""
// when it does not (safe: an uncertain entry made under the same
// provider's promise, see promisedBy):
//   - a release that is Done closes every open entry of its key (released);
//     it resolves an uncertain one only when safe or, at a plugin, when the
//     attach is of another boot, and only of the attachment identity it names:
//     otherwise a delayed copy of the attach may still set it up, and the entry
//     stays open and unresolved. A DetachVolume does so for an AttachVolume with a
//     lower number only, as the runtime refuses no other;
//   - a plugin's release answered NotFound (or NEVER_STAGED, see
//     sessionConn.forgot) is no release. The plugin may have lost
//     what it knew, while the host still has the device. It closes only an attach
//     of another boot: the restart of the host took the device, whatever the
//     plugin remembers;
//   - a DeleteMachine that is Done closes and resolves every call about the
//     machine that has ended, whoever answers it (see deletedBy);
//   - an attach, create or power-on Completed and safe resolves every
//     uncertain entry of the same op and key (retriable): its effect is
//     established, and no delayed copy undoes a later release. A call that
//     failed resolves nothing. An AttachVolume does so although each repeat has a
//     number of its own: a copy of the earlier call finds the volume there and
//     changes nothing, as long as no release was sent. The entry stays open, so
//     every release of it is recorded after it and has a higher number, and from
//     then on the runtime refuses the copy.
func (j *Journal) EndSafe(id uint64, state JournalState, message string, provider string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	e, ok := j.entries[id]
	if !ok {
		return nil
	}
	if err := j.faultFor(faultOutcome, e); err != nil {
		return fmt.Errorf("%w: %w", ErrJournalUnwritable, err)
	}
	now := j.now()
	upd := *e
	upd.State, upd.Message, upd.EndedAt = state, message, &now
	changed := []*JournalEntry{&upd}
	_, release := opens[e.Op]
	absent := release && state == JournalFailed && message == answeredNotFound
	if state == JournalCompleted || absent {
		for _, oid := range slices.Sorted(maps.Keys(j.entries)) {
			if o := j.entries[oid]; oid != id && (!absent || otherBoot(o, e)) {
				if c := resolvedBy(o, e, provider); c != nil {
					changed = append(changed, c)
				}
			}
		}
	}
	for _, c := range changed {
		if err := j.append(journalLine{Entry: c}); err != nil {
			return err
		}
		j.entries[c.ID] = c
	}
	return nil
}

// BeginAttempt records the intent of op, a migration call (Migrate,
// CancelMigration) of attempt, of the source machine ref to endpoint, as
// Begin does ([af] §4.22.1). An attempt is bound to its machine, epoch and
// endpoint: naming it with others is refused (ErrInvalid), and nothing is
// recorded.
func (j *Journal) BeginAttempt(op JournalOp, attempt string, ref *machinev1alpha1.MachineRef, endpoint string) (uint64, error) {
	if attempt == "" {
		return 0, fmt.Errorf("%w: a migration call without an attempt id", ErrInvalid)
	}
	key := JournalKey{Machine: ref.GetId(), MachineUID: ref.GetMachineId(), Epoch: ref.GetEpoch(), Attempt: attempt, Endpoint: endpoint}
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, e := range j.entries {
		if attemptCall(e) && e.Key.Attempt == attempt && e.Resolved != resolvedRetired && e.Key != key {
			return 0, fmt.Errorf("%w: the journal binds attempt %s to machine %s (epoch %d) and endpoint %s", ErrInvalid, attempt, e.Key.Machine, e.Key.Epoch, e.Key.Endpoint)
		}
	}
	return j.begin(op, key, "")
}

// EndAttempt records the outcome of the migration call id, with the phase
// its answer named (MIGRATION_PHASE_UNSPECIFIED: none). A call answered
// (Completed) establishes its attempt's outcome at the provider: it
// resolves every uncertain call of the same attempt ([af] §4.19: an
// unanswered Migrate is resolved by the answer of a repeated call of its
// attempt, which is idempotent per attempt).
func (j *Journal) EndAttempt(id uint64, state JournalState, phase machinev1alpha1.MigrationPhase, message string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	e, ok := j.entries[id]
	if !ok {
		return nil
	}
	if err := j.faultFor(faultOutcome, e); err != nil {
		return fmt.Errorf("%w: %w", ErrJournalUnwritable, err)
	}
	now := j.now()
	upd := *e
	upd.State, upd.Message, upd.EndedAt = state, message, &now
	if phase != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_UNSPECIFIED {
		upd.Phase = phase.String()
	}
	changed := []*JournalEntry{&upd}
	if state == JournalCompleted {
		for _, oid := range slices.Sorted(maps.Keys(j.entries)) {
			if o := j.entries[oid]; oid != id && o.Key == e.Key && o.unresolved() {
				c := *o
				c.Resolved = resolvedAnswered
				changed = append(changed, &c)
			}
		}
	}
	for _, c := range changed {
		if err := j.append(journalLine{Entry: c}); err != nil {
			return err
		}
		j.entries[c.ID] = c
	}
	return nil
}

// AttemptCalls are the last recorded Migrate and CancelMigration of
// attempt, by op, and whether the journal holds any (a retired attempt's
// are not held).
func (j *Journal) AttemptCalls(attempt string) (map[JournalOp]JournalEntry, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	out := map[JournalOp]JournalEntry{}
	for _, id := range slices.Sorted(maps.Keys(j.entries)) {
		if e := j.entries[id]; attemptCall(e) && e.Key.Attempt == attempt && e.Resolved != resolvedRetired {
			out[e.Op] = *e
		}
	}
	return out, len(out) > 0
}

// Forget retires the migration calls of machine id, once it is deleted:
// its epoch is retired, as its attempts' tombstones are on the host, and no
// call names them again ([af] §4.22.1). An uncertain or pending one is
// resolved: the machine it would have transferred, received or promoted
// is gone, and a late call of it finds none. Retired entries are dropped
// by a compaction once old enough.
func (j *Journal) Forget(id string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, eid := range slices.Sorted(maps.Keys(j.entries)) {
		e := j.entries[eid]
		if !machineCall(e) || e.Key.Machine != id || e.Resolved == resolvedRetired {
			continue
		}
		c := *e
		c.Resolved = resolvedRetired
		if c.EndedAt == nil {
			now := j.now()
			c.EndedAt = &now
		}
		if err := j.append(journalLine{Entry: &c}); err != nil {
			return err
		}
		j.entries[c.ID] = &c
	}
	return nil
}

// HoldRuntime records, before the first machine is made at it and after the intent
// to make it, that the machine runtime called provider has machines. From then on no other runtime's answer
// counts (Runtime): that a machine is not there is evidence that it ended only if
// the runtime that had it says so.
func (j *Journal) HoldRuntime(provider string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.made++
	if j.runtime == provider {
		return nil
	}
	if err := j.usable(); err != nil {
		return err
	}
	if j.runtime != "" {
		return otherRuntime(j.runtime, provider)
	}
	return j.setRuntime(provider)
}

// ReleaseRuntime records that the machine runtime has no machines, as it listed
// none. since is Made of before it was asked: a machine that may have been made
// since, or one whose making has no known outcome, keeps the record. So does a
// journal that cannot be written.
func (j *Journal) ReleaseRuntime(since uint64) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.runtime == "" || j.made != since || j.usable() != nil {
		return
	}
	for _, e := range j.entries {
		if makesMachine(e.Op) && (e.State == JournalPending || e.unresolved()) {
			return
		}
	}
	_ = j.setRuntime("")
}

// setRuntime records runtime. The caller holds j.mu.
func (j *Journal) setRuntime(runtime string) error {
	if err := j.append(journalLine{Runtime: &runtime}); err != nil {
		return err
	}
	j.runtime = runtime
	return nil
}

// Runtime is the provider name of the machine runtime that has machines, or may
// have, "" for none.
func (j *Journal) Runtime() string {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.runtime
}

// Made counts the calls that may have given the machine runtime a machine.
func (j *Journal) Made() uint64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.made
}

// TakeGeneration records name, durably, as the one the host works under in its
// present boot. The computelet does so before it writes the name on the Host. After
// a restore of the cell the Host shows an older name, and this record tells the host
// that it does not work under that one (M5 contracts, 13.17.9).
func (j *Journal) TakeGeneration(name string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.usable(); err != nil {
		return err
	}
	g := &journalHostGeneration{Name: name, BootID: j.boot}
	if err := j.append(journalLine{HostGeneration: g}); err != nil {
		return err
	}
	j.generation = g
	return nil
}

// HostGeneration is the last name that the host took in its present boot, "" if it
// took none. known is false while the journal cannot be used: it says nothing then.
func (j *Journal) HostGeneration() (name string, known bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.usable() != nil {
		return "", false
	}
	if j.generation == nil || j.generation.BootID != j.boot {
		return "", true
	}
	return j.generation.Name, true
}

// earlierBoot says whether e was made in a boot before the present one: nothing of
// it runs or is on its way any more. The caller holds j.mu.
func (j *Journal) earlierBoot(e *JournalEntry) bool {
	return e.Boot != "" && j.boot != "" && e.Boot != j.boot
}

// machinesToSettle names, by ERI id, the machines that a call of this journal may
// still make or change, as its outcome is not known.
//
// A completion that waits to be repeated is one too: nobody repeats it any more.
func (j *Journal) machinesToSettle() map[string]*machinev1alpha1.MachineRef {
	j.mu.Lock()
	defer j.mu.Unlock()
	out := map[string]*machinev1alpha1.MachineRef{}
	for _, e := range j.entries {
		if open := e.unresolved() || e.State == JournalCompletionPending && e.Resolved == ""; open && e.Key.Machine != "" {
			out[e.Key.Machine] = &machinev1alpha1.MachineRef{Id: e.Key.Machine, MachineId: e.Key.MachineUID, Epoch: e.Key.Epoch}
		}
	}
	return out
}

// attachmentsToSettle are the plugin attachments of an earlier boot that were not
// released since, one per key.
func (j *Journal) attachmentsToSettle() []JournalEntry {
	j.mu.Lock()
	defer j.mu.Unlock()
	seen := map[JournalKey]bool{}
	return j.select_(func(e *JournalEntry) bool {
		if !e.Open || e.Key.Kind == "" || !j.earlierBoot(e) || seen[e.Key] {
			return false
		}
		seen[e.Key] = true
		return true
	})
}

// answeredOK says whether the plugin's attach e is known to have been made.
func (e *JournalEntry) answeredOK() bool {
	return e.State == JournalCompleted || e.Resolved == resolvedByOperator+"present"
}

// madeBy says what this journal has of the plugin attachment that op (Attach or
// Stage) made: made, the plugin answered one OK, and held, it did so in this boot and
// none was released since. The binding's revision does not matter: NEVER_STAGED is about
// the attachment on this host, which never stages it again once it is unstaged. And a
// host that let an instance go is never bound to it again (hostscheduler.takeBack).
func (j *Journal) madeBy(op JournalOp, attachment string) (made, held bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, e := range j.entries {
		if e.Op == op && e.Key.Kind != "" && e.Key.Attachment == attachment && e.answeredOK() {
			made, held = true, held || e.Open && !j.earlierBoot(e)
		}
	}
	return made, held
}

// forgotten are the attachments of this boot that their plugin made, and then said it
// does not have (see sessionConn.forgot), one per key.
func (j *Journal) forgotten() []JournalEntry {
	j.mu.Lock()
	defer j.mu.Unlock()
	denied := map[string]bool{}
	for _, e := range j.entries {
		if e.State == JournalFailed && e.Message == answeredNotFound && !j.earlierBoot(e) {
			denied[string(opens[e.Op])+" "+e.Key.Attachment] = true
		}
	}
	seen := map[JournalKey]bool{}
	return j.select_(func(e *JournalEntry) bool {
		if !denied[string(e.Op)+" "+e.Key.Attachment] || !e.Open || e.Key.Kind == "" || !e.answeredOK() || j.earlierBoot(e) || seen[e.Key] {
			return false
		}
		seen[e.Key] = true
		return true
	})
}

// heldNow is what this journal says the host may still have of its present boot:
// open attachments, and machines that a call may still make. An entry of a boot that
// is not known counts as the present one's.
func (j *Journal) heldNow() (attachments, machines []JournalEntry) {
	j.mu.Lock()
	defer j.mu.Unlock()
	seen := map[JournalKey]bool{}
	attachments = j.select_(func(e *JournalEntry) bool {
		if !e.Open || e.Key.Kind == "" || j.earlierBoot(e) || seen[e.Key] {
			return false
		}
		seen[e.Key] = true
		return true
	})
	machines = j.select_(func(e *JournalEntry) bool {
		return makesMachine(e.Op) && !j.earlierBoot(e) && (e.State == JournalPending || e.unresolved())
	})
	return attachments, machines
}

// makesMachine: op gives the machine runtime a machine it did not have.
func makesMachine(op JournalOp) bool {
	return op == JournalCreateMachine || op == JournalPrepareMigration
}

// otherRuntime says that got serves the machine runtime's socket while machines
// of has are on record, and what to do about it.
func otherRuntime(has, got string) error {
	return status.Errorf(codes.Unavailable, "the host has machines of the machine runtime %s, and its socket is served by %s: serve it by %s again, or take the host for lost", has, got, has)
}

// Abandon records every call of this session still Pending as Uncertain
// (a completion CompletionPending, a release Failed): quiescence's deadline
// passed while it was blocked (design §4.19).
func (j *Journal) Abandon() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, id := range slices.Sorted(maps.Keys(j.entries)) {
		e := j.entries[id]
		if e.Session != j.session || e.State != JournalPending {
			continue
		}
		c := *e
		c.State, c.Message = c.pendingState(), "still blocked when the session ended"
		if err := j.append(journalLine{Entry: &c}); err != nil {
			return err
		}
		j.entries[c.ID] = &c
	}
	return nil
}

// effect is what the runtime lists of the key of a call that plugs a device, or of a
// power-on: the machine's device and attachment, or the machine.
func (k JournalKey) effect() JournalKey {
	k.Intent, k.Generation = "", 0
	return k
}

// MachineKey names a machine the runtime lists: its ERI id and epoch.
type MachineKey struct {
	ID    string
	Epoch int64
}

// ResolveListed resolves the uncertain entries the machines the runtime
// lists establish (design §4.19, "Resolving an uncertain operation"):
//   - a CreateMachine whose machine is listed: it exists, and is
//     inventoried as usual. An absent machine resolves nothing: the create
//     may still complete.
//   - a Migrate or CancelMigration whose attempt is listed: the machine of
//     the call's ERI id, Machine UID and epoch reports a migration of the
//     call's attempt and endpoint, in any phase, terminal ones included.
//     The provider holds the attempt, and Migrate and CancelMigration are
//     idempotent per attempt ([af] §4.22.1): a copy of the call still on
//     its way cannot start a second transfer, and the attempt's outcome is
//     the provider's to report from then on. A machine that reports no
//     migration, or another attempt, resolves nothing: the Migrate may
//     still start the attempt.
//   - a PrepareMigration whose target reports a receive of the call's
//     attempt, in any state: the machine of the call's ERI id, Machine UID
//     and epoch is prepared for it, and is accounted as the target it is.
//   - an AttachVolume or AttachInterface whose machine, of the call's ERI id, Machine UID and
//     epoch, has the device of the call's name and attachment, and a power-on whose
//     machine is on. The call took effect and its answer was lost. Of two such power-ons
//     of a machine the list does not tell which one did, and it resolves neither: a
//     power-off that is answered does (PoweredOff). While it is on no pass makes the call again, but a copy of it may still be on its way.
//     So the runtime's provider must have promised safe retry of the call when it
//     was made, and still promise it: then no copy undoes a later DetachVolume or
//     DetachInterface (models/tla, JournalResolution) or a power-off that was sent, which has a
//     higher generation (PowerOrder). given are the entries that were
//     unresolved before the list was asked for: the list tells nothing of a call that
//     was given up later.
//
// promises is the provider that promises safe retry of an operation now, or "". It is
// asked only if a call of given needs it.
//
// Each holds whatever session, incarnation or boot made the call: the
// evidence is the provider's, keyed by the machine and the attempt, not by
// who asked. An entry nothing listed resolves stays unresolved, however
// old: no reboot resolves it; only an answered call of its attempt, its
// source's retirement (Forget) or an operator does.
func (j *Journal) ResolveListed(machines []*machinev1alpha1.Machine, given []JournalEntry, promises func(JournalOp) string) error {
	provider, before := map[JournalOp]string{}, map[uint64]bool{}
	for _, e := range given {
		if e.Op != JournalAttachVolume && e.Op != JournalAttachInterface && e.Op != JournalUpdatePower {
			continue
		}
		before[e.ID] = true
		if _, asked := provider[e.Op]; !asked {
			provider[e.Op] = promises(e.Op)
		}
	}
	created := map[MachineKey]bool{}
	inEffect := map[JournalKey]bool{}
	attempts, receives := map[JournalKey]bool{}, map[JournalKey]bool{}
	for _, m := range machines {
		ref := m.GetRef()
		created[MachineKey{ID: ref.GetId(), Epoch: ref.GetEpoch()}] = true
		key := JournalKey{Machine: ref.GetId(), MachineUID: ref.GetMachineId(), Epoch: ref.GetEpoch()}
		inEffect[key] = m.GetPower() == machinev1alpha1.Power_POWER_ON
		for _, v := range m.GetVolumes() {
			key.Name, key.Attachment = v.GetName(), v.GetAttachmentId()
			inEffect[key] = true
		}
		for _, i := range m.GetInterfaces() {
			key.Name, key.Attachment = i.GetName(), i.GetAttachmentId()
			inEffect[key] = true
		}
		if a := m.GetMigration().GetAttemptId(); a != "" {
			attempts[JournalKey{Machine: ref.GetId(), MachineUID: ref.GetMachineId(), Epoch: ref.GetEpoch(), Attempt: a,
				Endpoint: m.GetMigration().GetTargetEndpoint()}] = true
		}
		if a := m.GetReceive().GetAttemptId(); a != "" {
			receives[JournalKey{Machine: ref.GetId(), MachineUID: ref.GetMachineId(), Epoch: ref.GetEpoch(), Attempt: a}] = true
		}
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	powerOns := map[JournalKey]int{}
	for _, e := range j.entries {
		if e.Op == JournalUpdatePower && e.unresolved() {
			powerOns[e.Key.effect()]++
		}
	}
	for _, id := range slices.Sorted(maps.Keys(j.entries)) {
		e := j.entries[id]
		if !e.unresolved() || e.Op == JournalUpdatePower && powerOns[e.Key.effect()] > 1 {
			continue
		}
		switch {
		case e.Op == JournalCreateMachine && created[MachineKey{ID: e.Key.Machine, Epoch: e.Key.Epoch}]:
		case (e.Op == JournalMigrate || e.Op == JournalCancelMigration) && attempts[e.Key]:
		case e.Op == JournalPrepareMigration && e.Key.Attempt != "" && receives[e.Key]:
		case before[e.ID] && inEffect[e.Key.effect()] && retriable(e.Op, e.Key) && promisedBy(e, provider[e.Op]):
		default:
			continue
		}
		c := *e
		c.Resolved = resolvedListed
		if err := j.append(journalLine{Entry: &c}); err != nil {
			return err
		}
		j.entries[c.ID] = &c
	}
	return nil
}

// Entries are the journal's entries, by ID.
func (j *Journal) Entries() []JournalEntry {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.select_(func(*JournalEntry) bool { return true })
}

// needsRetry reports whether omitting a repeat might keep an earlier
// call of vm from being resolved. A call whose answer could not be recorded
// can still be Pending in this session.
func (j *Journal) needsRetry(vm vmCalls) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.usable() != nil {
		return true
	}
	for _, e := range j.entries {
		if e.unanswered() && vm.has(e.Key) {
			return true
		}
	}
	return false
}

// Unresolved are the uncertain entries no one resolved.
func (j *Journal) Unresolved() []JournalEntry {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.select_((*JournalEntry).unresolved)
}

// OpenAttachments are the plugin attachments that count as open, one per
// key.
func (j *Journal) OpenAttachments() []JournalEntry {
	j.mu.Lock()
	defer j.mu.Unlock()
	seen := map[JournalKey]bool{}
	return j.select_(func(e *JournalEntry) bool {
		if !e.Open || e.Key.Kind == "" || seen[e.Key] {
			return false
		}
		seen[e.Key] = true
		return true
	})
}

// StagedBy is the volume plugin that staged attachment, as the open Stage
// that names it says, or may have (its outcome is not known): whatever the
// host's plugins claim now, only that one repeats, promotes or unstages it.
// staged is false when the journal, which records every Stage before it is
// made, holds none open: nothing is staged. A journal that is not usable
// and holds none proves nothing, and is an error.
func (j *Journal) StagedBy(attachment string) (plugin string, staged bool, err error) {
	for _, e := range j.OpenAttachments() {
		if e.Op == JournalStage && e.Key.Attachment == attachment {
			return e.Key.Plugin, true, nil
		}
	}
	if err := j.Err(); err != nil {
		return "", false, fmt.Errorf("%w: the plugin that staged attachment %s is not known: %w", ErrJournalUnverified, attachment, err)
	}
	return "", false, nil
}

// UnstagedBy is the plugin that answered attachment's Unstage OK, as long as
// the journal remembers it, or "". It is the one that has the word on it: a
// repeated Unstage goes there again.
func (j *Journal) UnstagedBy(attachment string) string {
	j.mu.Lock()
	defer j.mu.Unlock()
	answered := j.select_(func(e *JournalEntry) bool {
		return e.Op == JournalUnstage && e.Key.Attachment == attachment && e.State == JournalCompleted
	})
	if len(answered) == 0 {
		return ""
	}
	return answered[len(answered)-1].Key.Plugin
}

// select_ returns copies of the entries keep keeps, by ID. The caller
// holds j.mu.
func (j *Journal) select_(keep func(*JournalEntry) bool) []JournalEntry {
	var out []JournalEntry
	for _, id := range slices.Sorted(maps.Keys(j.entries)) {
		if e := j.entries[id]; keep(e) {
			out = append(out, *e)
		}
	}
	return out
}

// Audits are the audit records, oldest first.
func (j *Journal) Audits() []JournalAudit {
	j.mu.Lock()
	defer j.mu.Unlock()
	return slices.Clone(j.audits)
}

// Resolutions are the last maxResolutions operator resolutions, oldest
// first.
func (j *Journal) Resolutions() []JournalAudit {
	j.mu.Lock()
	defer j.mu.Unlock()
	var out []JournalAudit
	for _, a := range j.audits {
		if a.Kind == AuditResolve {
			out = append(out, a)
		}
	}
	return out[max(0, len(out)-maxResolutions):]
}

// NeedsCompaction says whether enough was appended for a compaction.
func (j *Journal) NeedsCompaction() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.dir != "" && j.f != nil && j.appended >= journalCompactAfter
}

// Compact rewrites the journal at the next generation with every entry but
// the closed ones older than journalRetention and those that a newer one
// replaces, and every audit record. A volume's Stage and Unstage do not age while
// named, the attachments with a grant copy on this host, has it (nil: not known, so
// none does): the host may be asked to release it again, and only they tell that a
// plugin's NEVER_STAGED is false (madeBy), and which plugin had it (UnstagedBy).
// (design §4.19, "Retention and crash-safe compaction"): a new file,
// fsynced, renamed over the old one, the directory fsynced. A crash at any
// step leaves the old file or the new one. The host Lease's annotation
// follows (Annotation): a journal ahead of it is valid, one behind is not.
func (j *Journal) Compact(named map[string]bool) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.dir == "" {
		return nil
	}
	if err := j.usable(); err != nil {
		return err
	}
	cutoff := j.now().Add(-journalRetention)
	kept := map[uint64]*JournalEntry{}
	for id, e := range j.entries {
		at := e.BegunAt
		if e.EndedAt != nil {
			at = *e.EndedAt
		}
		asked := (e.Op == JournalStage || e.Op == JournalUnstage) && (named == nil || named[e.Key.Attachment])
		if e.closed() && at.Before(cutoff) && !asked {
			continue
		}
		kept[id] = e
	}
	// Only here, where they leave the memory and the file in one step: a release closes
	// the entries it finds in memory, and one that was only in the file would be open
	// again after a crash.
	for _, id := range j.replaced(kept) {
		delete(kept, id)
	}
	j.gen++
	old := j.entries
	j.entries = kept
	if err := j.rewrite(); err != nil {
		if _, ok := errors.AsType[*replacedError](err); ok {
			// The file open for appends is no longer the journal: nothing is
			// recorded until Verify reads the new one.
			j.broken = fmt.Errorf("compacting: %w", err)
			return err
		}
		j.gen--
		j.entries = old
		return err
	}
	j.appended = 0
	if err := j.openAppend(); err != nil {
		j.verified = err
		return err
	}
	return nil
}

// rewrite writes the whole journal to a new file and renames it over the
// current one. The caller holds j.mu.
func (j *Journal) rewrite() error {
	var buf bytes.Buffer
	lines := []journalLine{{Header: &journalHeader{JournalID: j.id, Generation: j.gen, Created: j.now(), Next: j.next}}}
	for i := range j.audits {
		lines = append(lines, journalLine{Audit: &j.audits[i]})
	}
	if j.runtime != "" {
		lines = append(lines, journalLine{Runtime: &j.runtime})
	}
	if j.generation != nil {
		lines = append(lines, journalLine{HostGeneration: j.generation})
	}
	for _, id := range slices.Sorted(maps.Keys(j.entries)) {
		lines = append(lines, journalLine{Entry: j.entries[id]})
	}
	for _, l := range lines {
		b, err := encodeLine(l)
		if err != nil {
			return err
		}
		buf.Write(b)
	}
	tmp, err := os.CreateTemp(j.dir, ".journal-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if _, err := tmp.Write(buf.Bytes()); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := j.faultAt(faultCompactWritten); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := j.faultAt(faultCompactSynced); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), filepath.Join(j.dir, journalFile)); err != nil {
		return err
	}
	// The new file is the journal now, whatever follows.
	j.size = int64(buf.Len())
	if err := j.faultAt(faultCompactRenamed); err != nil {
		return &replacedError{err}
	}
	if err := syncDir(j.dir); err != nil {
		return &replacedError{err}
	}
	if err := j.faultAt(faultCompactDirSynced); err != nil {
		return &replacedError{err}
	}
	return nil
}

// replacedError is a rewrite that failed after its new file replaced the
// journal: the file open for appends is the old one.
type replacedError struct{ err error }

func (e *replacedError) Error() string { return e.err.Error() }
func (e *replacedError) Unwrap() error { return e.err }

// append writes l durably. The caller holds j.mu.
func (j *Journal) append(l journalLine) error {
	if j.dir == "" {
		return nil
	}
	b, err := encodeLine(l)
	if err != nil {
		return err
	}
	if j.broken != nil {
		return fmt.Errorf("%w: an earlier write failed: %w", ErrJournalUnwritable, j.broken)
	}
	if err := j.write(b); err != nil {
		// What the failed write left in the file is not known: it is cut
		// back to the complete records before anything else is appended,
		// or, failing that, the journal records nothing until Verify reads
		// it again.
		if terr := j.truncate(j.f); terr != nil {
			j.broken = fmt.Errorf("%w; truncating it back failed: %w", err, terr)
		}
		return fmt.Errorf("%w: %w", ErrJournalUnwritable, err)
	}
	j.size += int64(len(b))
	j.appended++
	return nil
}

// write appends b and syncs the file. The caller holds j.mu.
func (j *Journal) write(b []byte) error {
	if err := j.faultAt(faultAppend); err != nil {
		return err
	}
	if err := j.faultAt(faultAppendTorn); err != nil {
		_, _ = j.f.Write(b[:len(b)/2])
		return err
	}
	if _, err := j.f.Write(b); err != nil {
		return err
	}
	return j.f.Sync()
}

func (j *Journal) faultAt(step string) error { return j.faultFor(step, nil) }

// faultFor is faultAt at a point of entry e's call (its intent recorded,
// or its outcome about to be).
func (j *Journal) faultFor(step string, e *JournalEntry) error {
	if j.fault == nil {
		return nil
	}
	return j.fault(step, e)
}

// Close closes the journal's file.
func (j *Journal) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.f == nil {
		return nil
	}
	err := j.f.Close()
	j.f = nil
	return err
}

// encodeLine is l as a line: its JSON prefixed by the JSON's CRC-32.
func encodeLine(l journalLine) ([]byte, error) {
	b, err := json.Marshal(l)
	if err != nil {
		return nil, err
	}
	return fmt.Appendf(nil, "%08x %s\n", crc32.ChecksumIEEE(b), b), nil
}

// decodeLine parses a line encodeLine wrote, its newline removed.
func decodeLine(raw []byte) (journalLine, error) {
	var l journalLine
	sum, body, ok := bytes.Cut(raw, []byte(" "))
	if !ok || len(sum) != 8 {
		return l, errors.New("no checksum")
	}
	want, err := strconv.ParseUint(string(sum), 16, 32)
	if err != nil || uint32(want) != crc32.ChecksumIEEE(body) {
		return l, errors.New("checksum mismatch")
	}
	if err := json.Unmarshal(body, &l); err != nil {
		return l, err
	}
	return l, nil
}

// InitJournal writes `journal init`'s marker in dir (design §4.19): the
// next session, finding no journal and no Lease naming one, creates it,
// empty, with the marker's ID, its first record auditing operator, the
// boot, and the journal it replaces (replacing, after a cell admin removed
// the host Lease's annotation). It refuses a directory that holds a journal
// or a marker. It returns the new journal's ID. (That no Lease names a
// journal is the caller's to check.)
func InitJournal(dir, replacing, operator, bootID string) (string, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("creating the journal directory: %w", err)
	}
	for _, name := range []string{journalFile, journalInitMarker} {
		if _, err := os.Stat(filepath.Join(dir, name)); err == nil {
			return "", fmt.Errorf("%s already holds a %s: a journal is never initialised twice", dir, name)
		} else if !errors.Is(err, fs.ErrNotExist) {
			return "", err
		}
	}
	m := journalMarker{JournalID: string(uuid.NewUUID()), Audit: JournalAudit{Kind: AuditInit, Operator: operator, At: time.Now().UTC(),
		BootID: bootID, Replacing: replacing}}
	b, err := json.Marshal(m)
	if err != nil {
		return "", err
	}
	if err := writeSynced(dir, journalInitMarker, b); err != nil {
		return "", err
	}
	return m.JournalID, nil
}

// ResolveJournal resolves the uncertain entry id of the journal in dir as
// outcome (absent or present), for reason, by operator, during boot bootID
// (design §4.19, "Resolving an uncertain operation"): it needs exclusive
// access, the host lock at lockFile, so the computelet must be stopped. An
// audit record is appended; the next session reports it.
func ResolveJournal(dir, lockFile string, id uint64, outcome, reason, operator, bootID string) error {
	if outcome != "absent" && outcome != "present" {
		return fmt.Errorf("an outcome is absent or present, not %q", outcome)
	}
	if strings.TrimSpace(reason) == "" {
		return errors.New("a resolution gives its reason")
	}
	lock, err := TryLockHost(lockFile)
	if err != nil {
		return err
	}
	defer func() { _ = lock.Release() }()
	j := OpenJournal(dir)
	if j.disk != nil {
		return j.disk
	}
	if !j.found {
		return fmt.Errorf("%s holds no journal", dir)
	}
	if err := j.openAppend(); err != nil {
		return err
	}
	defer func() { _ = j.Close() }()
	j.mu.Lock()
	defer j.mu.Unlock()
	e, ok := j.entries[id]
	if !ok || !e.unresolved() {
		return fmt.Errorf("the journal has no unresolved entry %d", id)
	}
	a := JournalAudit{Kind: AuditResolve, Operator: operator, At: time.Now().UTC(), BootID: bootID, Entry: id, Op: e.Op, Outcome: outcome, Reason: reason}
	if err := j.append(journalLine{Audit: &a}); err != nil {
		return err
	}
	j.audits = append(j.audits, a)
	c := *e
	c.Resolved = resolvedByOperator + outcome
	if outcome == "absent" {
		c.Open = false
	}
	if err := j.append(journalLine{Entry: &c}); err != nil {
		return err
	}
	j.entries[id] = &c
	return nil
}

// writeSynced writes name in dir durably: a synced temporary file renamed
// over it, the directory synced.
func writeSynced(dir, name string, b []byte) error {
	tmp, err := os.CreateTemp(dir, "."+name+"-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	w := bufio.NewWriter(tmp)
	if _, err := w.Write(b); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := w.Flush(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), filepath.Join(dir, name)); err != nil {
		return err
	}
	return syncDir(dir)
}

// syncDir fsyncs the directory dir, so a rename or removal in it is durable.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("syncing %s: %w", dir, err)
	}
	return nil
}

// machineCall says whether e is a migration call of its key's machine,
// which Forget retires with it: a source's Migrate or CancelMigration, a
// target's PrepareMigration or Promote, or its decision before that.
func machineCall(e *JournalEntry) bool {
	return e.Key.Attempt != "" || e.Op == JournalPrepareMigration || e.Op == JournalKeepMemory || e.Op == JournalPromote
}

// journalOpen is the outcome End gives a call it leaves open: answered
// with an error, or not answered, and repeated. It is never stored: the
// entry becomes CompletionPending when its intent was a completion
// (Completion), Uncertain otherwise.
const journalOpen JournalState = "open"

// BeginCompletion records the intent of op on key as Begin does, and
// whether the call is a completion of a committed migration (completion;
// see CompletionConditions), which decides what it becomes when left
// open. why, when it is not, says which conditions failed.
func (j *Journal) BeginCompletion(op JournalOp, key JournalKey, completion bool, why string) (uint64, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.usable(); err != nil {
		return 0, err
	}
	e := &JournalEntry{ID: j.next, Session: j.session, HostUID: j.hostUID, Boot: j.boot, Op: op, Key: key, State: JournalPending,
		BegunAt: j.now(), Completion: completion, Message: why}
	if err := j.append(journalLine{Entry: e}); err != nil {
		return 0, err
	}
	j.next++
	j.entries[e.ID] = e
	if err := j.faultFor(faultIntentRecorded, e); err != nil {
		return 0, fmt.Errorf("%w: %w", ErrJournalUnwritable, err)
	}
	return e.ID, nil
}

// EndCall records the outcome of the PrepareMigration or Promote id: state
// (journalOpen leaves it open, see journalOpen), reason (for a Failed one,
// ReasonExecutionStateLost or none) and message. A call Completed resolves
// every open call of the same op and key ([af] §4.19: an open Promote is
// resolved by repeating it), and a runtime Promote Completed resolves its
// machine's open PrepareMigration as well: the machine received.
func (j *Journal) EndCall(id uint64, state JournalState, reason, message string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	e, ok := j.entries[id]
	if !ok {
		return nil
	}
	now := j.now()
	upd := *e
	upd.State, upd.Reason, upd.EndedAt = state, reason, &now
	if message != "" || state != journalOpen {
		upd.Message = message
	}
	if state == journalOpen {
		upd.State = JournalUncertain
		if e.Completion {
			upd.State = JournalCompletionPending
		}
	}
	changed := []*JournalEntry{&upd}
	if state == JournalCompleted {
		runtimePromote := e.Op == JournalPromote && e.Key.Kind == ""
		for _, oid := range slices.Sorted(maps.Keys(j.entries)) {
			o := j.entries[oid]
			if oid == id || o.Key != e.Key || o.Resolved != "" || (o.State != JournalUncertain && o.State != JournalCompletionPending) {
				continue
			}
			if o.Op != e.Op && (!runtimePromote || o.Op != JournalPrepareMigration) {
				continue
			}
			c := *o
			c.Resolved = resolvedAnswered
			changed = append(changed, &c)
		}
	}
	for _, c := range changed {
		if err := j.append(journalLine{Entry: c}); err != nil {
			return err
		}
		j.entries[c.ID] = c
	}
	return nil
}

// PromoteBarred is why a runtime Promote of key's machine and epoch failed for
// good, ReasonExecutionStateLost ([af] §4.22.2) or ReasonMemoryDropped, "" if
// none did: no Promote of that epoch is made again, by this session or a later
// one, whatever attempt it names.
func (j *Journal) PromoteBarred(key JournalKey) string {
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, e := range j.entries {
		if e.bars() && e.Key.Machine == key.Machine && e.Key.MachineUID == key.MachineUID && e.Key.Epoch == key.Epoch {
			return e.Reason
		}
	}
	return ""
}

// KeepMemory records that the target of key goes on with the guest's memory. It
// is one record, on disk when KeepMemory returns; a repeat records nothing.
func (j *Journal) KeepMemory(key JournalKey) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.keepsMemory(key) {
		return nil
	}
	return j.record(&JournalEntry{Op: JournalKeepMemory, Key: key, State: JournalCompleted})
}

// KeepsMemory says whether KeepMemory recorded key.
func (j *Journal) KeepsMemory(key JournalKey) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.keepsMemory(key)
}

// keepsMemory is KeepsMemory. The caller holds j.mu.
func (j *Journal) keepsMemory(key JournalKey) bool {
	for _, e := range j.entries {
		if e.Op == JournalKeepMemory && e.Key == key {
			return true
		}
	}
	return false
}

// BarPromote records the runtime Promote of key Failed for good, without its
// having been made (see PromoteBarred), in one record.
func (j *Journal) BarPromote(key JournalKey, reason, message string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.record(&JournalEntry{Op: JournalPromote, Key: key, State: JournalFailed, Reason: reason, Message: message})
}

// record appends e, begun and ended now. The caller holds j.mu.
func (j *Journal) record(e *JournalEntry) error {
	if err := j.usable(); err != nil {
		return err
	}
	now := j.now()
	e.ID, e.Session, e.HostUID, e.Boot, e.BegunAt, e.EndedAt = j.next, j.session, j.hostUID, j.boot, now, &now
	if err := j.append(journalLine{Entry: e}); err != nil {
		return err
	}
	j.next++
	j.entries[e.ID] = e
	return nil
}

// attemptCall says whether e is a source's migration call (Migrate,
// CancelMigration), which binds its attempt to its machine and endpoint. A
// target's PrepareMigration and runtime Promote name the attempt they
// receive, on another machine, and bind nothing.
func attemptCall(e *JournalEntry) bool {
	return e.Op == JournalMigrate || e.Op == JournalCancelMigration
}

// resolvedBy is o as the Completed call e changes it (EndSafe), nil when it
// leaves it as it is. provider: the provider that answered e OK and
// promises safe retry of its operation now (a release: of the attach it
// releases), "" for none.
func resolvedBy(o, e *JournalEntry, provider string) *JournalEntry {
	if e.Op == JournalDeleteMachine {
		return deletedBy(o, e)
	}
	if attach, ok := opens[e.Op]; ok {
		if o.Op != attach || !releasedBy(o.Key, e.Key) || (!o.Open && !o.unresolved()) {
			return nil
		}
		if attach == JournalAttachVolume && o.ID > e.ID {
			return nil // it was sent after the release, and the runtime takes it
		}
		c := *o
		if c.unresolved() {
			if !otherBoot(o, e) && !promisedBy(o, provider) || o.Key.Attachment == "" || o.Key.Attachment != e.Key.Attachment {
				// A delayed copy of the attach may still set it up.
				return nil
			}
			c.Resolved = resolvedReleased
		}
		c.Open = false
		return &c
	}
	if !promisedBy(o, provider) || o.Op != e.Op || o.Key != e.Key || !o.unresolved() || !retriable(e.Op, e.Key) {
		return nil
	}
	c := *o
	c.Resolved = resolvedRetried
	return &c
}

// otherBoot says whether the plugin's attach o was made in another boot than e.
func otherBoot(o, e *JournalEntry) bool {
	return o.Key.Kind != "" && o.Boot != "" && e.Boot != "" && o.Boot != e.Boot
}

// deletedBy is o as the Completed DeleteMachine e changes it: closed and resolved,
// if it is a call about e's machine, of whatever epoch or boot. One that is still
// Pending is left alone, as the rule is for calls that have ended at the caller: a
// client may send one that runs to the runtime's next process, which knows of no
// deletion.
func deletedBy(o, e *JournalEntry) *JournalEntry {
	pending := o.State == JournalCompletionPending && o.Resolved == ""
	if o.Key.Kind != "" || o.Key.Machine != e.Key.Machine || o.State == JournalPending || (!o.Open && !o.unresolved() && !pending) {
		return nil
	}
	c := *o
	c.Open = false
	if o.unresolved() || pending {
		c.Resolved = resolvedDeleted
	}
	return &c
}

// retriable says whether an uncertain call of op on key may be resolved by
// an OK repeat with the same key, at an endpoint that promises safe retry
// of op (identity.proto, eri.ectobase.dev/safe-retry): the key carries the
// identity the promise is keyed by. A runtime device without an
// attachment_id, or an UpdatePower without a generation, has none; a
// migration call is resolved by its attempt's own rules.
func retriable(op JournalOp, key JournalKey) bool {
	switch op {
	case JournalCreateMachine, JournalAttach, JournalStage:
		return true
	case JournalUpdatePower:
		return key.Generation > 0
	case JournalAttachInterface, JournalAttachVolume:
		return key.Attachment != ""
	}
	return false
}

// releasedBy says whether a release keyed r releases the attach keyed o: a
// plugin attachment's key is its identity, and must be equal; a runtime
// device is the machine's of its name, of the release's attachment when
// both name one.
func releasedBy(o, r JournalKey) bool {
	if r.Kind != "" || o.Kind != "" {
		return o == r
	}
	return o.Machine == r.Machine && o.MachineUID == r.MachineUID && o.Epoch == r.Epoch && o.Name == r.Name &&
		(o.Attachment == "" || r.Attachment == "" || o.Attachment == r.Attachment)
}

// openPowerOn says whether a power-on of ref's machine has no known outcome: it may
// still start the machine, though the machine shows off.
func (j *Journal) openPowerOn(ref *machinev1alpha1.MachineRef) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, e := range j.entries {
		if e.Op == JournalUpdatePower && e.unresolved() && e.Key.effect() == machineCallKey(ref) {
			return true
		}
	}
	return false
}

// PoweredOff records that a power-off of ref's machine at generation was answered OK. It
// resolves the power-ons of earlier generations that have no known outcome, each made
// under a promise of safe retry of UpdatePower that promises, asked only for one of them,
// says its provider still gives: the runtime refuses them from now on, however late they
// come (models/tla, PowerOrder). The power-off itself has no entry: one without an answer
// is made again.
func (j *Journal) PoweredOff(ref *machinev1alpha1.MachineRef, generation int64, promises func() string) error {
	earlier := func(e *JournalEntry) bool {
		return e.Op == JournalUpdatePower && e.unresolved() && e.Key.effect() == machineCallKey(ref) &&
			e.Key.Generation > 0 && e.Key.Generation < generation && promisedBy(e, anyProvider)
	}
	j.mu.Lock()
	some := slices.ContainsFunc(slices.Collect(maps.Values(j.entries)), earlier)
	j.mu.Unlock()
	if !some {
		return nil
	}
	provider := promises()
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, id := range slices.Sorted(maps.Keys(j.entries)) {
		if e := j.entries[id]; earlier(e) && promisedBy(e, provider) {
			c := *e
			c.Resolved = resolvedPoweredOff
			if err := j.append(journalLine{Entry: &c}); err != nil {
				return err
			}
			j.entries[c.ID] = &c
		}
	}
	return nil
}

// openPlug says whether a call of op, an AttachVolume or an AttachInterface, of ref's
// machine, of the device name and the ERI attachment id, has no known outcome, and whether
// it may still take effect: one of an earlier boot does not.
func (j *Journal) openPlug(op JournalOp, ref *machinev1alpha1.MachineRef, name, attachment string) (open, mayCome bool) {
	key := machineCallKey(ref)
	key.Name, key.Attachment = name, attachment
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, e := range j.entries {
		if e.Op == op && e.unresolved() && e.Key.effect() == key {
			open, mayCome = true, mayCome || !j.earlierBoot(e)
		}
	}
	return open, mayCome
}

// Resolvable says whether an OK answer to the call id of op on key at an
// endpoint promising safe retry would resolve an uncertain entry
// (EndSafe): the caller then asks the endpoint whether it promises it.
func (j *Journal) Resolvable(id uint64, op JournalOp, key JournalKey) bool {
	if op == JournalDeleteMachine {
		return false // it resolves without a promise
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	probe := &JournalEntry{ID: id, Op: op, Key: key}
	for oid, o := range j.entries {
		if c := resolvedBy(o, probe, anyProvider); oid != id && c != nil && c.Resolved != "" {
			return true
		}
	}
	return false
}

// UnresolvedRetry says whether a call of op on key repeats an uncertain
// call exactly, so that its OK answer at an endpoint promising safe retry
// resolves it: the one call an inventory quarantine admits, as its
// reconciliation (design §4.17, §4.19).
func (j *Journal) UnresolvedRetry(op JournalOp, key JournalKey, provider string) bool {
	if !retriable(op, key) {
		return false
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, o := range j.entries {
		if o.Op == op && o.Key == key && o.unresolved() && promisedBy(o, provider) {
			return true
		}
	}
	return false
}

// HeldRetry says whether a call of op, an Attach or a Stage, on key repeats one that
// its plugin answered OK, exactly, while the host still has the attachment and vm has an
// unresolved call: it makes nothing new, and is a step to the repeat that resolves that
// one (see UnresolvedRetry). The attachment is of this boot, and its call was made under
// the promise of safe retry that provider still gives. The last such call decides, as a
// compaction keeps no other (see replaced).
func (j *Journal) HeldRetry(op JournalOp, key JournalKey, provider string, vm vmCalls) bool {
	if op != JournalAttach && op != JournalStage {
		return false
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	var last *JournalEntry
	open := false
	for _, e := range j.entries {
		if e.Op == op && e.Key == key && e.answeredOK() && e.Open && !j.earlierBoot(e) && (last == nil || e.ID > last.ID) {
			last = e
		}
		open = open || e.unresolved() && vm.has(e.Key)
	}
	return open && last != nil && promisedBy(last, provider)
}

// vmCalls tells the calls for one VM on this host from others.
type vmCalls struct {
	// machine is the key of its machine's calls: the id, the Machine's UID and the epoch.
	machine JournalKey
	// attachments are the ERI ids of its interfaces' and volumes' attachments.
	attachments []string
}

// has reports whether a call on key is one for the VM.
func (v vmCalls) has(key JournalKey) bool {
	if key.Kind != "" {
		return slices.Contains(v.attachments, key.Attachment)
	}
	return key.Machine != "" && v.machine == JournalKey{Machine: key.Machine, MachineUID: key.MachineUID, Epoch: key.Epoch}
}

// anyProvider matches every promise (Resolvable's probe).
const anyProvider = "*"

// promisedBy says whether the call o was made under a promise of safe
// retry, and provider (the endpoint's now; "" when it promises nothing)
// still promises it: both at the original call and now, by the same
// provider.
func promisedBy(o *JournalEntry, provider string) bool {
	return provider != "" && o.Promised != "" && (provider == anyProvider || o.Promised == provider)
}
