// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
)

// ErrSessionEnded: the computelet session is ending, and makes no new ERI
// call (design §4.19, "On a Host UID change the session ends").
var ErrSessionEnded = errors.New("the computelet session is ending: no new ERI call")

// Session is one computelet session's ERI calls (cell allocation and fencing
// design §4.19): every call goes through a connection it wraps (Conn),
// which records each journaled call's intent before the call and its
// outcome after, and refuses every call once the session ends. End
// quiesces it.
type Session struct {
	journal *Journal

	mu       sync.Mutex
	ending   bool
	inflight sync.WaitGroup
}

// NewSession returns the session of journal j, which records its calls.
func NewSession(j *Journal) *Session { return &Session{journal: j} }

// Journal is the session's journal.
func (s *Session) Journal() *Journal { return s.journal }

// enter admits a call, unless the session is ending.
func (s *Session) enter() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ending {
		return false
	}
	s.inflight.Add(1)
	return true
}

// Ending says whether End was called.
func (s *Session) Ending() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ending
}

// End ends the session: no new ERI call is made, and the calls in flight
// are waited for, each bounded by its own deadline, at most d in all, so
// their outcomes are recorded. A call still blocked then is recorded
// Uncertain (Abandon), and End reports it.
func (s *Session) End(d time.Duration) error {
	s.mu.Lock()
	s.ending = true
	s.mu.Unlock()
	done := make(chan struct{})
	go func() { s.inflight.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-time.After(d):
	}
	if err := s.journal.Abandon(); err != nil {
		return fmt.Errorf("calls were still in flight after %s, and recording them Uncertain failed: %w", d, err)
	}
	return fmt.Errorf("calls were still in flight after %s: recorded Uncertain", d)
}

// Conn wraps inner, an ERI endpoint's connection, for the session. plugin
// names the plugin it serves ("" for the MachineRuntime).
func (s *Session) Conn(inner grpc.ClientConnInterface, plugin string) grpc.ClientConnInterface {
	return &sessionConn{inner: inner, s: s, plugin: plugin}
}

// pluginConn is Conn for the plugin name on sock. Every call first makes
// sure that name still serves the socket (pluginSocket.begin): one that is
// refused is not made, and not journaled.
func (s *Session) pluginConn(sock *pluginSocket, name string) grpc.ClientConnInterface {
	return &sessionConn{inner: sock, s: s, plugin: name, begin: func(ctx context.Context) (grpc.ClientConnInterface, func(), error) { return sock.begin(ctx, name) }}
}

// runtimeConn is Conn for the machine runtime on sock. While machines are on
// record (Journal.HoldRuntime) it calls the runtime that has them and no other:
// another one is not asked, so it cannot answer that they are not there.
func (s *Session) runtimeConn(sock *pluginSocket) *sessionConn {
	return &sessionConn{inner: sock, s: s, begin: func(ctx context.Context) (grpc.ClientConnInterface, func(), error) {
		return sock.admit(ctx, "the machine runtime", func(got string) error {
			if has := s.journal.Runtime(); has != "" && has != got {
				return otherRuntime(has, got)
			}
			return nil
		})
	}}
}

// sessionConn is an ERI connection of a session.
type sessionConn struct {
	inner  grpc.ClientConnInterface
	s      *Session
	plugin string
	// begin, when set, admits a call, and returns the connection it is made
	// over and what ends it.
	begin func(context.Context) (grpc.ClientConnInterface, func(), error)
}

func (c *sessionConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if !c.s.enter() {
		return errSessionRefused
	}
	defer c.s.inflight.Done()
	conn := c.inner
	if c.begin != nil {
		over, end, err := c.begin(ctx)
		if err != nil {
			return err
		}
		defer end()
		conn = over
	}
	op, key, ok := c.journaled(method, args)
	if !ok {
		made := c.s.journal.Made()
		err := conn.Invoke(ctx, method, args, reply, opts...)
		c.goAbove(reply)
		if listed, ok := reply.(*machinev1alpha1.ListMachinesResponse); ok && err == nil {
			c.listed(conn, listed, made)
		}
		if off, ok := args.(*machinev1alpha1.UpdatePowerRequest); ok && err == nil {
			// The answer is in: what it settles is not up to the call's time. If it
			// cannot be recorded, the power-off is made again (instanceReconciler.observe).
			_ = c.s.journal.PoweredOff(off.GetRef(), off.GetGeneration(), func() string {
				return c.promises(context.WithoutCancel(ctx), JournalUpdatePower)
			})
		}
		return err
	}
	if err := c.retryOnly(ctx, op, key); err != nil {
		return err
	}
	// Whether the endpoint promises safe retry of the call as it is made
	// is part of its intent: a promise gained later resolves nothing.
	promised := ""
	if retriable(op, key) {
		var err error
		promised, err = c.safeRetry(ctx, op)
		// The endpoint did not say: an intent without its promise could never
		// be resolved, so none is recorded and nothing is called.
		if over := ctx.Err(); over != nil {
			return status.FromContextError(over).Err()
		}
		if err != nil {
			return status.Errorf(codes.Unavailable, "%s of %s is not made: %v", op, key.describe(), err)
		}
	}
	if promised == "" && ctx.Value(onlyPromisedKey{}) != nil {
		return errNotPromised
	}
	id, err := c.s.journal.BeginPromised(op, key, promised)
	if err != nil {
		if !releases(op) {
			return fmt.Errorf("%s of %s is not made: %w", op, key.describe(), err)
		}
		// Cleanup never waits on the journal: the release is made, and its
		// unrecorded outcome leaves the attachment open (over-counted).
		callErr := conn.Invoke(ctx, method, ordered(args, c.s.journal.Next()), reply, opts...)
		if _, lost := c.forgot(op, key, reply, callErr); lost != nil {
			return lost
		}
		return callErr
	}
	if p, ok := conn.(pinned); ok && makesMachine(op) {
		// After the intent, which keeps an empty list that comes in now from
		// taking the runtime off the record (ReleaseRuntime).
		if err := c.s.journal.HoldRuntime(p.provider); err != nil {
			_ = c.s.journal.End(id, JournalFailed, "not made: "+err.Error())
			return fmt.Errorf("%s of %s is not made: %w", op, key.describe(), err)
		}
	}
	if req, ok := args.(*machinev1alpha1.CreateMachineRequest); ok && len(req.GetSpec().GetUserData()) != 0 {
		conn = privateCreate{conn}
	}
	callErr := conn.Invoke(ctx, method, ordered(args, id), reply, opts...)
	state, message := c.outcome(ctx, conn, op, key, callErr)
	absent, lost := c.forgot(op, key, reply, callErr)
	if absent {
		state, message = JournalFailed, answeredNotFound // no release (EndSafe)
	}
	// An OK answer resolves an earlier uncertain call it repeats, or one of
	// the attachment it releases, only at an endpoint that promises safe
	// retry of the operation (EndSafe); it is asked only then.
	provider, unsaid := "", error(nil)
	if callErr == nil && c.s.journal.Resolvable(id, op, key) {
		// The answer is in: what it settles is not up to the call's time.
		provider, unsaid = c.safeRetry(context.WithoutCancel(ctx), op)
	}
	// An outcome that cannot be recorded leaves the intent, read back
	// Uncertain by the next session.
	_ = c.s.journal.EndSafe(id, state, message, provider)
	if lost != nil {
		return lost
	}
	if unsaid != nil && releases(op) {
		// It was let go, but the uncertain attach stays. Nobody releases it again
		// once its VM is gone, so the caller does not hear that it is done. A
		// repeated release is OK.
		return status.Errorf(codes.Unavailable, "%s of %s has to be made again: %v", op, key.describe(), unsaid)
	}
	return callErr
}

// privateCreate covers a CreateMachine with user data and the GetMachine
// that checks what it did. A runtime may quote just part of the user data
// in its message or details. Keep what Classify needs, without passing
// free text to the journal or caller.
type privateCreate struct{ grpc.ClientConnInterface }

func (c privateCreate) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	// gRPC calls OnFinish before Invoke returns. Wrap the callback too,
	// without changing the caller's options for another call.
	protected := func(f func(error)) func(error) {
		return func(err error) { f(userDataError(err)) }
	}
	opts = slices.Clone(opts)
	for i, opt := range opts {
		switch finish := opt.(type) {
		case grpc.OnFinishCallOption:
			opts[i] = grpc.OnFinish(protected(finish.OnFinish))
		case *grpc.OnFinishCallOption:
			opts[i] = &grpc.OnFinishCallOption{OnFinish: protected(finish.OnFinish)}
		}
	}
	return userDataError(c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...))
}

func userDataError(err error) error {
	if err == nil {
		return nil
	}
	const withheld = "the runtime's message is withheld as it may include guest user data"
	code := status.Code(err)
	clean := status.Error(code, withheld)
	reason := eristatus.Reason(err)
	if _, known := reasonOutcome(reason); known {
		clean = eristatus.New(code, reason, withheld)
	}
	// A call can carry a status and also a cancellation. Keep the
	// sentinels used by answered and Classify, never the original error.
	for _, cause := range []error{context.DeadlineExceeded, context.Canceled, ErrInvalid} {
		if errors.Is(err, cause) {
			clean = errors.Join(clean, cause)
		}
	}
	return clean
}

// errPluginForgot marks an attachment that its plugin attached or staged, and now
// says it does not have. Its state may be lost, while the host still has the device:
// nothing is released by such an answer.
var errPluginForgot = errors.New("the plugin no longer knows an attachment that it made: it may have lost its state")

// forgot judges a plugin's answer to a release by what the journal has (M5
// contracts, 13.17.13). absent: the plugin says that it has no such attachment, by
// NotFound or by the statement NEVER_STAGED. The latter would be a false word of this
// host if the plugin had staged the volume, and is taken out of
// reply: the backend goes on waiting, until a Fence. err, errPluginForgot, says that
// the release does not count, as the plugin had made the attachment in this boot. A
// restart of the host takes the device, whatever the plugin remembers.
//
// If the outcome of the attach is not known, only the plugin can say, and it is taken
// at its word.
func (c *sessionConn) forgot(op JournalOp, key JournalKey, reply any, answer error) (absent bool, err error) {
	if op != JournalDetach && op != JournalUnstage {
		return false, nil
	}
	made, held := c.s.journal.madeBy(opens[op], key.Attachment)
	if status.Code(answer) != codes.NotFound {
		r, ok := reply.(*volumepluginv1alpha1.UnstageResponse)
		if answer != nil || !ok || !made || !saysNeverStaged(r.GetStatement()) {
			return false, nil
		}
		r.Statement = nil
	}
	if held {
		return true, fmt.Errorf("%w (plugin %s)", errPluginForgot, c.plugin)
	}
	return true, nil
}

// saysNeverStaged reports whether s says NEVER_STAGED. Its signature is the
// backend's to check.
func saysNeverStaged(s *corev1alpha1.SignedStatement) bool {
	st := &corev1alpha1.ReleaseStatement{}
	return s != nil && proto.Unmarshal(s.GetStatement(), st) == nil && st.GetOutcome() == corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_NEVER_STAGED
}

// ordered is args with its order, if it is an AttachVolume or a DetachVolume
// (AttachVolumeRequest.order). The caller's own request stays as it is.
func ordered(args any, order uint64) any {
	switch a := args.(type) {
	case *machinev1alpha1.AttachVolumeRequest:
		a = proto.CloneOf(a)
		a.Order = order
		return a
	case *machinev1alpha1.DetachVolumeRequest:
		a = proto.CloneOf(a)
		a.Order = order
		return a
	}
	return args
}

// goAbove has the journal go on above the orders that the machines of reply have on
// record (Journal.Above). Every pass reads its machine first, so it does so before it
// plugs anything.
func (c *sessionConn) goAbove(reply any) {
	switch r := reply.(type) {
	case *machinev1alpha1.GetMachineResponse:
		c.s.journal.Above(r.GetMachine().GetVolumeOrder())
	case *machinev1alpha1.ListMachinesResponse:
		for _, m := range r.GetMachines() {
			c.s.journal.Above(m.GetVolumeOrder())
		}
	}
}

// listed takes what the machine runtime at conn lists for the record of who has
// machines. made is Made of before it was asked.
func (c *sessionConn) listed(conn grpc.ClientConnInterface, l *machinev1alpha1.ListMachinesResponse, made uint64) {
	p, ok := conn.(pinned)
	switch {
	case !ok:
	case len(l.GetMachines()) == 0:
		c.s.journal.ReleaseRuntime(made)
	default:
		// Machines that are not on record, as after a new journal. If it cannot
		// be written now, the next list says so again.
		_ = c.s.journal.HoldRuntime(p.provider)
	}
}

// retryOnly refuses a call of op on key under a gate's context that admits
// only what resolves an unresolved operation (an UnresolvedOperations
// quarantine, allocation.decide), unless it is one of these repeats, of the
// same op and journal key, at an endpoint that promises safe retry of it:
//   - of an uncertain call, so that its OK answer resolves the uncertainty;
//   - of an Attach or a Stage whose attachment the host has, for a VM that has
//     an uncertain call (Journal.HeldRetry). Every pass begins with these, so
//     without them it would never come to the repeat of a CreateMachine, and
//     nothing would lift the quarantine.
//
// Anything else, a new machine or attachment, is not made.
func (c *sessionConn) retryOnly(ctx context.Context, op JournalOp, key JournalKey) error {
	of, ok := ctx.Value(retryOnlyKey{}).(retryOf)
	if !ok {
		return nil
	}
	if op == of.op {
		provider, err := c.safeRetry(ctx, op)
		if err != nil {
			return status.Errorf(codes.Unavailable, "%s of %s is not made: %v", op, key.describe(), err)
		}
		if c.s.journal.UnresolvedRetry(op, key, provider) || c.s.journal.HeldRetry(op, key, provider, of.vm) {
			return nil
		}
	}
	return &gateRefusal{Reason: runtimev1alpha1.ReasonAllocationQuarantined, Message: fmt.Sprintf(
		"%s of %s is not made: the host's allocation record is quarantined (%s), which admits only the exact repeat of an unresolved operation, or of what this VM has on the way to one, at an endpoint promising its safe retry",
		op, key.describe(), runtimev1alpha1.QuarantineUnresolvedOperations)}
}

// onlyPromised is ctx for a journaled call that is made only if the endpoint promises safe
// retry of it: else it fails with errNotPromised, and nothing was called.
func onlyPromised(ctx context.Context) context.Context {
	return context.WithValue(ctx, onlyPromisedKey{}, true)
}

type onlyPromisedKey struct{}

var errNotPromised = errors.New("the endpoint does not promise that the call may be repeated")

// safeRetry is the provider (its Identity's) whose endpoint promises safe
// retry of op, or (a release) of the attach op releases: it lists it in
// eri.ectobase.dev/safe-retry now; "" when it does not. err: the endpoint did
// not say, as one that is killed just then. That is not the answer that it
// promises nothing, which only an endpoint without GetInfo gives by an error.
// It is always asked, never answered from the socket's cached GetInfo: the
// plugin may have been replaced since.
func (c *sessionConn) safeRetry(ctx context.Context, op JournalOp) (string, error) {
	if attach, ok := opens[op]; ok {
		op = attach
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	info := &identityv1alpha1.GetInfoResponse{}
	if err := c.inner.Invoke(ctx, identityv1alpha1.Identity_GetInfo_FullMethodName, &identityv1alpha1.GetInfoRequest{}, info); err != nil && status.Code(err) != codes.Unimplemented {
		return "", fmt.Errorf("the endpoint did not say whether it may be repeated: %w", err)
	}
	if !capability.SafeRetries(info.GetCapabilities(), string(op)) {
		return "", nil
	}
	return info.GetProvider(), nil
}

// promises is safeRetry for who asks again by itself until something is resolved: if
// the endpoint does not say, nothing is resolved now.
func (c *sessionConn) promises(ctx context.Context, op JournalOp) string {
	provider, _ := c.safeRetry(ctx, op)
	return provider
}

func (c *sessionConn) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	if !c.s.enter() {
		return nil, errSessionRefused
	}
	defer c.s.inflight.Done()
	return c.inner.NewStream(ctx, desc, method, opts...)
}

// journaled is the journal's op and key of a call, if it records it.
func (c *sessionConn) journaled(method string, args any) (JournalOp, JournalKey, bool) {
	ref := machineCallKey
	switch a := args.(type) {
	case *machinev1alpha1.CreateMachineRequest:
		return JournalCreateMachine, ref(a.GetRef()), true
	case *machinev1alpha1.UpdatePowerRequest:
		k := ref(a.GetRef())
		k.Generation = a.GetGeneration()
		return JournalUpdatePower, k, a.GetPower() == machinev1alpha1.Power_POWER_ON
	case *machinev1alpha1.DeleteMachineRequest:
		return JournalDeleteMachine, ref(a.GetRef()), true
	case *machinev1alpha1.AttachInterfaceRequest:
		// A name may be reused by another attachment: the device's
		// attachment_id and content are part of the key.
		k := ref(a.GetRef())
		k.Name, k.Attachment, k.Intent = a.GetInterface().GetName(), a.GetInterface().GetAttachmentId(), fingerprint(a.GetInterface())
		return JournalAttachInterface, k, true
	case *machinev1alpha1.DetachInterfaceRequest:
		k := ref(a.GetRef())
		k.Name, k.Attachment = a.GetName(), a.GetAttachmentId()
		return JournalDetachInterface, k, true
	case *machinev1alpha1.AttachVolumeRequest:
		k := ref(a.GetRef())
		k.Name, k.Attachment, k.Intent = a.GetVolume().GetName(), a.GetVolume().GetAttachmentId(), fingerprint(a.GetVolume())
		return JournalAttachVolume, k, true
	case *machinev1alpha1.DetachVolumeRequest:
		k := ref(a.GetRef())
		k.Name, k.Attachment = a.GetName(), a.GetAttachmentId()
		return JournalDetachVolume, k, true
	case *networkpluginv1alpha1.AttachRequest:
		return JournalAttach, c.nicKey(a.GetAttachmentId(), a.GetSubject().GetMachineId(), a.GetSubject().GetInterface(), a.GetEpoch()), true
	case *networkpluginv1alpha1.DetachRequest:
		return JournalDetach, c.nicKey(a.GetAttachmentId(), a.GetSubject().GetMachineId(), a.GetSubject().GetInterface(), a.GetEpoch()), true
	case *volumepluginv1alpha1.StageRequest:
		return JournalStage, JournalKey{Kind: AttachmentVolume, Attachment: a.GetAttachmentId(), Name: a.GetVolumeId(), Epoch: a.GetEpoch(), Plugin: c.plugin}, true
	case *volumepluginv1alpha1.UnstageRequest:
		return JournalUnstage, JournalKey{Kind: AttachmentVolume, Attachment: a.GetAttachmentId(), Name: a.GetVolumeId(), Epoch: a.GetEpoch(), Plugin: c.plugin}, true
	}
	_ = method
	return "", JournalKey{}, false
}

// nicKey keys a network plugin attachment.
func (c *sessionConn) nicKey(attachment, machineUID, iface string, epoch int64) JournalKey {
	return JournalKey{Kind: AttachmentNetwork, Attachment: attachment, MachineUID: machineUID, Epoch: epoch, Name: iface, Plugin: c.plugin}
}

// outcome classifies a journaled call's end per operation (design §4.19,
// "Definitive outcomes"): a call not answered is Uncertain (a release:
// Failed, its key left open); an answered one is decided by the operation, for a
// machine with what the runtime at conn, which answered it, has.
func (c *sessionConn) outcome(ctx context.Context, conn grpc.ClientConnInterface, op JournalOp, key JournalKey, err error) (JournalState, string) {
	if err == nil {
		return JournalCompleted, ""
	}
	msg := err.Error()
	if !answered(ctx, err) {
		if releases(op) {
			return JournalFailed, "not answered: " + msg
		}
		return JournalUncertain, "not answered: " + msg
	}
	switch op {
	case JournalCreateMachine, JournalUpdatePower:
		// An answered RPC has finished in the provider; what it did is read.
		gctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		got := &machinev1alpha1.GetMachineResponse{}
		gerr := conn.Invoke(gctx, machinev1alpha1.MachineRuntime_GetMachine_FullMethodName, &machinev1alpha1.GetMachineRequest{Id: key.Machine}, got)
		switch {
		case status.Code(gerr) == codes.NotFound:
			return JournalFailed, msg + "; the machine is absent"
		case gerr != nil:
			return JournalUncertain, msg + "; reading the machine failed: " + gerr.Error()
		case op == JournalCreateMachine:
			return JournalCompleted, msg + "; the machine is present"
		case got.GetMachine().GetPower() == machinev1alpha1.Power_POWER_ON:
			return JournalCompleted, msg + "; the machine is on"
		}
		return JournalFailed, msg + "; the machine is not on"
	}
	if op == JournalDeleteMachine && status.Code(err) == codes.NotFound {
		// It bars the id, at every MachineRuntime (machine.proto, DeleteMachine).
		return JournalCompleted, answeredNotFound
	}
	// An attach answered with an error stays open (possibly attached) until
	// its key is released; a release answered with an error leaves it open.
	return JournalFailed, msg
}

// answered says whether a call's error is the provider's answer, not a
// deadline, a lost connection, or a cancellation.
func answered(ctx context.Context, err error) bool {
	if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return false
	}
	switch status.Code(err) {
	case codes.DeadlineExceeded, codes.Unavailable, codes.Canceled:
		return false
	}
	return true
}

// describe names the key in a message.
func (k JournalKey) describe() string {
	var parts []string
	for _, p := range [][2]string{{"machine", k.Machine}, {"attachment", k.Attachment}, {"name", k.Name}, {"plugin", k.Plugin}, {"attempt", k.Attempt}} {
		if p[1] != "" {
			parts = append(parts, p[0]+" "+p[1])
		}
	}
	return strings.Join(parts, ", ")
}

// sessionRefused says whether err is an ending session's refusal of a call,
// which was never made: the session's own error, never a status a provider
// answered, whatever its message.
func sessionRefused(err error) bool { return errors.Is(err, ErrSessionEnded) }

// errSessionRefused is an ending session's refusal of a call: UNAVAILABLE
// to the caller's gRPC status checks, and ErrSessionEnded to errors.Is.
var errSessionRefused error = sessionEndedError{}

type sessionEndedError struct{}

func (sessionEndedError) Error() string { return ErrSessionEnded.Error() }
func (sessionEndedError) Unwrap() error { return ErrSessionEnded }
func (sessionEndedError) GRPCStatus() *status.Status {
	return status.New(codes.Unavailable, ErrSessionEnded.Error())
}

// fingerprint is a digest of m's non-secret fields: m with every field
// marked debug_redact cleared (a volume connection's credential, which is
// never persisted), deterministically encoded, SHA-256, its first 16 bytes
// in hex. Two devices of one name with other content have other
// fingerprints. The encoding is deterministic within a build only: a
// fingerprint of another build may differ, which makes a repeat look like
// another intent, never the reverse.
func fingerprint(m proto.Message) string {
	if m == nil || !m.ProtoReflect().IsValid() {
		return ""
	}
	c := proto.Clone(m)
	clearSecrets(c.ProtoReflect())
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(c)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:16])
}

// clearSecrets clears every field of m, at any depth, that is marked
// debug_redact.
func clearSecrets(m protoreflect.Message) {
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if opts, ok := fd.Options().(*descriptorpb.FieldOptions); ok && opts.GetDebugRedact() {
			m.Clear(fd)
			return true
		}
		switch {
		case fd.IsList() && fd.Message() != nil:
			for i := range v.List().Len() {
				clearSecrets(v.List().Get(i).Message())
			}
		case fd.IsMap() && fd.MapValue().Message() != nil:
			v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool {
				clearSecrets(mv.Message())
				return true
			})
		case !fd.IsList() && !fd.IsMap() && fd.Message() != nil:
			clearSecrets(v.Message())
		}
		return true
	})
}
