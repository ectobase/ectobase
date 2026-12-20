// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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
// names the network plugin a NetworkPlugin endpoint serves (nil for
// another endpoint).
func (s *Session) Conn(inner grpc.ClientConnInterface, plugin func() string) grpc.ClientConnInterface {
	return &sessionConn{inner: inner, s: s, plugin: plugin}
}

// sessionConn is an ERI connection of a session.
type sessionConn struct {
	inner  grpc.ClientConnInterface
	s      *Session
	plugin func() string
}

func (c *sessionConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if !c.s.enter() {
		return errSessionRefused
	}
	defer c.s.inflight.Done()
	op, key, ok := c.journaled(method, args)
	if !ok {
		return c.inner.Invoke(ctx, method, args, reply, opts...)
	}
	id, err := c.s.journal.Begin(op, key)
	if err != nil {
		if !releases(op) {
			return fmt.Errorf("%s of %s is not made: %w", op, key.describe(), err)
		}
		// Cleanup never waits on the journal: the release is made, and its
		// unrecorded outcome leaves the attachment open (over-counted).
		return c.inner.Invoke(ctx, method, args, reply, opts...)
	}
	callErr := c.inner.Invoke(ctx, method, args, reply, opts...)
	state, message := c.outcome(ctx, op, key, callErr)
	// An outcome that cannot be recorded leaves the intent, read back
	// Uncertain by the next session.
	_ = c.s.journal.End(id, state, message)
	return callErr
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
	ref := func(r *machinev1alpha1.MachineRef) JournalKey {
		return JournalKey{Machine: r.GetId(), MachineUID: r.GetMachineId(), Epoch: r.GetEpoch()}
	}
	switch a := args.(type) {
	case *machinev1alpha1.CreateMachineRequest:
		return JournalCreateMachine, ref(a.GetRef()), true
	case *machinev1alpha1.UpdatePowerRequest:
		return JournalUpdatePower, ref(a.GetRef()), a.GetPower() == machinev1alpha1.Power_POWER_ON
	case *machinev1alpha1.DeleteMachineRequest:
		return JournalDeleteMachine, ref(a.GetRef()), true
	case *machinev1alpha1.AttachInterfaceRequest:
		k := ref(a.GetRef())
		k.Name = a.GetInterface().GetName()
		return JournalAttachInterface, k, true
	case *machinev1alpha1.DetachInterfaceRequest:
		k := ref(a.GetRef())
		k.Name = a.GetName()
		return JournalDetachInterface, k, true
	case *machinev1alpha1.AttachVolumeRequest:
		k := ref(a.GetRef())
		k.Name = a.GetVolume().GetName()
		return JournalAttachVolume, k, true
	case *machinev1alpha1.DetachVolumeRequest:
		k := ref(a.GetRef())
		k.Name = a.GetName()
		return JournalDetachVolume, k, true
	case *networkpluginv1alpha1.AttachRequest:
		return JournalAttach, c.nicKey(a.GetAttachmentId(), a.GetSubject().GetMachineId(), a.GetSubject().GetInterface(), a.GetEpoch()), true
	case *networkpluginv1alpha1.DetachRequest:
		return JournalDetach, c.nicKey(a.GetAttachmentId(), a.GetSubject().GetMachineId(), a.GetSubject().GetInterface(), a.GetEpoch()), true
	case *volumepluginv1alpha1.StageRequest:
		return JournalStage, JournalKey{Kind: AttachmentVolume, Attachment: a.GetAttachmentId(), Name: a.GetVolumeId(), Epoch: a.GetEpoch()}, true
	case *volumepluginv1alpha1.UnstageRequest:
		return JournalUnstage, JournalKey{Kind: AttachmentVolume, Attachment: a.GetAttachmentId(), Name: a.GetVolumeId(), Epoch: a.GetEpoch()}, true
	}
	_ = method
	return "", JournalKey{}, false
}

// nicKey keys a network plugin attachment.
func (c *sessionConn) nicKey(attachment, machineUID, iface string, epoch int64) JournalKey {
	k := JournalKey{Kind: AttachmentNetwork, Attachment: attachment, MachineUID: machineUID, Epoch: epoch, Name: iface}
	if c.plugin != nil {
		k.Plugin = c.plugin()
	}
	return k
}

// outcome classifies a journaled call's end per operation (design §4.19,
// "Definitive outcomes"): a call not answered is Uncertain (a release:
// Failed, its key left open); an answered one is decided by the operation.
func (c *sessionConn) outcome(ctx context.Context, op JournalOp, key JournalKey, err error) (JournalState, string) {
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
		gerr := c.inner.Invoke(gctx, machinev1alpha1.MachineRuntime_GetMachine_FullMethodName, &machinev1alpha1.GetMachineRequest{Id: key.Machine}, got)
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
