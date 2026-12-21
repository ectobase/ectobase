// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
)

// fakeConn answers each method with answer, and logs the calls, with
// whether the journal held the call's intent on disk when it was made.
type fakeConn struct {
	mu      sync.Mutex
	calls   []string
	durable []bool
	dir     string
	answer  func(ctx context.Context, method string, args, reply any) error
	// info is GetInfo's answer.
	info *identityv1alpha1.GetInfoResponse
}

func (f *fakeConn) Invoke(ctx context.Context, method string, args, reply any, _ ...grpc.CallOption) error {
	if method == identityv1alpha1.Identity_GetInfo_FullMethodName {
		// The session asks whether the endpoint promises safe retry: info
		// says (nil: it does not). Not an operation: not logged.
		if f.info != nil {
			proto.Merge(reply.(proto.Message), f.info)
		}
		return nil
	}
	f.mu.Lock()
	f.calls = append(f.calls, method)
	if f.dir != "" {
		// The intent is on disk: a fresh reader of the directory sees it.
		j := OpenJournal(f.dir)
		f.durable = append(f.durable, len(j.entries) > 0 && j.entries[j.next-1].State == JournalUncertain)
	}
	f.mu.Unlock()
	if f.answer == nil {
		return nil
	}
	return f.answer(ctx, method, args, reply)
}

func (f *fakeConn) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, errors.New("no streams")
}

func (f *fakeConn) log() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

const (
	mCreate = "/ectobase.eri.machine.v1alpha1.MachineRuntime/CreateMachine"
	mGet    = "/ectobase.eri.machine.v1alpha1.MachineRuntime/GetMachine"
	mPower  = "/ectobase.eri.machine.v1alpha1.MachineRuntime/UpdatePower"
	mDelete = "/ectobase.eri.machine.v1alpha1.MachineRuntime/DeleteMachine"
	mAttach = "/ectobase.eri.networkplugin.v1alpha1.NetworkPlugin/Attach"
	mDetach = "/ectobase.eri.networkplugin.v1alpha1.NetworkPlugin/Detach"
)

func newSession(t *testing.T, dir string) (*Session, *Journal) {
	t.Helper()
	j := OpenJournal(dir)
	if err := j.Verify(""); err != nil {
		t.Fatal(err)
	}
	return NewSession(j), j
}

func createReq(id string) *machinev1alpha1.CreateMachineRequest {
	return &machinev1alpha1.CreateMachineRequest{Ref: &machinev1alpha1.MachineRef{Id: id, MachineId: "m-" + id, Epoch: 1}}
}

func attachReq(id string) *networkpluginv1alpha1.AttachRequest {
	return &networkpluginv1alpha1.AttachRequest{AttachmentId: "g-" + id, Subject: &corev1alpha1.NetworkSubject{MachineId: "m-" + id, Interface: "eth0"}, Epoch: 1}
}

// TestSessionJournalsCalls: every journaled call's intent is durable before
// the call, and its outcome is classified per operation (design §4.19), not
// by its gRPC code alone.
func TestSessionJournalsCalls(t *testing.T) {
	t.Run("the intent is on disk before the call", func(t *testing.T) {
		dir := initDir(t)
		s, _ := newSession(t, dir)
		f := &fakeConn{dir: dir}
		c := s.Conn(f, nil)
		if err := c.Invoke(t.Context(), mCreate, createReq("i1"), &machinev1alpha1.CreateMachineResponse{}); err != nil {
			t.Fatal(err)
		}
		if len(f.durable) != 1 || !f.durable[0] {
			t.Fatalf("the call was made before its intent was durable: %v", f.durable)
		}
	})
	t.Run("a full filesystem: the gated call is not made, a release still is", func(t *testing.T) {
		s, j := newSession(t, initDir(t))
		f := &fakeConn{}
		c := s.Conn(f, func() string { return "evpn" })
		if err := c.Invoke(t.Context(), mAttach, attachReq("i1"), &networkpluginv1alpha1.AttachResponse{}); err != nil {
			t.Fatal(err)
		}
		j.fault = func(string, *JournalEntry) error { return syscall.ENOSPC }
		err := c.Invoke(t.Context(), mCreate, createReq("i1"), &machinev1alpha1.CreateMachineResponse{})
		if !errors.Is(err, ErrJournalUnwritable) {
			t.Fatalf("got %v", err)
		}
		if err := c.Invoke(t.Context(), mDetach, &networkpluginv1alpha1.DetachRequest{AttachmentId: "g-i1",
			Subject: &corev1alpha1.NetworkSubject{MachineId: "m-i1", Interface: "eth0"}, Epoch: 1}, &networkpluginv1alpha1.DetachResponse{}); err != nil {
			t.Fatal(err)
		}
		if got := f.log(); len(got) != 2 || got[0] != mAttach || got[1] != mDetach {
			t.Fatalf("calls %v: CreateMachine is not made, Detach is", got)
		}
		j.fault = nil
		if len(j.OpenAttachments()) != 1 {
			t.Fatal("the unrecorded release's outcome leaves the attachment open")
		}
	})
	t.Run("CreateMachine answered with any code: GetMachine decides", func(t *testing.T) {
		for _, present := range []bool{true, false} {
			s, j := newSession(t, initDir(t))
			f := &fakeConn{answer: func(_ context.Context, method string, _, reply any) error {
				switch method {
				case mCreate:
					return status.Error(codes.ResourceExhausted, "INSUFFICIENT_CAPACITY")
				case mGet:
					if !present {
						return status.Error(codes.NotFound, "no machine")
					}
					proto.Merge(reply.(proto.Message), &machinev1alpha1.GetMachineResponse{Machine: &machinev1alpha1.Machine{}})
				}
				return nil
			}}
			_ = s.Conn(f, nil).Invoke(t.Context(), mCreate, createReq("i1"), &machinev1alpha1.CreateMachineResponse{})
			want := JournalFailed
			if present {
				want = JournalCompleted
			}
			if es := j.Entries(); len(es) != 1 || es[0].State != want {
				t.Fatalf("present %v: entries %+v, want %s", present, es, want)
			}
		}
	})
	t.Run("CreateMachine not answered: Uncertain", func(t *testing.T) {
		s, j := newSession(t, initDir(t))
		f := &fakeConn{answer: func(context.Context, string, any, any) error { return status.Error(codes.DeadlineExceeded, "late") }}
		_ = s.Conn(f, nil).Invoke(t.Context(), mCreate, createReq("i1"), &machinev1alpha1.CreateMachineResponse{})
		if un := j.Unresolved(); len(un) != 1 {
			t.Fatalf("unresolved %+v", un)
		}
	})
	t.Run("UpdatePower on: GetMachine's power state decides", func(t *testing.T) {
		s, j := newSession(t, initDir(t))
		f := &fakeConn{answer: func(_ context.Context, method string, _, reply any) error {
			switch method {
			case mPower:
				return status.Error(codes.Internal, "boom")
			case mGet:
				proto.Merge(reply.(proto.Message), &machinev1alpha1.GetMachineResponse{Machine: &machinev1alpha1.Machine{Power: machinev1alpha1.Power_POWER_ON}})
			}
			return nil
		}}
		_ = s.Conn(f, nil).Invoke(t.Context(), mPower, &machinev1alpha1.UpdatePowerRequest{Ref: createReq("i1").Ref, Power: machinev1alpha1.Power_POWER_ON},
			&machinev1alpha1.UpdatePowerResponse{})
		if es := j.Entries(); len(es) != 1 || es[0].State != JournalCompleted {
			t.Fatalf("entries %+v", es)
		}
		// Power off is not journaled.
		_ = s.Conn(f, nil).Invoke(t.Context(), mPower, &machinev1alpha1.UpdatePowerRequest{Ref: createReq("i1").Ref, Power: machinev1alpha1.Power_POWER_OFF},
			&machinev1alpha1.UpdatePowerResponse{})
		if len(j.Entries()) != 1 {
			t.Fatal("power off is not journaled")
		}
	})
	t.Run("an answered Attach error keeps the attachment open until a Done release", func(t *testing.T) {
		s, j := newSession(t, initDir(t))
		fail := true
		f := &fakeConn{answer: func(_ context.Context, method string, _, _ any) error {
			if method == mAttach && fail {
				return status.Error(codes.Internal, "boom")
			}
			return nil
		}}
		c := s.Conn(f, func() string { return "evpn" })
		_ = c.Invoke(t.Context(), mAttach, attachReq("i1"), &networkpluginv1alpha1.AttachResponse{})
		if open := j.OpenAttachments(); len(open) != 1 || open[0].Key.Plugin != "evpn" {
			t.Fatalf("open %+v", open)
		}
		_ = c.Invoke(t.Context(), mDetach, &networkpluginv1alpha1.DetachRequest{AttachmentId: "g-i1",
			Subject: &corev1alpha1.NetworkSubject{MachineId: "m-i1", Interface: "eth0"}, Epoch: 1}, &networkpluginv1alpha1.DetachResponse{})
		if open := j.OpenAttachments(); len(open) != 0 {
			t.Fatalf("open %+v after the release", open)
		}
	})
}

// TestSessionQuiesces: once the session ends, no new ERI call is made; the
// calls in flight are waited for and their outcomes recorded; a call still
// blocked at the deadline is recorded Uncertain.
func TestSessionQuiesces(t *testing.T) {
	s, j := newSession(t, initDir(t))
	release := make(chan struct{})
	started := make(chan struct{}, 2)
	f := &fakeConn{answer: func(ctx context.Context, method string, _, _ any) error {
		if method == mCreate {
			started <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		return nil
	}}
	c := s.Conn(f, nil)
	done := make(chan error, 2)
	go func() {
		done <- c.Invoke(context.Background(), mCreate, createReq("answered"), &machinev1alpha1.CreateMachineResponse{})
	}()
	<-started
	ended := make(chan error, 1)
	go func() { ended <- s.End(time.Second) }()
	// No new call once the session is ending.
	for deadline := time.Now().Add(5 * time.Second); !s.Ending(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the session did not start ending")
		}
	}
	if err := c.Invoke(t.Context(), mDelete, &machinev1alpha1.DeleteMachineRequest{Ref: createReq("x").Ref}, &machinev1alpha1.DeleteMachineResponse{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("a call after the end: %v", err)
	}
	select {
	case err := <-ended:
		t.Fatalf("End returned while a call was in flight: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := <-ended; err != nil {
		t.Fatal(err)
	}
	if got := f.log(); len(got) != 1 {
		t.Fatalf("calls %v: none after the end", got)
	}
	if es := j.Entries(); len(es) != 1 || es[0].State != JournalCompleted {
		t.Fatalf("the in-flight call's outcome is recorded: %+v", es)
	}

	t.Run("a call blocked at the deadline is Uncertain", func(t *testing.T) {
		s, j := newSession(t, initDir(t))
		block := make(chan struct{})
		defer close(block)
		started := make(chan struct{})
		f := &fakeConn{answer: func(context.Context, string, any, any) error { close(started); <-block; return nil }}
		go func() {
			_ = s.Conn(f, nil).Invoke(context.Background(), mCreate, createReq("stuck"), &machinev1alpha1.CreateMachineResponse{})
		}()
		<-started
		if err := s.End(50 * time.Millisecond); err == nil {
			t.Fatal("End reports the call it gave up on")
		}
		if un := j.Unresolved(); len(un) != 1 || un[0].Key.Machine != "stuck" {
			t.Fatalf("unresolved %+v", un)
		}
	})
}
