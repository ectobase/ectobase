// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"sigs.k8s.io/controller-runtime/pkg/client"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
)

// settling is a host of boot-2 whose calls all go through its journal.
func settling(t *testing.T, objs ...client.Object) (*harness, *heartbeat) {
	t.Helper()
	h := newHarness(t, objs...)
	h.apiserver(t, objs...)
	session := NewSession(h.r.journal)
	h.r.journal.boot = "boot-2"
	evpn := tapPlugin("evpn", session.Conn(&countingConn{ClientConnInterface: h.networkConn, log: h.calls}, "evpn"))
	h.r.servePlugins(map[string]pluginConn{"evpn": evpn})
	h.r.machines = machinev1alpha1.NewMachineRuntimeClient(session.Conn(h.machineConn, ""))
	return h, &heartbeat{journal: h.r.journal, eps: h.r.eps, reader: h.r.reader, machines: h.r.machines,
		opts: Options{HostName: testHost, BootID: "boot-2", LeaseDuration: 40 * time.Second, ResyncInterval: time.Minute, CallTimeout: DefaultCallTimeout}}
}

// settleNow settles, whenever the last time was.
func settleNow(t *testing.T, hb *heartbeat) {
	t.Helper()
	hb.settledAt = time.Time{}
	if err := hb.settle(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// unanswered records a call of op on key in boot whose outcome is not known.
func unanswered(t *testing.T, j *Journal, boot string, op JournalOp, key JournalKey) {
	t.Helper()
	now := j.boot
	j.boot = boot
	id, err := j.Begin(op, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.End(id, JournalUncertain, "not answered"); err != nil {
		t.Fatal(err)
	}
	j.boot = now
}

var webKey = JournalKey{Machine: "ci-web", MachineUID: "m-web", Epoch: 1}

// TestAnAnsweredDeleteSettlesEveryCallAboutTheMachine, whatever it answered and in
// whichever boot the calls were made: the runtime makes no machine of that id any
// more. Without an answer nothing is settled (M5 contracts, 13.17.13).
func TestAnAnsweredDeleteSettlesEveryCallAboutTheMachine(t *testing.T) {
	for name, tc := range map[string]struct {
		answer  error
		settled bool
	}{
		"OK":        {nil, true},
		"NotFound":  {status.Error(codes.NotFound, "no such machine"), true},
		"no answer": {status.Error(codes.Unavailable, "the connection was lost"), false},
		"refused":   {status.Error(codes.Internal, "the unit does not stop"), false},
	} {
		t.Run(name, func(t *testing.T) {
			h, hb := settling(t)
			j := hb.journal
			unanswered(t, j, "boot-1", JournalCreateMachine, webKey)
			unanswered(t, j, "boot-2", JournalPrepareMigration, webKey)
			unanswered(t, j, "boot-2", JournalAttachVolume, JournalKey{Machine: "ci-web", MachineUID: "m-web", Epoch: 1, Name: "root", Attachment: "cv"})
			unanswered(t, j, "boot-2", JournalCreateMachine, JournalKey{Machine: "ci-other", MachineUID: "m-other", Epoch: 1})
			runs, err := j.Begin(JournalUpdatePower, webKey)
			if err != nil {
				t.Fatal(err)
			}
			h.calls.failWith(deleteMachine, tc.answer)
			_, _ = h.r.machines.DeleteMachine(t.Context(), &machinev1alpha1.DeleteMachineRequest{Ref: &machinev1alpha1.MachineRef{Id: "ci-web", MachineId: "m-web", Epoch: 1}})
			want := 1
			if !tc.settled {
				want = 4
			}
			if un := j.Unresolved(); len(un) != want || un[len(un)-1].Key.Machine != "ci-other" {
				t.Errorf("unresolved %+v, want %d", un, want)
			}
			for _, e := range j.Entries() {
				if e.ID == runs && e.State != JournalPending {
					t.Error("a call that still runs was settled")
				}
				if e.Op == JournalAttachVolume && e.Open == tc.settled {
					t.Errorf("the machine's device is open: %t", e.Open)
				}
			}
		})
	}
}

// TestSettleDeletesTheMachineOfAnUncertainCreate whose instance is gone, without an
// inventory, and tries again until it was answered.
func TestSettleDeletesTheMachineOfAnUncertainCreate(t *testing.T) {
	h, hb := settling(t)
	unanswered(t, hb.journal, "boot-2", JournalCreateMachine, webKey)
	if held := hb.holding(t.Context()); held != "1 machines that a call without an answer may still make (ci-web)" {
		t.Fatalf("the host has %q", held)
	}
	h.calls.failWith(deleteMachine, status.Error(codes.Unavailable, "the connection was lost"))
	settleNow(t, hb)
	if n := len(hb.journal.Unresolved()); n != 1 || h.calls.count(deleteMachine) != 1 {
		t.Fatalf("%d unresolved after %d deletes without an answer", n, h.calls.count(deleteMachine))
	}
	h.calls.failWith(deleteMachine, nil)
	if err := hb.settle(t.Context()); err != nil || h.calls.count(deleteMachine) != 1 {
		t.Fatalf("%v, %d deletes within one resync interval", err, h.calls.count(deleteMachine))
	}
	settleNow(t, hb)
	if un := hb.journal.Unresolved(); len(un) != 0 {
		t.Fatalf("unresolved %+v", un)
	}
	if held := hb.holding(t.Context()); held != "" {
		t.Fatalf("the host still has %s", held)
	}
	settleNow(t, hb)
	if n := h.calls.count(deleteMachine); n != 2 {
		t.Fatalf("%d deletes, want none once it is settled", n)
	}
}

// TestSettleLeavesAloneWhatIsNotItsOwn: a machine that the runtime has, one that an
// instance names, and any while a pass runs.
func TestSettleLeavesAloneWhatIsNotItsOwn(t *testing.T) {
	t.Run("the runtime has the machine", func(t *testing.T) {
		h, hb := settling(t)
		h.running(t)
		unanswered(t, hb.journal, "boot-1", JournalCreateMachine, webKey)
		settleNow(t, hb)
		if n := h.calls.count(deleteMachine); n != 0 {
			t.Fatalf("%d deletes of a machine that nothing explains", n)
		}
	})
	t.Run("an instance names it", func(t *testing.T) {
		h, hb := settling(t, boundInstance())
		unanswered(t, hb.journal, "boot-1", JournalCreateMachine, webKey)
		settleNow(t, hb)
		if n := h.calls.count(deleteMachine); n != 0 {
			t.Fatalf("%d deletes of an instance's machine", n)
		}
	})
	t.Run("a pass runs", func(t *testing.T) {
		h, hb := settling(t)
		unanswered(t, hb.journal, "boot-1", JournalCreateMachine, webKey)
		hb.eps.pass.Lock()
		settleNow(t, hb)
		hb.eps.pass.Unlock()
		if n := h.calls.count(deleteMachine); n != 0 {
			t.Fatalf("%d deletes beside a pass", n)
		}
	})
}

// TestAnAttachmentOfAnEarlierBootIsReleasedOnceMore, if no grant names it any more.
// The answer settles it, also NotFound, and also for a call without an answer at a
// plugin that promises no safe retry. One of this boot is not touched.
func TestAnAttachmentOfAnEarlierBootIsReleasedOnceMore(t *testing.T) {
	nic := JournalKey{Kind: AttachmentNetwork, Attachment: "cn-web-eth0.1", MachineUID: "m-web", Epoch: 1, Name: "eth0", Plugin: "evpn"}
	disk := JournalKey{Kind: AttachmentVolume, Attachment: "cv-web-root.1", Epoch: 1, Name: "vu-root", Plugin: fakeVolumes}
	for name, tc := range map[string]struct {
		boot   string
		copies []client.Object
		answer error
		calls  int
		open   int
	}{
		"no grant names it":              {boot: "boot-1", calls: 1},
		"and the plugin has none":        {boot: "boot-1", answer: status.Error(codes.NotFound, "none"), calls: 1},
		"and the plugin does not answer": {boot: "boot-1", answer: status.Error(codes.Unavailable, "gone"), calls: 1, open: 2},
		"a grant names it":               {boot: "boot-1", copies: []client.Object{boundGrant(), volumeGrant("root")}, open: 2},
		"it is of this boot":             {boot: "boot-2", open: 2},
		"its boot is not known":          {boot: "", open: 2},
	} {
		t.Run(name, func(t *testing.T) {
			h, hb := settling(t, tc.copies...)
			unanswered(t, hb.journal, tc.boot, JournalAttach, nic)
			unanswered(t, hb.journal, tc.boot, JournalStage, disk)
			h.calls.failWith(detachMethod, tc.answer)
			h.calls.failWith(unstageMethod, tc.answer)
			settleNow(t, hb)
			if d, u := h.calls.count(detachMethod), h.calls.count(unstageMethod); d != tc.calls || u != tc.calls {
				t.Fatalf("%d Detach and %d Unstage, want %d of each", d, u, tc.calls)
			}
			if open, un := len(hb.journal.OpenAttachments()), len(hb.journal.Unresolved()); open != tc.open || un != tc.open {
				t.Fatalf("%d open and %d unresolved, want %d", open, un, tc.open)
			}
			if tc.calls == 0 {
				return
			}
			d := h.calls.lastRequest(detachMethod).(*networkpluginv1alpha1.DetachRequest)
			u := h.calls.lastRequest(unstageMethod).(*volumepluginv1alpha1.UnstageRequest)
			if d.GetAttachmentId() != nic.Attachment || d.GetSubject().GetMachineId() != "m-web" || d.GetSubject().GetInterface() != "eth0" || d.GetEpoch() != 1 ||
				u.GetAttachmentId() != disk.Attachment || u.GetVolumeId() != disk.Name || u.GetEpoch() != 1 {
				t.Errorf("Detach %v, Unstage %v", d, u)
			}
		})
	}
}

// TestAPluginThatLostItsStateReleasesNothing: it answers NotFound for an attachment
// that the journal has open in this boot, over the same verified connection. The host
// may still have the device, so the journal keeps it open, the host has let go of
// nothing, and nobody is taken for the one that let go.
func TestAPluginThatLostItsStateReleasesNothing(t *testing.T) {
	for _, state := range []JournalState{JournalCompleted, JournalUncertain, JournalFailed} {
		t.Run("the attach is "+string(state), func(t *testing.T) {
			h, hb := settling(t)
			evpn, _ := hb.eps.Plugin("evpn")
			volumes, err := hb.eps.VolumePlugin(fakeVolumes)
			if err != nil {
				t.Fatal(err)
			}
			for op, key := range map[JournalOp]JournalKey{
				JournalAttach: {Kind: AttachmentNetwork, Attachment: "cn", MachineUID: "m-web", Epoch: 1, Name: "eth0", Plugin: "evpn"},
				JournalStage:  {Kind: AttachmentVolume, Attachment: "cv", Epoch: 1, Name: "v", Plugin: fakeVolumes},
			} {
				id, err := hb.journal.Begin(op, key)
				if err != nil {
					t.Fatal(err)
				}
				if err := hb.journal.End(id, state, ""); err != nil {
					t.Fatal(err)
				}
			}
			release := func() {
				_, _ = evpn.client.Detach(t.Context(), &networkpluginv1alpha1.DetachRequest{AttachmentId: "cn", Subject: &corev1alpha1.NetworkSubject{MachineId: "m-web", Interface: "eth0"}, Epoch: 1})
				_, _ = volumes.client.Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: "cv", VolumeId: "v", Epoch: 1})
			}
			lost := status.Error(codes.NotFound, "no such attachment")
			h.calls.failWith(detachMethod, lost)
			h.calls.failWith(unstageMethod, lost)
			release()
			if n := len(hb.journal.OpenAttachments()); n != 2 {
				t.Fatalf("%d attachments are open, want both", n)
			}
			if held := hb.holding(t.Context()); !strings.Contains(held, "2 attachments") {
				t.Fatalf("the host has %q", held)
			}
			if by := hb.journal.UnstagedBy("cv"); by != "" {
				t.Fatalf("%s is taken for the one that let go", by)
			}

			// The host restarts: no device is left, whatever the plugin remembers.
			hb.journal.boot = "boot-3"
			release()
			if n := len(hb.journal.OpenAttachments()); n != 0 {
				t.Fatalf("%d attachments are open after a restart of the host", n)
			}
			if by := hb.journal.UnstagedBy("cv"); by != "" {
				t.Fatalf("%s is taken for the one that let go", by)
			}
		})
	}
}
