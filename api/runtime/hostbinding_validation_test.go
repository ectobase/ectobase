// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func binding(revision int64, host string) *HostBinding {
	return &HostBinding{Revision: revision, HostRef: HostReference{Name: host, UID: "uid-1", Generation: "x"}, InstanceUID: "i1", MachineEpoch: 5}
}

func authorization(revision int64, host string) *VolumeAuthorization {
	return &VolumeAuthorization{BindingRevision: revision, HostRef: HostReference{Name: host, UID: "uid-1", Generation: "x"}, Credential: []byte("k")}
}

// ofExecution makes a grant an execution's, which a host may hold.
var ofExecution = &GrantAssignmentReference{Name: "web.e1", UID: "a-uid", GrantUID: "g-uid"}

// boundVolume is a grant whose volume epoch (12) is not its Machine's (5).
func boundVolume(b *HostBinding, a *VolumeAuthorization) *VolumeAttachment {
	return &VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e5.root"},
		Spec: VolumeAttachmentSpec{VolumeRef: LocalObjectReference{Name: "data"}, InstanceName: "web.e5",
			InstanceUID: "i1", Volume: "root", Epoch: 12, Mode: GrantModeActive, CellRef: cellA.DeepCopy(), AssignmentRef: ofExecution},
		Status: VolumeAttachmentStatus{HostBinding: b, Authorization: a},
	}
}

// TestHostBinding: one revision is one binding of the grant's instance, on
// volume and network grants alike, and the epochs are not compared.
func TestHostBinding(t *testing.T) {
	spoiled := func(f func(*HostBinding)) *HostBinding {
		b := binding(2, "host-1")
		f(b)
		return b
	}
	tests := []struct {
		name     string
		old, cur *HostBinding
		wantErr  string
	}{
		{name: "none"},
		{name: "the first", cur: binding(1, "host-1")},
		{name: "the same", old: binding(2, "host-1"), cur: binding(2, "host-1")},
		{name: "a newer one of another host", old: binding(2, "host-1"), cur: binding(3, "host-2")},
		{name: "a newer one of the same host", old: binding(2, "host-1"), cur: binding(3, "host-1")},
		{name: "removed", old: binding(2, "host-1"), wantErr: "status.hostBinding: Forbidden"},
		{name: "an older one", old: binding(2, "host-1"), cur: binding(1, "host-1"), wantErr: "status.hostBinding.revision: Invalid value"},
		{name: "another host at the revision", old: binding(2, "host-1"), cur: binding(2, "host-2"), wantErr: "status.hostBinding: Forbidden"},
		{name: "the host recreated, at the revision", old: binding(2, "host-1"), cur: spoiled(func(b *HostBinding) { b.HostRef.UID = "uid-2" }), wantErr: "status.hostBinding: Forbidden"},
		{name: "another machine epoch at the revision", old: binding(2, "host-1"), cur: spoiled(func(b *HostBinding) { b.MachineEpoch = 6 }), wantErr: "status.hostBinding: Forbidden"},
		{name: "no revision", cur: spoiled(func(b *HostBinding) { b.Revision = 0 }), wantErr: "status.hostBinding.revision: Invalid value"},
		{name: "no host UID", cur: spoiled(func(b *HostBinding) { b.HostRef.UID = "" }), wantErr: "status.hostBinding.hostRef.uid: Required value"},
		// So no call to a runtime names a host without one.
		{name: "no host generation", cur: spoiled(func(b *HostBinding) { b.HostRef.Generation = "" }), wantErr: "status.hostBinding.hostRef.generation: Required value"},
		{name: "no host", cur: spoiled(func(b *HostBinding) { b.HostRef.Name = "" }), wantErr: "status.hostBinding.hostRef.name"},
		{name: "another instance", cur: spoiled(func(b *HostBinding) { b.InstanceUID = "i2" }), wantErr: "status.hostBinding.instanceUID: Invalid value"},
		{name: "no machine epoch", cur: spoiled(func(b *HostBinding) { b.MachineEpoch = 0 }), wantErr: "status.hostBinding.machineEpoch: Invalid value"},
	}
	ctx := context.Background()
	for _, tt := range tests {
		t.Run("volume, "+tt.name, func(t *testing.T) {
			wantError(t, boundVolume(tt.cur, nil).ValidateUpdate(ctx, boundVolume(tt.old, nil)).ToAggregate(), tt.wantErr)
		})
		t.Run("network, "+tt.name, func(t *testing.T) {
			grant := func(b *HostBinding) *NetworkAttachment {
				return &NetworkAttachment{
					ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e5.eth0"},
					Spec:       NetworkAttachmentSpec{ClassName: "evpn", InstanceName: "web.e5", InstanceUID: "i1", Interface: "eth0", Epoch: 5, Mode: GrantModeActive, CellRef: cellA.DeepCopy(), AssignmentRef: ofExecution},
					Status:     NetworkAttachmentStatus{HostBinding: b},
				}
			}
			wantError(t, grant(tt.cur).ValidateUpdate(ctx, grant(tt.old)).ToAggregate(), tt.wantErr)
		})
	}
}

// TestVolumeAuthorization: an authorization is written only for the binding
// the grant shows, so a delayed answer never replaces a newer binding's.
func TestVolumeAuthorization(t *testing.T) {
	// What central delegates by is bound to no host.
	baseGrant := func(a *VolumeAuthorization) *VolumeAttachment {
		va := boundVolume(nil, a)
		va.Spec.AssignmentRef, va.Spec.Delegation = nil, &EpochDelegation{UpToEpoch: va.Spec.Epoch + DelegatedEpochs}
		return va
	}
	tests := []struct {
		name     string
		old, cur *VolumeAttachment
		wantErr  string
	}{
		{name: "for the binding", old: boundVolume(binding(1, "host-1"), nil), cur: boundVolume(binding(1, "host-1"), authorization(1, "host-1"))},
		{name: "kept while the binding moves on", old: boundVolume(binding(1, "host-1"), authorization(1, "host-1")), cur: boundVolume(binding(2, "host-2"), authorization(1, "host-1"))},
		{name: "removed", old: boundVolume(binding(2, "host-2"), authorization(1, "host-1")), cur: boundVolume(binding(2, "host-2"), nil)},
		{name: "replaced for the newer binding", old: boundVolume(binding(2, "host-2"), authorization(1, "host-1")), cur: boundVolume(binding(2, "host-2"), authorization(2, "host-2"))},
		{name: "a delayed answer of the earlier binding", old: boundVolume(binding(2, "host-2"), nil), cur: boundVolume(binding(2, "host-2"), authorization(1, "host-1")), wantErr: "status.authorization: Forbidden"},
		{name: "a delayed answer over the newer one", old: boundVolume(binding(2, "host-2"), authorization(2, "host-2")), cur: boundVolume(binding(2, "host-2"), authorization(1, "host-1")), wantErr: "status.authorization: Forbidden"},
		{name: "another host at the revision", old: boundVolume(binding(2, "host-2"), nil), cur: boundVolume(binding(2, "host-2"), authorization(2, "host-1")), wantErr: "status.authorization: Forbidden"},
		{name: "ahead of the binding", old: boundVolume(binding(1, "host-1"), nil), cur: boundVolume(binding(1, "host-1"), authorization(2, "host-1")), wantErr: "status.authorization.bindingRevision: Invalid value"},
		{name: "without a binding", old: boundVolume(nil, nil), cur: boundVolume(nil, authorization(1, "host-1")), wantErr: "status.authorization: Forbidden"},
		{name: "a base grant's", old: baseGrant(nil), cur: baseGrant(authorization(1, "host-1")), wantErr: "status.authorization: Forbidden"},
		{name: "no revision", old: boundVolume(binding(1, "host-1"), nil), cur: boundVolume(binding(1, "host-1"), authorization(0, "host-1")), wantErr: "status.authorization.bindingRevision: Invalid value"},
		{name: "no host", old: boundVolume(binding(1, "host-1"), nil), cur: boundVolume(binding(1, "host-1"), authorization(1, "")), wantErr: "status.authorization.hostRef.name"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wantError(t, tt.cur.ValidateUpdate(context.Background(), tt.old).ToAggregate(), tt.wantErr)
		})
	}
}

// TestVolumeAuthorizationOfAHost: a grant is never labelled for one host, which is what
// shows it to that host, while it carries another's credential.
func TestVolumeAuthorizationOfAHost(t *testing.T) {
	labelled := func(host, uid string, a *VolumeAuthorization) *VolumeAttachment {
		b := binding(1, "host-1")
		if a != nil {
			b.Revision = a.BindingRevision
		}
		va := boundVolume(b, a)
		if host != "" {
			va.Labels, va.Annotations = map[string]string{LabelHost: host}, map[string]string{AnnotationHostUID: uid}
		}
		return va
	}
	for _, tt := range []struct {
		name     string
		old, cur *VolumeAttachment
		wantErr  string
	}{
		{name: "delivered to its host", old: labelled("host-1", "uid-1", nil), cur: labelled("host-1", "uid-1", authorization(1, "host-1"))},
		{name: "delivered before the label", old: labelled("", "", nil), cur: labelled("", "", authorization(1, "host-1"))},
		{name: "then labelled", old: labelled("", "", authorization(1, "host-1")), cur: labelled("host-1", "uid-1", authorization(1, "host-1"))},
		{name: "delivered to another host", old: labelled("host-2", "uid-1", nil), cur: labelled("host-2", "uid-1", authorization(1, "host-1")), wantErr: "status.authorization.hostRef: Forbidden"},
		{name: "labelled for another host", old: labelled("", "", authorization(1, "host-1")), cur: labelled("host-2", "uid-1", authorization(1, "host-1")), wantErr: "status.authorization.hostRef: Forbidden"},
		{name: "labelled for the host recreated", old: labelled("", "", authorization(1, "host-1")), cur: labelled("host-1", "uid-2", authorization(1, "host-1")), wantErr: "status.authorization.hostRef: Forbidden"},
		{name: "labelled without the host's UID", old: labelled("", "", authorization(1, "host-1")), cur: labelled("host-1", "", authorization(1, "host-1")), wantErr: "status.authorization.hostRef: Forbidden"},
		{name: "a newer one", old: labelled("host-1", "uid-1", authorization(1, "host-1")), cur: labelled("host-1", "uid-1", authorization(2, "host-1"))},
		{name: "an earlier one again", old: labelled("host-1", "uid-1", authorization(2, "host-1")), cur: labelled("host-1", "uid-1", authorization(1, "host-1")), wantErr: "status.hostBinding.revision: Invalid value"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			wantError(t, tt.cur.ValidateUpdate(context.Background(), tt.old).ToAggregate(), tt.wantErr)
		})
	}
}

// TestPluginRefIsSetOnce: a network grant's provider, by name and UID.
func TestPluginRefIsSetOnce(t *testing.T) {
	grant := func(ref *NetworkPluginReference) *NetworkAttachment {
		return &NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e5.eth0"},
			Spec: NetworkAttachmentSpec{ClassName: "evpn", InstanceName: "web.e5", InstanceUID: "i1", Interface: "eth0",
				Epoch: 5, Mode: GrantModeActive, Delegation: &EpochDelegation{UpToEpoch: 1005}, PluginRef: ref},
		}
	}
	ref := &NetworkPluginReference{Name: "evpn", UID: "p1"}
	for _, tt := range []struct {
		name     string
		old, cur *NetworkPluginReference
		wantErr  string
	}{
		{name: "set", cur: ref},
		{name: "kept", old: ref, cur: ref},
		{name: "removed", old: ref, wantErr: "spec.pluginRef: Forbidden"},
		{name: "the plugin registered again", old: ref, cur: &NetworkPluginReference{Name: "evpn", UID: "p2"}, wantErr: "spec.pluginRef: Forbidden"},
		{name: "no UID", cur: &NetworkPluginReference{Name: "evpn"}, wantErr: "spec.pluginRef.uid: Required value"},
		{name: "another plugin", old: ref, cur: &NetworkPluginReference{Name: "bridge", UID: "p1"}, wantErr: "spec.pluginRef: Forbidden"},
		{name: "a bad name", cur: &NetworkPluginReference{Name: "Evpn", UID: "p1"}, wantErr: "spec.pluginRef.name: Invalid value"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			wantError(t, grant(tt.cur).ValidateUpdate(context.Background(), grant(tt.old)).ToAggregate(), tt.wantErr)
		})
	}
}

func TestNetworkBindingData(t *testing.T) {
	grant := func(size int) *NetworkAttachment {
		return &NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e5.eth0"},
			Spec:       NetworkAttachmentSpec{ClassName: "evpn", InstanceName: "web.e5", InstanceUID: "i1", Interface: "eth0", Epoch: 5, Mode: GrantModeActive, CellRef: cellA.DeepCopy(), AssignmentRef: ofExecution},
			Status:     NetworkAttachmentStatus{Binding: &NetworkBinding{Data: make([]byte, size), Epoch: 5}},
		}
	}
	wantError(t, grant(MaxNetworkBindingSize).Validate(context.Background()).ToAggregate(), "")
	wantError(t, grant(MaxNetworkBindingSize+1).Validate(context.Background()).ToAggregate(), "status.binding.data: Too long")
	committed := grant(0)
	committed.Status.CommittedBinding = &NetworkBinding{Data: make([]byte, MaxNetworkBindingSize+1), Epoch: 5}
	wantError(t, committed.Validate(context.Background()).ToAggregate(), "status.committedBinding.data: Too long")
	// Opaque: bytes that are no text are as good as any.
	raw := grant(0)
	raw.Status.Binding.Data = []byte{0xff, 0x00, 0xfe}
	wantError(t, raw.Validate(context.Background()).ToAggregate(), "")
}

func TestValidateHostVolumePlugins(t *testing.T) {
	for _, tt := range []struct {
		name    string
		plugins []VolumePlugin
		wantErr string
	}{
		{name: "two drivers of two plugins", plugins: []VolumePlugin{{Name: "ceph", Drivers: []string{"ceph-rbd"}, Ready: true, InstanceID: "p1"}, {Name: "nvme", Drivers: []string{"nvme-of"}}}},
		{name: "an ambiguous driver", plugins: []VolumePlugin{{Name: "a", Drivers: []string{"x", "y"}, AmbiguousDrivers: []string{"x"}}, {Name: "b", Drivers: []string{"x"}, AmbiguousDrivers: []string{"x"}}}},
		{name: "ambiguous with a plugin left out", plugins: []VolumePlugin{{Name: "a", Drivers: []string{"x"}, AmbiguousDrivers: []string{"x"}}}},
		{name: "an ambiguity one entry hides", plugins: []VolumePlugin{{Name: "a", Drivers: []string{"x"}, AmbiguousDrivers: []string{"x"}}, {Name: "b", Drivers: []string{"x"}}}, wantErr: "status.volumePlugins[1].ambiguousDrivers: Required value"},
		{name: "ambiguous, but not its own", plugins: []VolumePlugin{{Name: "a", Drivers: []string{"x"}, AmbiguousDrivers: []string{"y"}}}, wantErr: "status.volumePlugins[0].ambiguousDrivers[0]: Invalid value"},
		{name: "no driver", plugins: []VolumePlugin{{Name: "a"}}, wantErr: "status.volumePlugins[0].drivers: Required value"},
		{name: "a driver twice", plugins: []VolumePlugin{{Name: "a", Drivers: []string{"x", "x"}}}, wantErr: "status.volumePlugins[0].drivers[1]: Duplicate value"},
		{name: "a name twice", plugins: []VolumePlugin{{Name: "a", Drivers: []string{"x"}}, {Name: "a", Drivers: []string{"y"}}}, wantErr: "status.volumePlugins[1].name: Duplicate value"},
		{name: "a bad name", plugins: []VolumePlugin{{Name: "A_b", Drivers: []string{"x"}}}, wantErr: "status.volumePlugins[0].name: Invalid value"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := validHost()
			h.Status.VolumePlugins = tt.plugins
			wantError(t, h.Validate(context.Background()).ToAggregate(), tt.wantErr)
		})
	}
}

// TestLivenessEpochNeverDecreases, and moves the report's generation.
func TestLivenessEpochNeverDecreases(t *testing.T) {
	at := func(epoch int64) *HostProviderStatus {
		r := validReport()
		r.Spec.LivenessEpoch = epoch
		return r
	}
	ctx := context.Background()
	wantError(t, at(2).ValidateUpdate(ctx, at(1)).ToAggregate(), "")
	wantError(t, at(1).ValidateUpdate(ctx, at(2)).ToAggregate(), "spec.livenessEpoch: Invalid value")
	wantError(t, at(-1).Validate(ctx).ToAggregate(), "spec.livenessEpoch: Invalid value")
	if !at(2).SpecChanged(at(1)) {
		t.Error("another livenessEpoch keeps the generation: the last assessment would stay current")
	}
}

func wantError(t *testing.T, err error, want string) {
	t.Helper()
	switch {
	case want == "" && err != nil:
		t.Fatalf("unexpected error: %v", err)
	case want != "" && (err == nil || !strings.Contains(err.Error(), want)):
		t.Fatalf("error %v, want one containing %q", err, want)
	}
}
