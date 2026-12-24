// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"context"
	"errors"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

// runtimeReport is host's machine runtime report for incarnation uid.
func runtimeReport(host string, uid types.UID) *runtimeapi.HostProviderStatus {
	return &runtimeapi.HostProviderStatus{
		ObjectMeta: metav1.ObjectMeta{Name: runtimeapi.HostProviderStatusName("cell-uid", uid, runtimeapi.ProviderMachineRuntime, uid)},
		Spec: runtimeapi.HostProviderStatusSpec{
			HostRef:     runtimeapi.HostReference{Name: host, UID: uid, Generation: "x"},
			ProviderRef: runtimeapi.ProviderReference{Kind: runtimeapi.ProviderMachineRuntime, Name: "ch", UID: uid},
		},
		Status: runtimeapi.HostProviderStatusStatus{ObservedHostUID: uid},
	}
}

// TestHostProviderStatus (plan B PR.2; design §4.26): the hypervisor of
// {H, u} writes the MachineRuntime report of {H, u} only, u being the
// Host's UID as stored now; never another host's, another incarnation's,
// or another provider kind's report. A failed read of the Host refuses
// with 503.
func TestHostProviderStatus(t *testing.T) {
	p := testPlugin()
	own := runtimeReport("a", hostUID("a"))
	for _, tc := range []struct {
		name string
		a    admission.Attributes
	}{
		{"create its own", attrs(hypervisor("a"), admission.Create, "", own, nil)},
		{"update its own", attrs(hypervisor("a"), admission.Update, "", own, own)},
		{"update its own status", attrs(hypervisor("a"), admission.Update, "status", own, own)},
	} {
		if err := validate(p, tc.a); err != nil {
			t.Errorf("%s: %v", tc.name, err)
		}
	}

	volume := runtimeReport("a", hostUID("a"))
	foreign := runtimeReport("a", hostUID("a"))
	foreign.Name = runtimeapi.HostProviderStatusName("another-cell", hostUID("a"), runtimeapi.ProviderMachineRuntime, hostUID("a"))
	volume.Spec.ProviderRef = runtimeapi.ProviderReference{Kind: runtimeapi.ProviderVolumePool, Name: "ceph-a", UID: "pool"}
	for _, tc := range []struct {
		name, want string
		a          admission.Attributes
	}{
		{"another host's", "writes only its own reports", attrs(hypervisor("a"), admission.Create, "", runtimeReport("b", hostUID("b")), nil)},
		{"another host named with its own UID", "writes only its own reports", attrs(hypervisor("a"), admission.Create, "", runtimeReport("b", hostUID("a")), nil)},
		{"another host's status", "writes only its own reports",
			attrs(hypervisor("a"), admission.Update, "status", runtimeReport("b", hostUID("b")), runtimeReport("b", hostUID("b")))},
		{"an earlier incarnation's", "current incarnation", attrs(hypervisor("a"), admission.Create, "", runtimeReport("a", "hu-a-old"), nil)},
		{"an earlier incarnation's status", "current incarnation",
			attrs(hypervisor("a"), admission.Update, "status", runtimeReport("a", "hu-a-old"), runtimeReport("a", "hu-a-old"))},
		{"its own under another cell's name", "after its cell", attrs(hypervisor("a"), admission.Create, "", foreign, nil)},
		{"a volume pool's", "only its machine runtime's report", attrs(hypervisor("a"), admission.Update, "status", volume, volume)},
		{"a delete", "delete nothing", attrs(hypervisor("a"), admission.Delete, "", own, own)},
	} {
		err := validate(p, tc.a)
		if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want Forbidden naming %q", tc.name, err, tc.want)
		}
	}

	// The Host gone: no report of it is admitted.
	gone := testPlugin()
	gone.o.Host = func(context.Context, string) (*runtimeapi.Host, error) { return nil, nil }
	if err := validate(gone, attrs(hypervisor("a"), admission.Create, "", own, nil)); !apierrors.IsForbidden(err) {
		t.Errorf("the Host gone: %v", err)
	}
	failing := testPlugin()
	failing.o.Host = func(context.Context, string) (*runtimeapi.Host, error) { return nil, errors.New("etcd down") }
	if err := validate(failing, attrs(hypervisor("a"), admission.Create, "", own, nil)); !apierrors.IsServiceUnavailable(err) {
		t.Errorf("a failed read: %v, want 503", err)
	}
	nameless := testPlugin()
	nameless.o.Cell = func(context.Context) (*runtimeapi.CellIdentity, error) { return nil, nil }
	if err := validate(nameless, attrs(hypervisor("a"), admission.Create, "", own, nil)); !apierrors.IsForbidden(err) {
		t.Errorf("a cell without an identity: %v", err)
	}
	// Others are not this plugin's: the broker's reflection is
	// cellcontrollers'.
	if err := validate(p, attrs(broker, admission.Update, "status", volume, volume)); err != nil {
		t.Errorf("the broker: %v", err)
	}
}
