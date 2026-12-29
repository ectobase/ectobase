// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package namespaceending_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/ectobase/ectobase/api/runtime"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/admission/grantassignment"
	"github.com/ectobase/ectobase/internal/admission/namespaceending"
)

const w = int64(runtime.DelegatedEpochs)

// TestAdmit: a namespace being deleted takes the creates that end something,
// and no other; what it refuses, it refuses with upstream's answer.
func TestAdmit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	namespace := func(name string, phase corev1.NamespacePhase) *corev1.Namespace {
		return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}, Status: corev1.NamespaceStatus{Phase: phase}}
	}
	cs := fake.NewClientset(namespace("going", corev1.NamespaceTerminating), namespace("active", corev1.NamespaceActive))
	factory := informers.NewSharedInformerFactory(cs, 0)

	assignment := func(releasing bool) grantassignment.Instance {
		return grantassignment.Instance{UID: "a", MachineUID: "m", Epoch: 1, Delegation: &grantassignment.Delegation{Releasing: releasing,
			Subjects: &runtime.DelegatedSubjects{
				Volumes: []runtime.FenceVolume{{VolumeUID: "v", Pool: "ssd", UpToEpoch: 7 + w}},
				Plugins: []runtime.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []runtime.FenceInterface{{Name: "eth0", UpToEpoch: 1 + w}}}},
			}}}
	}
	instances := map[string]grantassignment.Instance{
		"releasing": assignment(true),
		"active":    assignment(false), // or Revoking with a reason: a Fence ends it
		"plain":     {UID: "p", MachineUID: "m", Epoch: 1},
	}
	broken := errors.New("etcd is away")
	p, err := namespaceending.New()
	if err != nil {
		t.Fatal(err)
	}
	p.SetExternalKubeInformerFactory(factory)
	p.SetExternalKubeClientSet(cs)
	if p.ValidateInitialization() == nil {
		t.Fatal("initialized without a lookup")
	}
	p.SetInstance(func(_ context.Context, _, name string) (grantassignment.Instance, bool, error) {
		if name == "broken.e1" {
			return grantassignment.Instance{}, false, broken
		}
		i, ok := instances[strings.TrimSuffix(name, ".e1")]
		return i, ok, nil
	})
	if err := p.ValidateInitialization(); err != nil {
		t.Fatal(err)
	}
	factory.Start(ctx.Done())
	factory.WaitForCacheSync(ctx.Done())

	fence := func(name string, machine types.UID, epoch int64, assignment types.UID) *runtime.Fence {
		ref := runtime.MachineReference{Name: name, UID: machine}
		f := &runtime.Fence{ObjectMeta: metav1.ObjectMeta{Name: runtime.FenceName(ref, epoch)}, Spec: runtime.FenceSpec{MachineRef: ref, Epoch: epoch}}
		if assignment != "" {
			f.Spec.AssignmentRef = &runtime.AssignmentReference{Name: name + ".e1", UID: assignment}
		}
		return f
	}
	na := func(instance string, uid types.UID, iface string, delegates bool) *runtime.NetworkAttachment {
		g := &runtime.NetworkAttachment{Spec: runtime.NetworkAttachmentSpec{InstanceName: instance, InstanceUID: uid, Interface: iface, Epoch: 1,
			PluginRef: &runtime.NetworkPluginReference{Name: "evpn"}}}
		if delegates {
			g.Spec.Delegation = &runtime.EpochDelegation{UpToEpoch: 1 + w}
		}
		return g
	}
	va := func(instance string, uid types.UID, epoch int64) *runtime.VolumeAttachment {
		return &runtime.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{storagev1alpha1.LabelVolumeUID: "v", storagev1alpha1.LabelVolumePool: "ssd"}},
			Spec:       runtime.VolumeAttachmentSpec{InstanceName: instance, InstanceUID: uid, Epoch: epoch, Delegation: &runtime.EpochDelegation{UpToEpoch: epoch + w}}}
	}
	const admitted, terminating, internal, missing = "admitted", "terminating", "internal error", "no namespace"
	for _, tc := range []struct {
		name, namespace, kind, resource string
		obj                             kruntime.Object
		want                            string
	}{
		{"a Fence of an assignment", "going", "Fence", "fences", fence("active", "m", 1, "a"), admitted},
		{"a Fence of what only holds a place", "going", "Fence", "fences", fence("plain", "m", 1, ""), terminating},
		{"a Fence that names a place as its assignment", "going", "Fence", "fences", fence("plain", "m", 1, "p"), terminating},
		{"a Fence of an unknown instance", "going", "Fence", "fences", fence("gone", "m", 1, ""), terminating},
		{"a Fence of another Machine of the name", "going", "Fence", "fences", fence("active", "m0", 1, "a"), terminating},
		{"a Fence of another epoch", "going", "Fence", "fences", fence("active", "m", 2, "a"), terminating},
		{"a Fence of an earlier assignment of the name", "going", "Fence", "fences", fence("active", "m", 1, "a0"), terminating},
		{"a Fence of an assignment that does not name it", "going", "Fence", "fences", fence("active", "m", 1, ""), terminating},
		{"a Fence whose instance cannot be read", "going", "Fence", "fences", fence("broken", "m", 1, ""), internal},
		{"a recorded interface's grant, to release it", "going", "NetworkAttachment", "networkattachments", na("releasing", "a", "eth0", true), admitted},
		{"a recorded volume's grant, to release it", "going", "VolumeAttachment", "volumeattachments", va("releasing", "a", 7), admitted},
		{"a grant of an assignment that is not releasing", "going", "NetworkAttachment", "networkattachments", na("active", "a", "eth0", true), terminating},
		{"a grant of an earlier assignment of the name", "going", "NetworkAttachment", "networkattachments", na("releasing", "a0", "eth0", true), terminating},
		{"a grant of an unrecorded interface", "going", "NetworkAttachment", "networkattachments", na("releasing", "a", "eth1", true), terminating},
		{"a grant of a recorded volume at another epoch", "going", "VolumeAttachment", "volumeattachments", va("releasing", "a", 8), terminating},
		{"a grant that delegates nothing", "going", "NetworkAttachment", "networkattachments", na("plain", "p", "eth0", false), terminating},
		{"an instance", "going", "MachineInstance", "machineinstances", &runtime.MachineInstance{}, terminating},
		{"an instance, in a namespace that stays", "active", "MachineInstance", "machineinstances", &runtime.MachineInstance{}, admitted},
		{"a Fence without its namespace", "absent", "Fence", "fences", fence("plain", "m", 1, ""), missing},
	} {
		name := ""
		if m, ok := tc.obj.(metav1.Object); ok {
			name = m.GetName()
		}
		a := admission.NewAttributesRecord(tc.obj, nil, runtime.Kind(tc.kind).WithVersion(""), tc.namespace, name,
			runtime.Resource(tc.resource).WithVersion(""), "", admission.Create, &metav1.CreateOptions{}, false, &user.DefaultInfo{Name: "u"})
		actx, stop := context.WithTimeout(ctx, 10*time.Second)
		err := p.Admit(actx, a, nil)
		stop()
		got := "other: " + errString(err)
		switch {
		case err == nil:
			got = admitted
		case apierrors.IsForbidden(err) && apierrors.HasStatusCause(err, corev1.NamespaceTerminatingCause):
			got = terminating
		case apierrors.IsInternalError(err):
			got = internal
		case apierrors.IsNotFound(err):
			got = missing
		}
		if got != tc.want {
			t.Errorf("%s: %s, want %s", tc.name, got, tc.want)
		}
	}
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
