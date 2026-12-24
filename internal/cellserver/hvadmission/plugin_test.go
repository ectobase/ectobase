// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"context"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// hypervisor is host's identity, its certificate naming the storage
// addresses 2001:db8::1 and 2001:db8::2.
func hypervisor(host string) user.Info {
	return &user.DefaultInfo{Name: policy.HypervisorPrefix + host, Groups: []string{policy.GroupHypervisors, user.AllAuthenticated},
		Extra: map[string][]string{policy.ExtraIPSANs: {"2001:db8::1", "2001:db8::2"}}}
}

var broker = &user.DefaultInfo{Name: policy.GroupCellBroker, Groups: []string{policy.GroupCellBroker, user.AllAuthenticated}}

// attrs is a request of u: op on cur (old the stored object, nil for a
// create), on subresource sub.
func attrs(u user.Info, op admission.Operation, sub string, cur, old runtime.Object) admission.Attributes {
	m, _ := meta.Accessor(cur)
	return admission.NewAttributesRecord(cur, old, schema.GroupVersionKind{}, m.GetNamespace(), m.GetName(),
		schema.GroupVersionResource{}, sub, op, nil, false, u)
}

func testPlugin(owners ...*runtimeapi.MachineInstance) *Plugin {
	return New(Options{HostLabelKeys: []string{"zone"}, HostLeaseNamespace: "ectobase-system",
		LeaseDurationMin: 10 * time.Second, LeaseDurationMax: time.Minute,
		Host: func(_ context.Context, name string) (*runtimeapi.Host, error) {
			return &runtimeapi.Host{ObjectMeta: metav1.ObjectMeta{Name: name, UID: hostUID(name)},
				Status: runtimeapi.HostStatus{HostGeneration: &runtimeapi.HostGeneration{Name: "x", BootID: "boot-1"}}}, nil
		},
		Cell: func(context.Context) (*runtimeapi.CellIdentity, error) {
			return &runtimeapi.CellIdentity{Spec: runtimeapi.CellIdentitySpec{ComputeCellRef: runtimeapi.CellObjectReference{Name: "cell-a", UID: "cell-uid"}}}, nil
		},
		Owner: func(_ context.Context, ns, name string) (*runtimeapi.MachineInstance, error) {
			for _, o := range owners {
				if o.Namespace == ns && o.Name == name {
					return o.DeepCopy(), nil
				}
			}
			return nil, nil
		}})
}

// validate runs p on a, as the apiserver does.
func validate(p *Plugin, a admission.Attributes) error {
	return p.Validate(context.Background(), a, nil)
}
