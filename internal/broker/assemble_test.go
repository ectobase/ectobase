// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/testenv"
)

// The central cache holds the cell's own objects only, by the selectors
// central's authorizer accepts from the cell's principal (spec §3.4): its
// ComputeCell by name, the runtime objects by its cell
// label (Equals, never "in"); MachineClasses, which every cell reads, in
// full; nothing else.
func TestCentralCacheOptions(t *testing.T) {
	o := broker.CentralCacheOptions("cell-a")
	byName := map[reflect.Type]string{}
	for obj, by := range o.ByObject {
		typ := reflect.TypeOf(obj).Elem()
		switch obj.(type) {
		case *computev1alpha1.ComputeCell:
			if by.Field == nil || by.Field.String() != fields.OneTermEqualSelector("metadata.name", "cell-a").String() || by.Label != nil {
				t.Errorf("ComputeCell by %v / %v", by.Field, by.Label)
			}
		case *runtimev1alpha1.MachineInstance, *runtimev1alpha1.NetworkAttachment, *runtimev1alpha1.VolumeAttachment, *runtimev1alpha1.HostProviderStatus:
			if by.Label == nil || by.Label.String() != labels.SelectorFromSet(labels.Set{runtimev1alpha1.LabelCell: "cell-a"}).String() || by.Field != nil {
				t.Errorf("%s by %v / %v", typ.Name(), by.Field, by.Label)
			}
		default:
			t.Errorf("%s is cached by %+v", typ.Name(), by)
		}
		byName[typ] = typ.Name()
	}
	if len(byName) != 5 {
		t.Errorf("selected kinds %v, want ComputeCell, MachineInstance, NetworkAttachment, VolumeAttachment, HostProviderStatus", byName)
	}
	if o.DefaultLabelSelector != nil || o.DefaultFieldSelector != nil || len(o.DefaultNamespaces) != 0 {
		t.Errorf("defaults %+v: only MachineClasses are cached unscoped", o)
	}
}

// recorder is a manager that records the runnables added to it.
type recorder struct {
	manager.Manager
	added []manager.Runnable
}

func (r *recorder) Add(run manager.Runnable) error {
	r.added = append(r.added, run)
	return r.Manager.Add(run)
}

// The host scheduler and the hostwatch run in processes of their own, under
// identities of their own (cell-controllers spec §5.1): the broker runs no
// controller of them.
func TestAssembleRunsNoHostControllers(t *testing.T) {
	cfg := &rest.Config{Host: "https://127.0.0.1:1"}
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  testenv.Scheme(),
		Metrics: metricsserver.Options{BindAddress: "0"},
		// Other tests of this process set up controllers of these names.
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
	})
	if err != nil {
		t.Fatal(err)
	}
	rec := &recorder{Manager: mgr}
	if _, err := broker.Assemble(rec, broker.Config{Cell: "cell-a", CentralConfig: cfg, LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace}); err != nil {
		t.Fatal(err)
	}
	if len(rec.added) == 0 {
		t.Fatal("the broker added nothing")
	}
	for _, run := range rec.added {
		v := reflect.Indirect(reflect.ValueOf(run))
		if v.Kind() != reflect.Struct {
			continue
		}
		if name := v.FieldByName("Name"); name.IsValid() && name.Kind() == reflect.String {
			if n := name.String(); n == "host-scheduler" || n == "hostwatch" {
				t.Errorf("the broker runs the controller %s", n)
			}
		}
	}
}

// The broker caches the hosts' Leases and the cell processes' election and
// progress Leases (for SchedulingReady and RecoveryControllerReady), and no
// other namespace's.
func TestCellCacheOptions(t *testing.T) {
	o := broker.CellCacheOptions(runtimev1alpha1.DefaultHostLeaseNamespace)
	for obj, by := range o.ByObject {
		if _, ok := obj.(*coordinationv1.Lease); !ok {
			t.Errorf("%T is cached by %+v", obj, by)
			continue
		}
		if len(by.Namespaces) != 2 {
			t.Errorf("Leases in %v", by.Namespaces)
		}
		for _, ns := range []string{runtimev1alpha1.DefaultHostLeaseNamespace, runtimev1alpha1.DefaultElectionNamespace} {
			if _, ok := by.Namespaces[ns]; !ok {
				t.Errorf("Leases in %v, not in %s", by.Namespaces, ns)
			}
		}
	}
	if len(o.ByObject) != 1 {
		t.Errorf("%d kinds selected", len(o.ByObject))
	}
}

// A broker that is stopped in the moment it sets up its controllers on
// central ends by itself, and it adds none of them to its manager: one that is
// stopped while runnables are added to it one after the other can block itself
// for its whole grace period (controller-runtime 0.25.3).
func TestBrokerStoppedWhileAttachingEnds(t *testing.T) {
	cfg := &rest.Config{Host: "https://127.0.0.1:1"}
	// Every kind is known without an answer; nothing listens on that address.
	kinds := meta.NewDefaultRESTMapper(nil)
	for kind := range testenv.Scheme().AllKnownTypes() {
		kinds.Add(kind, meta.RESTScopeNamespace)
	}
	mapper := func(*rest.Config, *http.Client) (meta.RESTMapper, error) { return kinds, nil }
	for i := range 20 {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			t.Parallel()
			mgr, err := ctrl.NewManager(cfg, ctrl.Options{
				Scheme:         testenv.Scheme(),
				Metrics:        metricsserver.Options{BindAddress: "0"},
				Controller:     config.Controller{SkipNameValidation: new(true)},
				MapperProvider: mapper,
			})
			if err != nil {
				t.Fatal(err)
			}
			rec := &recorder{Manager: mgr}
			if _, err := broker.Assemble(rec, broker.Config{Cell: "cell-a", CentralConfig: cfg, LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace,
				HeartbeatDuration: 40 * time.Second}); err != nil {
				t.Fatal(err)
			}
			at := slices.IndexFunc(rec.added, func(r manager.Runnable) bool { _, ok := r.(*broker.CentralAttacher); return ok })
			attacher := rec.added[at].(*broker.CentralAttacher)
			attacher.Attach = func() (cluster.Cluster, error) {
				return cluster.New(cfg, func(o *cluster.Options) { o.Scheme, o.MapperProvider = testenv.Scheme(), mapper })
			}
			ctx, stop := context.WithCancel(t.Context())
			setup, before := attacher.Setup, 0
			attacher.Setup = func(cc cluster.Cluster) ([]manager.Runnable, error) {
				before = len(rec.added)
				go func() { time.Sleep(time.Duration(i) * 15 * time.Microsecond); stop() }()
				return setup(cc)
			}
			if err := mgr.Start(ctx); err != nil {
				t.Error(err)
			}
			if more := len(rec.added) - before; more != 0 {
				t.Errorf("%d runnables added to the running manager", more)
			}
		})
	}
}
