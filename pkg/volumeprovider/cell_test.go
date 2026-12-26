// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/index"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/providercell"
)

// TestNewCellAsksWhoseAPIItIs: before the connection to a cell does anything
// else, a lease included. The unit tests of cellconn.Connect have the answers.
func TestNewCellAsksWhoseAPIItIs(t *testing.T) {
	var asked []string
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked = append(asked, r.Method+" "+r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"apiVersion":"runtime.ectobase.dev/v1alpha1","kind":"CellIdentity","metadata":{"name":"local"},"spec":{"computeCellRef":{"name":"b","uid":"uid-b"}}}`))
	}))
	defer api.Close()
	cells := providercell.New(providercell.Config{Wrap: func(_ string, cfg *rest.Config) { *cfg = rest.Config{Host: api.URL} }})
	_, err := newCell(t.Context(), Options{Cells: cells}, providercell.Cell{Name: "a", UID: "uid-a"}, &endpoints{})
	if err == nil || !strings.Contains(err.Error(), "which cell a (UID uid-a) publishes") {
		t.Errorf("the API of another cell: %v", err)
	}
	if want := []string{"GET /apis/runtime.ectobase.dev/v1alpha1/cellidentities/local"}; !slices.Equal(asked, want) {
		t.Errorf("requests %v, want %v", asked, want)
	}
}

type clientOnly struct{ client.Client }

func (c clientOnly) GetClient() client.Client    { return c.Client }
func (c clientOnly) GetAPIReader() client.Reader { return c.Client }

// TestBothSidesGetTheOptions: a cell's reconcilers get all that central's do. Without the
// handover's deadline, a live migration inside a cell cut its source off at once, and the
// guest could lose its memory.
func TestBothSidesGetTheOptions(t *testing.T) {
	opts := Options{Pool: testPool, Provisioner: "p", Capacity: resource.MustParse("1Gi"), Config: &rest.Config{}, VolumeRuntime: fake.Serve(t, fake.NewVolumeRuntime().Register),
		ReachableFrom:  &metav1.LabelSelector{MatchLabels: map[string]string{"a": "b"}},
		ResyncInterval: 3 * time.Second, CallTimeout: 5 * time.Second, HandoverDeadline: 7 * time.Second}
	if err := opts.complete(); err != nil {
		t.Fatal(err)
	}
	mgr, backend := clientOnly{crfake.NewClientBuilder().Build()}, volumeruntimev1alpha1.NewVolumeRuntimeClient(opts.VolumeRuntime)
	for _, inCell := range []bool{false, true} {
		grants, fences := opts.grantReconciler(mgr, inCell, &endpoints{}, backend), opts.fenceReconciler(mgr, inCell, &endpoints{}, backend)
		if grants.handoverDeadline != 7*time.Second || grants.resync != 3*time.Second || grants.callTimeout != 5*time.Second ||
			fences.resync != 3*time.Second || fences.callTimeout != 5*time.Second {
			t.Errorf("in a cell %v: %+v and %+v", inCell, grants, fences)
		}
		for _, r := range []any{grants, fences} {
			v := reflect.ValueOf(r).Elem()
			for i := range v.NumField() {
				// Which side it is, and what a reconciler remembers itself.
				if name := v.Type().Field(i).Name; v.Field(i).IsZero() && name != "inCell" && name != "handovers" {
					t.Errorf("in a cell %v: %T has no %s", inCell, r, name)
				}
			}
			if v.FieldByName("inCell").Bool() != inCell {
				t.Errorf("%T is on the wrong side", r)
			}
		}
	}
}

// TestConnectsToACellAgain: each connection to a cell makes a new manager, and its cache
// gets the index that the reconcilers list by.
func TestConnectsToACellAgain(t *testing.T) {
	url := testenv.CellStub(t, "a", "uid-a")
	opts := Options{Pool: testPool, Provisioner: "p", Capacity: resource.MustParse("1Gi"), Config: &rest.Config{}, VolumeRuntime: fake.Serve(t, fake.NewVolumeRuntime().Register),
		ReachableFrom: &metav1.LabelSelector{MatchLabels: map[string]string{"a": "b"}},
		Cells:         providercell.New(providercell.Config{Wrap: func(_ string, cfg *rest.Config) { *cfg = rest.Config{Host: url} }})}
	if err := opts.complete(); err != nil {
		t.Fatal(err)
	}
	for _, connection := range []string{"first", "second"} {
		mgr, err := newCell(t.Context(), opts, providercell.Cell{Name: "a", UID: "uid-a"}, &endpoints{})
		if err != nil {
			t.Fatalf("the %s connection: %v", connection, err)
		}
		// A cache takes an index once.
		if err := mgr.GetFieldIndexer().IndexField(t.Context(), &runtimev1alpha1.VolumeAttachment{}, index.VolumeUID.Name, index.VolumeUID.Of); err == nil {
			t.Errorf("the %s connection: its cache had no index by the Volume", connection)
		}
	}
}
