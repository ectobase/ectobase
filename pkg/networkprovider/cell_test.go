// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"k8s.io/client-go/rest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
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
	_, err := newCell(t.Context(), Options{Cells: cells}, providercell.Cell{Name: "a", UID: "uid-a"}, &endpoint{})
	if err == nil || !strings.Contains(err.Error(), "which cell a (UID uid-a) publishes") {
		t.Errorf("the API of another cell: %v", err)
	}
	if want := []string{"GET /apis/runtime.ectobase.dev/v1alpha1/cellidentities/local"}; !slices.Equal(asked, want) {
		t.Errorf("requests %v, want %v", asked, want)
	}
}

// TestConnectsToACellAgain: each connection to a cell makes a new manager, and its cache
// gets the index that the reconciler lists by.
func TestConnectsToACellAgain(t *testing.T) {
	url := testenv.CellStub(t, "a", "uid-a")
	opts := Options{Plugin: "p", Hooks: noHooks{}, Config: &rest.Config{}, NetworkRuntime: fake.Serve(t, fake.NewNetworkRuntime().Register),
		Cells: providercell.New(providercell.Config{Wrap: func(_ string, cfg *rest.Config) { *cfg = rest.Config{Host: url} }})}
	if err := opts.complete(); err != nil {
		t.Fatal(err)
	}
	for _, connection := range []string{"first", "second"} {
		mgr, err := newCell(t.Context(), opts, providercell.Cell{Name: "a", UID: "uid-a"}, &endpoint{})
		if err != nil {
			t.Fatalf("the %s connection: %v", connection, err)
		}
		// A cache takes an index once.
		if err := mgr.GetFieldIndexer().IndexField(t.Context(), &runtimev1alpha1.NetworkAttachment{}, byBase.Name, byBase.Of); err == nil {
			t.Errorf("the %s connection: its cache had no index by the assignment's grant", connection)
		}
	}
}
