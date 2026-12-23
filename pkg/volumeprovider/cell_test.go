// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"k8s.io/client-go/rest"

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
	_, err := newCell(t.Context(), Options{}, providercell.Cell{Name: "a", UID: "uid-a", Config: &rest.Config{Host: api.URL}}, &endpoints{})
	if err == nil || !strings.Contains(err.Error(), "wrong configuration of cell a") {
		t.Errorf("the API of another cell: %v", err)
	}
	if want := []string{"GET /apis/runtime.ectobase.dev/v1alpha1/cellidentities/local"}; !slices.Equal(asked, want) {
		t.Errorf("requests %v, want %v", asked, want)
	}
}
