// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellconn_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/pkg/providercell"
)

func cellAt(cfg *rest.Config) providercell.Cell {
	return providercell.Cell{Name: "a", UID: "uid-a", Config: cfg, HostRanges: []netip.Prefix{netip.MustParsePrefix("10.1.0.0/24")}}
}

// misconfigured is the metric of cell a.
func misconfigured(t *testing.T) float64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() == "ectobase_provider_cell_misconfigured" {
			return f.GetMetric()[0].GetGauge().GetValue()
		}
	}
	return -1
}

// TestConnect: only the API of the configured cell is one to connect to.
func TestConnect(t *testing.T) {
	answer, writes := http.StatusNotFound, atomic.Int32{}
	id := &runtimev1alpha1.CellIdentity{TypeMeta: metav1.TypeMeta{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "CellIdentity"},
		ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellIdentityName}}
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writes.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(answer)
		if answer == http.StatusOK {
			_ = json.NewEncoder(w).Encode(id)
			return
		}
		_ = json.NewEncoder(w).Encode(metav1.Status{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"}, Status: metav1.StatusFailure, Code: int32(answer), Reason: metav1.StatusReasonNotFound})
	}))
	defer api.Close()
	connect := func() error {
		_, err := cellconn.Connect(t.Context(), cellAt(&rest.Config{Host: api.URL}))
		return err
	}

	if err := connect(); err == nil || !strings.Contains(err.Error(), "no identity yet") {
		t.Errorf("a cell without an identity: %v", err)
	}
	answer = http.StatusOK
	id.Spec.ComputeCellRef = runtimev1alpha1.CellObjectReference{Name: "a", UID: "uid-b"} // re-created under its name
	if err := connect(); err == nil || !strings.Contains(err.Error(), "wrong configuration of cell a") || !strings.Contains(err.Error(), "uid-b") {
		t.Errorf("another cell's API: %v", err)
	}
	if got := misconfigured(t); got != 1 {
		t.Errorf("the metric is %v for a wrong configuration", got)
	}
	id.Spec.ComputeCellRef.UID = "uid-a"
	if err := connect(); err != nil {
		t.Errorf("the cell's own API: %v", err)
	}
	if got := misconfigured(t); got != 0 {
		t.Errorf("the metric is %v for the right configuration", got)
	}
	if n := writes.Load(); n != 0 {
		t.Errorf("%d writes", n)
	}
}
