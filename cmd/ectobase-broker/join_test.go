// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/celljoin"
	"github.com/ectobase/ectobase/internal/testenv"
)

// TestAwaitJoin: a broker that starts before its cell joined is alive and not ready, and
// goes on once the Secret is there.
func TestAwaitJoin(t *testing.T) {
	gomega.RegisterTestingT(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	secrets, probes := &testenv.CellSecrets{}, testenv.ProbeAddress()
	loaded := make(chan error, 1)
	go func() {
		_, err := awaitJoin(ctx, celljoin.Options{Secrets: secrets, Cell: "cell-a"}, probes)
		loaded <- err
	}()
	for path, want := range map[string]int{"/healthz": http.StatusOK, "/readyz": http.StatusServiceUnavailable} {
		for {
			resp, err := http.Get("http://" + probes + path)
			if err == nil {
				_ = resp.Body.Close()
				if resp.StatusCode != want {
					t.Errorf("%s: %d, want %d", path, resp.StatusCode, want)
				}
				break
			}
			if ctx.Err() != nil {
				t.Fatal(err)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	apply := func(cell string) {
		cc := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: cell, UID: "u1"}}
		secrets.Apply(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: celljoin.SecretName}, Data: map[string][]byte{
			celljoin.KeyServer: []byte("https://central:6443"), celljoin.KeyCA: testenv.NewCA("central").PEM,
			celljoin.KeyUser: []byte(computev1alpha1.CellUserName(cc)), celljoin.KeyToken: []byte("abcdef.0123456789abcdef")}})
	}
	apply("cell-b")
	select {
	case err := <-loaded:
		t.Fatalf("took the join of another cell: %v", err)
	case <-time.After(joinPoll + 500*time.Millisecond):
	}
	apply("cell-a")
	if err := <-loaded; err != nil {
		t.Fatal(err)
	}
}
