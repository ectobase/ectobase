// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellpki"
	"github.com/ectobase/ectobase/internal/trust"
)

func TestTrustCopy(t *testing.T) {
	ctx := context.Background()
	central := crfake.NewClientBuilder().Build()
	local := fake.NewClientset().CoreV1().ConfigMaps("cell")
	c := &TrustCopy{Central: central, Local: local}

	bundle := func(number int64, names ...string) map[string]string {
		t.Helper()
		var cas []trust.CA
		for _, name := range names {
			ca, err := cellpki.NewCA(name, time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			block, _ := pem.Decode(ca.PEM)
			cert, err := x509.ParseCertificate(block.Bytes)
			if err != nil {
				t.Fatal(err)
			}
			cas = append(cas, trust.CA{Owner: trust.CellOwner(name, "uid"), Cert: cert})
		}
		data, err := trust.Bundle{}.Next(cas, nil, time.Unix(number, 0)).Data()
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	set := func(data map[string]string) {
		t.Helper()
		cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: computev1alpha1.CellNamespace, Name: trust.CentralConfigMap}}
		if err := central.Delete(ctx, cm.DeepCopy()); client.IgnoreNotFound(err) != nil {
			t.Fatal(err)
		}
		if data == nil {
			return
		}
		cm.Data = data
		if err := central.Create(ctx, cm); err != nil {
			t.Fatal(err)
		}
	}
	// has checks what the cell has after a copy that fails with want ("": it
	// does not).
	has := func(want map[string]string, number int64, fails string) {
		t.Helper()
		b, err := c.copy(ctx)
		if fails == "" && err != nil || fails != "" && (err == nil || !strings.Contains(err.Error(), fails)) {
			t.Errorf("%v, want %q", err, fails)
		}
		if b.Number != number {
			t.Errorf("the bundle's number is %d, want %d", b.Number, number)
		}
		cm, err := local.Get(ctx, trust.CellConfigMap, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if !maps.Equal(cm.Data, want) {
			t.Errorf("the cell has %v, want %v", cm.Data, want)
		}
	}

	first := bundle(100, "a")
	set(first)
	if _, err := c.copy(ctx); err == nil || !strings.Contains(err.Error(), "which the chart makes") {
		t.Errorf("%v without the chart's ConfigMap", err)
	}
	if _, err := local.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: trust.CellConfigMap}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	set(nil)
	has(nil, 0, "not found")
	set(first)
	has(first, 100, "")
	has(first, 100, "")
	second := bundle(200, "a", "b")
	set(second)
	has(second, 200, "")

	// Nothing takes a good bundle away.
	set(nil)
	has(second, 0, "not found")
	set(map[string]string{})
	has(second, 0, "is no number")
	set(map[string]string{trust.KeyNumber: "300", trust.KeyEverywhere: "0", trust.KeyCAs: "[]"})
	has(second, 0, "no CA")
	set(first)
	has(second, 200, "the cell has 200 already")

	// Everywhere alone changes too.
	risen := maps.Clone(second)
	risen[trust.KeyEverywhere] = "200"
	set(risen)
	has(risen, 200, "")

	// One that somebody spoilt in the cell is written again.
	if _, err := local.Update(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: trust.CellConfigMap}, Data: map[string]string{trust.KeyNumber: "999"}}, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	has(risen, 200, "")
}

func TestTrustReport(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, computev1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	central := crfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&computev1alpha1.ComputeCell{}).
		WithObjects(&computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "a"}}).Build()
	caFile := filepath.Join(t.TempDir(), "ca.crt")
	write := func(names ...string) []byte {
		t.Helper()
		var bundle []byte
		for _, name := range names {
			ca, err := cellpki.NewCA(name, time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			bundle = append(bundle, ca.PEM...)
		}
		if err := os.WriteFile(caFile, append([]byte("# the cell's\n"), bundle...), 0o600); err != nil {
			t.Fatal(err)
		}
		return bundle
	}
	cfg := &rest.Config{Host: "https://Cell-A.example:6443/", TLSClientConfig: rest.TLSClientConfig{CAFile: caFile}}
	confirms, asked := int64(0), 0
	var fails error
	c := &TrustCopy{Central: central, CellName: "a", Cell: cfg, Confirm: func(_ context.Context, n int64) (int64, error) {
		asked++
		return min(n, confirms), fails
	}}
	// reports checks what central has after a report that fails with want ("":
	// it does not).
	reports := func(number int64, server string, ca []byte, confirmed int64, want string) {
		t.Helper()
		err := c.report(ctx, number)
		if want == "" && err != nil || want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
			t.Errorf("%v, want %q", err, want)
		}
		cc := &computev1alpha1.ComputeCell{}
		if err := central.Get(ctx, client.ObjectKey{Name: "a"}, cc); err != nil {
			t.Fatal(err)
		}
		if e := cc.Status.Endpoint; e == nil || e.Server != server || !bytes.Equal(e.CABundle, ca) {
			t.Errorf("central has the endpoint %+v, want %s", e, server)
		}
		if cc.Status.TrustConfirmed != confirmed {
			t.Errorf("central has %d confirmed, want %d", cc.Status.TrustConfirmed, confirmed)
		}
	}
	const server = "https://cell-a.example:6443"
	first := write("a")
	reports(0, server, first, 0, "")
	if asked != 0 {
		t.Error("asked without a bundle")
	}
	reports(5, server, first, 0, "")
	confirms = 5
	reports(5, server, first, 5, "")
	n := asked
	reports(5, server, first, 5, "")
	if asked != n {
		t.Error("asked though central knows")
	}
	confirms = 3
	reports(9, server, first, 5, "") // never back

	// The cell changes its CA: the file is read again, and what fails beside it
	// holds nothing up.
	fails = errors.New("no hosts")
	both := write("a", "b")
	reports(9, server, both, 5, "no hosts")
	fails, confirms = nil, 9
	if err := os.WriteFile(caFile, []byte("nothing"), 0o600); err != nil {
		t.Fatal(err)
	}
	reports(9, server, both, 9, "holds no certificate")
	write("b")
	cfg.Host = "https://cell-a.example:6443/v1"
	reports(9, server, both, 9, "is not https://<host>:<port>")
}
