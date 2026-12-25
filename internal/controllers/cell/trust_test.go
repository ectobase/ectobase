// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell

import (
	"context"
	"encoding/pem"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellpki"
	"github.com/ectobase/ectobase/internal/trust"
)

// trustCentral is a central with a clock, and one Reconciler.
type trustCentral struct {
	*testing.T
	client.Client
	r   *Reconciler
	now time.Time
	// numbers are those the bundle had, in order; the tests count them.
	numbers []int64
}

func newTrustCentral(t *testing.T, providerCAs ...string) *trustCentral {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, computev1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&computev1alpha1.ComputeCell{}).Build()
	tc := &trustCentral{T: t, Client: c, now: time.Now(), numbers: []int64{0}}
	tc.r = &Reconciler{Client: c, APIReader: c, ProviderCAs: providerCAs, Now: func() time.Time { return tc.now }}
	return tc
}

func (c *trustCentral) ca(name string) []byte {
	c.Helper()
	ca, err := cellpki.NewCA(name, time.Hour)
	if err != nil {
		c.Fatal(err)
	}
	return ca.PEM
}

// cell sets the cell name: its CAs, whether it is connected, and which of the
// bundle's numbers it confirmed.
func (c *trustCentral) cell(name string, cas []byte, connected bool, nth int) {
	c.Helper()
	confirmed := c.numbers[nth]
	cc := &computev1alpha1.ComputeCell{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: name}, cc); err != nil {
		cc = &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name)}}
		if err := c.Create(context.Background(), cc); err != nil {
			c.Fatal(err)
		}
	}
	cc.Status = computev1alpha1.ComputeCellStatus{TrustConfirmed: confirmed}
	if cas != nil {
		cc.Status.Endpoint = &computev1alpha1.CellEndpoint{Server: "https://192.0.2.1", CABundle: cas}
	}
	status := metav1.ConditionFalse
	if connected {
		status = metav1.ConditionTrue
	}
	cc.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionConnected, Status: status, Reason: "Test"}}
	if err := c.Client.Status().Update(context.Background(), cc); err != nil {
		c.Fatal(err)
	}
}

func (c *trustCentral) providerSecret(name string, crt []byte) {
	c.Helper()
	s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.ProviderNamespace, Name: ProviderCASecret(name)}, Data: map[string][]byte{"tls.crt": crt}}
	if err := c.Create(context.Background(), s); err != nil {
		c.Fatal(err)
	}
}

// want updates the bundle and checks which of its numbers it has now, and what
// is stored.
func (c *trustCentral) want(number, everywhere int, since map[string]int) {
	c.Helper()
	if err := c.r.updateTrust(context.Background()); err != nil {
		c.Fatal(err)
	}
	cm, b, err := readTrust(context.Background(), c)
	if err != nil {
		c.Fatal(err)
	}
	if cm == nil && number == 0 {
		return
	}
	switch last := c.numbers[len(c.numbers)-1]; {
	case b.Number < last:
		c.Fatalf("the number fell from %d to %d", last, b.Number)
	case b.Number > last:
		c.numbers = append(c.numbers, b.Number)
	}
	nth := func(n int64) int { return slices.Index(c.numbers, n) }
	if nth(b.Number) != number || nth(b.Everywhere) != everywhere {
		c.Errorf("number %d, everywhere %d; want %d and %d", nth(b.Number), nth(b.Everywhere), number, everywhere)
	}
	for owner, want := range since {
		if got := nth(b.Since(owner)); got != want {
			c.Errorf("%s since %d, want %d", owner, got, want)
		}
	}
}

func TestUpdateTrust(t *testing.T) {
	c := newTrustCentral(t, "a", "b")
	providerA, providerB := trust.ProviderOwner("a"), trust.ProviderOwner("b")
	x, y := trust.CellOwner("x", "uid-x"), trust.CellOwner("y", "uid-y")

	c.cell("x", nil, true, 0)
	c.want(0, 0, nil) // no CA: no ConfigMap, never an empty one

	c.providerSecret("a", c.ca("a"))
	c.want(0, 0, nil) // read again in a minute
	c.now = c.now.Add(trustPoll)
	c.want(1, 0, map[string]int{providerA: 1})
	c.want(1, 0, nil)

	ofX, ofY := c.ca("x"), c.ca("y")
	c.cell("x", ofX, true, 1)
	c.want(2, 1, map[string]int{providerA: 1, x: 2})
	c.cell("x", ofX, true, 2)
	c.want(2, 2, nil)
	c.cell("y", ofY, true, 0)
	c.want(3, 2, map[string]int{y: 3})

	// A Secret that is gone, or no good any more, drops no CA.
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.ProviderNamespace, Name: ProviderCASecret("a")}}
	if err := c.Delete(context.Background(), secret); err != nil {
		t.Fatal(err)
	}
	c.now = c.now.Add(trustPoll)
	c.want(3, 2, map[string]int{providerA: 1})
	c.providerSecret("b", c.ca("b"))
	c.now = c.now.Add(trustPoll)
	c.want(4, 2, map[string]int{providerA: 1, providerB: 4})
	// Off the list it goes.
	c.r.ProviderCAs = []string{"b"}
	c.want(5, 2, map[string]int{providerA: 0, providerB: 4})

	// Nobody trusts a revoked cell, or waits for it.
	c.cell("x", ofX, true, 2)
	c.cell("y", ofY, true, 5)
	c.want(5, 2, nil)
	cc := &computev1alpha1.ComputeCell{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "x"}, cc); err != nil {
		t.Fatal(err)
	}
	cc.Spec.Revoked = true
	if err := c.Update(context.Background(), cc); err != nil {
		t.Fatal(err)
	}
	c.want(6, 5, map[string]int{x: 0, y: 3})
	// Retired is that only once the cell is empty.
	cc.Spec.Revoked, cc.Spec.Lifecycle = false, computev1alpha1.CellRetired
	if err := c.Update(context.Background(), cc); err != nil {
		t.Fatal(err)
	}
	c.want(7, 5, map[string]int{x: 7})
	cc.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionRetired, Status: metav1.ConditionTrue, Reason: "Test"}}
	if err := c.Client.Status().Update(context.Background(), cc); err != nil {
		t.Fatal(err)
	}
	c.want(8, 5, map[string]int{x: 0, y: 3})

	// The ConfigMap is gone, or somebody wrote into it.
	c.now = c.now.Add(trustPoll)
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: trustKey.Namespace, Name: trustKey.Name}}
	if err := c.Delete(context.Background(), cm); err != nil {
		t.Fatal(err)
	}
	c.want(9, 5, map[string]int{y: 9, providerB: 9})
	if err := c.Get(context.Background(), trustKey, cm); err != nil {
		t.Fatal(err)
	}
	cm.Data[trust.KeyNumber] = "many"
	if err := c.Update(context.Background(), cm); err != nil {
		t.Fatal(err)
	}
	c.cell("y", ofY, true, 9)
	c.want(10, 9, map[string]int{y: 10})
}

// Only the certificate of a provider CA's Secret is read: another PKI need not
// put its key there.
func TestProviderCAWithoutAKey(t *testing.T) {
	c := newTrustCentral(t, "a")
	crt := c.ca("a")
	c.providerSecret("a", crt)
	c.want(1, 0, map[string]int{trust.ProviderOwner("a"): 1})
	_, b, err := readTrust(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	if block, _ := pem.Decode(crt); string(block.Bytes) != string(b.CAs[0].Cert.Raw) {
		t.Error("the bundle has another certificate")
	}
}

// Trusted by the bundle alone: what each cell waits for, and for whom.
func TestTrusted(t *testing.T) {
	c := newTrustCentral(t)
	ctx := context.Background()
	is := func(name string, status metav1.ConditionStatus, message string) {
		t.Helper()
		cells := &computev1alpha1.ComputeCellList{}
		if err := c.List(ctx, cells); err != nil {
			t.Fatal(err)
		}
		_, bundle, err := readTrust(ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		for i := range cells.Items {
			if cells.Items[i].Name != name {
				continue
			}
			got := Trusted(&cells.Items[i], bundle, cells.Items)
			for n, number := range c.numbers[1:] {
				got.Message = strings.ReplaceAll(got.Message, strconv.FormatInt(number, 10), "#"+strconv.Itoa(n+1))
			}
			if got.Status != status || got.Message != message {
				t.Errorf("%s: %s, %q; want %s, %q", name, got.Status, got.Message, status, message)
			}
		}
	}
	const yes = "every connected cell has the CA of this one, and it has theirs"
	ofX, ofY, ofZ := c.ca("x"), c.ca("y"), c.ca("z")

	c.cell("x", nil, true, 0)
	is("x", metav1.ConditionFalse, "x has published no CA")
	c.cell("x", ofX, true, 0)
	is("x", metav1.ConditionFalse, "the CA of x is not in central's trust bundle")
	c.want(1, 0, nil)
	is("x", metav1.ConditionFalse, "waiting for x to confirm trust bundle #1")
	c.cell("x", ofX, true, 1)
	is("x", metav1.ConditionFalse, "waiting for the connected cells to confirm trust bundle #1")
	c.want(1, 1, nil)
	is("x", metav1.ConditionTrue, yes)

	// A new cell is ready once the others have its CA; they stay ready.
	c.cell("y", ofY, true, 0)
	c.want(2, 1, nil)
	is("x", metav1.ConditionTrue, yes)
	is("y", metav1.ConditionFalse, "waiting for y to confirm trust bundle #2")
	c.cell("y", ofY, true, 2)
	is("y", metav1.ConditionFalse, "waiting for x to confirm trust bundle #2")
	c.want(2, 1, nil)
	c.cell("x", ofX, true, 2)
	c.want(2, 2, nil)
	is("y", metav1.ConditionTrue, yes)

	// x is away while z comes: it holds up nobody, and has to catch up.
	c.cell("x", ofX, false, 2)
	c.cell("z", ofZ, true, 0)
	c.want(3, 2, nil)
	c.cell("y", ofY, true, 3)
	c.cell("z", ofZ, true, 3)
	c.want(3, 3, nil)
	is("z", metav1.ConditionTrue, yes)
	is("x", metav1.ConditionFalse, "waiting for x to confirm trust bundle #3")
}

// staleTrust is a cache that shows the bundle as it was.
type staleTrust struct {
	client.Client
	was *corev1.ConfigMap
}

func (s staleTrust) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if cm, ok := obj.(*corev1.ConfigMap); ok && key == trustKey {
		s.was.DeepCopyInto(cm)
		return nil
	}
	return s.Client.Get(ctx, key, obj, opts...)
}

// A cell that comes back is not taken for connected and trusted by a cache that
// has not seen how far the others went on without it.
func TestTrustedReadsPastTheCache(t *testing.T) {
	c := newTrustCentral(t)
	ctx := context.Background()
	ofX, ofY := c.ca("x"), c.ca("y")
	c.cell("x", ofX, true, 0)
	c.cell("y", ofY, true, 0)
	c.want(1, 0, nil)
	c.cell("x", ofX, true, 1)
	c.cell("y", ofY, true, 1)
	c.want(1, 1, nil)
	was := &corev1.ConfigMap{}
	if err := c.Get(ctx, trustKey, was); err != nil {
		t.Fatal(err)
	}
	c.cell("y", ofY, false, 1)
	c.cell("z", c.ca("z"), true, 0)
	c.want(2, 1, nil)
	c.cell("x", ofX, true, 2)
	c.want(2, 2, nil)

	c.r.Client = staleTrust{Client: c.Client, was: was}
	y := &computev1alpha1.ComputeCell{}
	if err := c.Get(ctx, types.NamespacedName{Name: "y"}, y); err != nil {
		t.Fatal(err)
	}
	got, err := c.r.trusted(ctx, y, metav1.Condition{Type: computev1alpha1.ConditionConnected, Status: metav1.ConditionTrue})
	if err != nil || got.Status != metav1.ConditionFalse {
		t.Errorf("a cell that comes back behind the others is %+v (%v)", got, err)
	}
}
