// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package stale_test drives the lifecycle controller's Reconcile directly
// against a client whose Machines and instances can lag behind the
// apiserver, the way an informer cache does. No manager runs here, so
// nothing else reconciles behind the test's back.
package stale_test

import (
	"context"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var k8sClient client.Client

func TestStale(t *testing.T) {
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	SetDefaultEventuallyTimeout(15 * time.Second)
	RegisterFailHandler(Fail)
	RunSpecs(t, "lifecycle controller stale-cache suite")
}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	k8sClient, _ = testenv.Start(testenv.Scheme())
})

// staleClient reads through to the apiserver, except that:
//   - Machines frozen with Freeze read as that snapshot, even after they
//     changed on the server
//   - while HideInstances is on, no MachineInstance is found, as in a cache
//     that has not seen them yet
//
// Writes always go to the server.
type staleClient struct {
	client.Client

	mu            sync.Mutex
	frozen        map[client.ObjectKey]*computev1alpha1.Machine
	hideInstances bool
}

func newStaleClient(c client.Client) *staleClient {
	return &staleClient{Client: c, frozen: map[client.ObjectKey]*computev1alpha1.Machine{}}
}

// Freeze makes reads of m return this snapshot of it.
func (c *staleClient) Freeze(m *computev1alpha1.Machine) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.frozen[client.ObjectKeyFromObject(m)] = m.DeepCopy()
}

// HideInstances makes every MachineInstance read as absent.
func (c *staleClient) HideInstances() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hideInstances = true
}

// Thaw makes reads go to the apiserver again.
func (c *staleClient) Thaw() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.frozen = map[client.ObjectKey]*computev1alpha1.Machine{}
	c.hideInstances = false
}

func (c *staleClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	c.mu.Lock()
	hidden := c.hideInstances
	c.mu.Unlock()
	switch o := obj.(type) {
	case *computev1alpha1.Machine:
		c.mu.Lock()
		f, frozen := c.frozen[key]
		c.mu.Unlock()
		if frozen {
			f.DeepCopyInto(o)
			return nil
		}
	case *runtimev1alpha1.MachineInstance:
		if hidden {
			return apierrors.NewNotFound(runtimev1alpha1.SchemeGroupVersion.WithResource("machineinstances").GroupResource(), key.Name)
		}
	}
	return c.Client.Get(ctx, key, obj, opts...)
}
