// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package stale_test drives the scheduler's Reconcile directly against a
// reader that can lag behind the apiserver, the way an informer cache does.
// No manager runs here, so nothing else reconciles behind the test's back.
package stale_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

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
	RunSpecs(t, "scheduler stale-cache suite")
}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	k8sClient, _ = testenv.Start(testenv.Scheme())
})

// staleClient reads through to the apiserver, except for objects frozen with
// Freeze: Get and List return the frozen copy, even after the object has
// changed or been deleted on the server. Writes always go to the server.
type staleClient struct {
	client.Client

	mu     sync.Mutex
	frozen map[frozenKey]client.Object
}

type frozenKey struct {
	kind string
	key  client.ObjectKey
}

func kindOf(obj runtime.Object) string {
	switch obj.(type) {
	case *runtimev1alpha1.MachineInstance:
		return "MachineInstance"
	case *runtimev1alpha1.NetworkAttachment:
		return "NetworkAttachment"
	case *runtimev1alpha1.VolumeAttachment:
		return "VolumeAttachment"
	}
	return ""
}

func newStaleClient(c client.Client) *staleClient {
	return &staleClient{Client: c, frozen: map[frozenKey]client.Object{}}
}

// Freeze makes reads of obj return this snapshot of it.
func (c *staleClient) Freeze(obj client.Object) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.frozen[frozenKey{kindOf(obj), client.ObjectKeyFromObject(obj)}] = obj.DeepCopyObject().(client.Object)
}

// Thaw makes reads go to the apiserver again.
func (c *staleClient) Thaw() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.frozen = map[frozenKey]client.Object{}
}

func (c *staleClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	c.mu.Lock()
	f, ok := c.frozen[frozenKey{kindOf(obj), key}]
	c.mu.Unlock()
	if !ok {
		return c.Client.Get(ctx, key, obj, opts...)
	}
	switch o := obj.(type) {
	case *runtimev1alpha1.MachineInstance:
		f.(*runtimev1alpha1.MachineInstance).DeepCopyInto(o)
	case *runtimev1alpha1.NetworkAttachment:
		f.(*runtimev1alpha1.NetworkAttachment).DeepCopyInto(o)
	case *runtimev1alpha1.VolumeAttachment:
		f.(*runtimev1alpha1.VolumeAttachment).DeepCopyInto(o)
	}
	return nil
}

func (c *staleClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := c.Client.List(ctx, list, opts...); err != nil {
		return err
	}
	instances, ok := list.(*runtimev1alpha1.MachineInstanceList)
	if !ok {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	seen := map[client.ObjectKey]bool{}
	for i := range instances.Items {
		k := client.ObjectKeyFromObject(&instances.Items[i])
		if f, ok := c.frozen[frozenKey{"MachineInstance", k}]; ok {
			f.(*runtimev1alpha1.MachineInstance).DeepCopyInto(&instances.Items[i])
			seen[k] = true
		}
	}
	// A frozen instance deleted on the server is still listed, as in a lagging cache.
	for fk, f := range c.frozen {
		if fk.kind == "MachineInstance" && !seen[fk.key] {
			instances.Items = append(instances.Items, *f.(*runtimev1alpha1.MachineInstance).DeepCopy())
		}
	}
	return nil
}
