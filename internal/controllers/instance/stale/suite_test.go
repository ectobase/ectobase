// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package stale_test drives the instance controller's Reconcile directly
// against readers that lag behind the apiserver, the way an informer cache
// does. No manager runs here, so nothing else reconciles behind the test's
// back.
package stale_test

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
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
	RunSpecs(t, "instance controller stale-cache suite")
}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	k8sClient, _ = testenv.Start(testenv.Scheme())
	testenv.CreateNetworkClass(context.Background(), k8sClient, "evpn", "evpn", networkingv1alpha1.HostFencingNotRequired)
})

// staleClient reads through to the apiserver, except that:
//   - objects frozen with Freeze read as that snapshot, even after they have
//     changed or been deleted on the server
//   - while HideVolumeAttachments is on, no VolumeAttachment is found or
//     listed, as in a cache that has not seen them yet
//
// Writes always go to the server.
type staleClient struct {
	client.Client

	mu        sync.Mutex
	frozen    map[frozenKey]client.Object
	hideGrant bool
}

type frozenKey struct {
	kind string
	key  client.ObjectKey
}

func keyOf(obj client.Object, key client.ObjectKey) frozenKey {
	return frozenKey{reflect.TypeOf(obj).String(), key}
}

func newStaleClient(c client.Client) *staleClient {
	return &staleClient{Client: c, frozen: map[frozenKey]client.Object{}}
}

// Freeze makes reads of obj return this snapshot of it.
func (c *staleClient) Freeze(obj client.Object) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.frozen[keyOf(obj, client.ObjectKeyFromObject(obj))] = obj.DeepCopyObject().(client.Object)
}

// HideVolumeAttachments makes every VolumeAttachment read as absent.
func (c *staleClient) HideVolumeAttachments() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hideGrant = true
}

func (c *staleClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	c.mu.Lock()
	f, frozen := c.frozen[keyOf(obj, key)]
	_, isGrant := obj.(*runtimev1alpha1.VolumeAttachment)
	hidden := isGrant && c.hideGrant
	c.mu.Unlock()
	switch {
	case frozen:
		reflect.ValueOf(obj).Elem().Set(reflect.ValueOf(f.DeepCopyObject()).Elem())
		return nil
	case hidden:
		return apierrors.NewNotFound(runtimev1alpha1.SchemeGroupVersion.WithResource("volumeattachments").GroupResource(), key.Name)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c *staleClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := c.Client.List(ctx, list, opts...); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := list.(*runtimev1alpha1.VolumeAttachmentList); ok && c.hideGrant {
		return meta.SetList(list, nil)
	}
	return nil
}
