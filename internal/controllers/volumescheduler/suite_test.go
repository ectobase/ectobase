// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumescheduler_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var (
	k8sClient client.Client
	cfg       *rest.Config
	// provider acts as testenv.TestProvider, the provider identity the
	// specs' pools register: it reports their status (design §4.26).
	provider    client.Client
	providerRef *storagev1alpha1.ProviderIdentityReference
)

func TestVolumeScheduler(t *testing.T) {
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	SetDefaultEventuallyTimeout(15 * time.Second)
	RegisterFailHandler(Fail)
	RunSpecs(t, "volume scheduler suite")
}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	k8sClient, cfg = testenv.Start(testenv.Scheme())
	providerCfg, uid := testenv.ProviderIdentity(context.Background(), cfg, testenv.TestProvider)
	provider = testenv.ProviderClient(providerCfg, testenv.Scheme())
	providerRef = &storagev1alpha1.ProviderIdentityReference{Name: testenv.TestProvider, UID: uid}
})

// staleClient reads through to the apiserver, except for Volumes frozen with
// Freeze: Get and List return the frozen copy, even after the Volume has
// changed or been deleted on the server. Writes always go to the server; it
// counts the applies to Volumes and to their status.
type staleClient struct {
	client.Client

	mu            sync.Mutex
	frozen        map[client.ObjectKey]*storagev1alpha1.Volume
	applies       int
	statusApplies int
}

func newStaleClient(c client.Client) *staleClient {
	return &staleClient{Client: c, frozen: map[client.ObjectKey]*storagev1alpha1.Volume{}}
}

// Freeze makes reads of vol return this snapshot of it.
func (c *staleClient) Freeze(vol *storagev1alpha1.Volume) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.frozen[client.ObjectKeyFromObject(vol)] = vol.DeepCopy()
}

// Thaw makes reads go to the apiserver again.
func (c *staleClient) Thaw() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.frozen = map[client.ObjectKey]*storagev1alpha1.Volume{}
}

// Writes returns how many applies to Volumes, and to their status, were
// attempted since the last call, successful or not.
func (c *staleClient) Writes() (applies, statusApplies int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	applies, statusApplies = c.applies, c.statusApplies
	c.applies, c.statusApplies = 0, 0
	return applies, statusApplies
}

func (c *staleClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if vol, ok := obj.(*storagev1alpha1.Volume); ok {
		c.mu.Lock()
		f, frozen := c.frozen[key]
		c.mu.Unlock()
		if frozen {
			f.DeepCopyInto(vol)
			return nil
		}
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c *staleClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := c.Client.List(ctx, list, opts...); err != nil {
		return err
	}
	vols, ok := list.(*storagev1alpha1.VolumeList)
	if !ok {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	seen := map[client.ObjectKey]bool{}
	for i := range vols.Items {
		k := client.ObjectKeyFromObject(&vols.Items[i])
		if f, ok := c.frozen[k]; ok {
			f.DeepCopyInto(&vols.Items[i])
			seen[k] = true
		}
	}
	// A frozen Volume deleted on the server is still listed, as in a lagging cache.
	for k, f := range c.frozen {
		if !seen[k] {
			vols.Items = append(vols.Items, *f.DeepCopy())
		}
	}
	return nil
}

func (c *staleClient) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	c.mu.Lock()
	c.applies++
	c.mu.Unlock()
	return c.Client.Apply(ctx, obj, opts...)
}

func (c *staleClient) Status() client.SubResourceWriter {
	return &countingStatus{SubResourceWriter: c.Client.Status(), c: c}
}

type countingStatus struct {
	client.SubResourceWriter
	c *staleClient
}

func (s *countingStatus) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
	s.c.mu.Lock()
	s.c.statusApplies++
	s.c.mu.Unlock()
	return s.SubResourceWriter.Apply(ctx, obj, opts...)
}
