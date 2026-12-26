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

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/index"
	"github.com/ectobase/ectobase/internal/index/indextest"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// k8sClient is the operator; provider acts as network plugin evpn's
// registered provider identity, which enforces its Fence entries. unlimited is
// the operator too, without a limit on its request rate (nor has provider one),
// for the specs that run many ends of an epoch.
var k8sClient, provider, unlimited client.Client

func TestStale(t *testing.T) {
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	SetDefaultEventuallyTimeout(15 * time.Second)
	RegisterFailHandler(Fail)
	RunSpecs(t, "lifecycle controller stale-cache suite")
}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	var cfg *rest.Config
	k8sClient, cfg = testenv.Start(testenv.Scheme())
	fast := rest.CopyConfig(cfg)
	fast.QPS = -1
	var err error
	unlimited, err = client.New(fast, client.Options{Scheme: testenv.Scheme()})
	Expect(err).NotTo(HaveOccurred())
	providerCfg := rest.CopyConfig(testenv.RegisterNetworkPlugin(context.Background(), k8sClient, cfg, "evpn", testenv.TestProvider))
	providerCfg.QPS = -1
	provider = testenv.ProviderClient(providerCfg, testenv.Scheme())
	testenv.RegisterVolumePool(context.Background(), k8sClient, cfg, "vpool-crash", testenv.TestProvider)
	testenv.CreateNetworkClass(context.Background(), k8sClient, "evpn", "evpn", networkingv1alpha1.HostFencingNotRequired)
	delegating(context.Background())
})

// delegating has both providers say that they are Ready and support delegation, and hold
// their Leases for longer than the suite runs. What a provider does with a grant or a Fence
// is up to world.
func delegating(ctx context.Context) {
	GinkgoHelper()
	ready := metav1.Condition{Status: metav1.ConditionTrue, Reason: "Ready"}
	Eventually(func(g Gomega) {
		p := &storagev1alpha1.VolumePool{}
		g.Expect(provider.Get(ctx, client.ObjectKey{Name: "vpool-crash"}, p)).To(Succeed())
		ready.Type = storagev1alpha1.ConditionReady
		meta.SetStatusCondition(&p.Status.Conditions, ready)
		g.Expect(provider.Status().Update(ctx, p)).To(Succeed())
	}).Should(Succeed())
	Eventually(func(g Gomega) {
		p := &networkingv1alpha1.NetworkPlugin{}
		g.Expect(provider.Get(ctx, client.ObjectKey{Name: "evpn"}, p)).To(Succeed())
		ready.Type = networkingv1alpha1.ConditionNetworkPluginReady
		meta.SetStatusCondition(&p.Status.Conditions, ready)
		g.Expect(provider.Status().Update(ctx, p)).To(Succeed())
	}).Should(Succeed())
	for _, name := range []string{runtimev1alpha1.VolumeProviderLeaseName("vpool-crash"), runtimev1alpha1.ProviderLeaseName("evpn")} {
		Expect(unlimited.Create(ctx, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultProviderLeaseNamespace, Name: name},
			Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To("test"), LeaseDurationSeconds: ptr.To(int32(24 * 3600)), RenewTime: ptr.To(metav1.NowMicro())}})).To(Succeed())
	}
}

// staleClient reads through to the apiserver, except that:
//   - Machines frozen with Freeze read as that snapshot, even after they
//     changed on the server
//   - Fences frozen with FreezeFence read and list as that snapshot, even
//     after they changed on the server or were replaced under their name
//   - MachineInstances frozen with FreezeInstance read as that snapshot,
//     even after they changed on the server
//   - while HideInstances is on, no MachineInstance is found, as in a cache
//     that has not seen them yet
//   - while HideFences is on, no Fence is found or listed, as in a cache
//     that has not seen them yet
//   - while HideGrants is on, lists of NetworkAttachments and
//     VolumeAttachments come back empty, as from a cache that has not seen
//     them yet
//
// Writes always go to the server.
type staleClient struct {
	client.Client

	mu            sync.Mutex
	frozen        map[client.ObjectKey]*computev1alpha1.Machine
	frozenFences  map[client.ObjectKey]*runtimev1alpha1.Fence
	frozenInsts   map[client.ObjectKey]*runtimev1alpha1.MachineInstance
	hideInstances bool
	hideGrants    bool
	hideFences    bool
}

func newStaleClient(c client.Client) *staleClient {
	return &staleClient{
		Client:       c,
		frozen:       map[client.ObjectKey]*computev1alpha1.Machine{},
		frozenFences: map[client.ObjectKey]*runtimev1alpha1.Fence{},
		frozenInsts:  map[client.ObjectKey]*runtimev1alpha1.MachineInstance{},
	}
}

// FreezeFence makes reads of f return this snapshot of it.
func (c *staleClient) FreezeFence(f *runtimev1alpha1.Fence) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.frozenFences[client.ObjectKeyFromObject(f)] = f.DeepCopy()
}

// HideGrants makes every list of grants come back empty.
func (c *staleClient) HideGrants() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hideGrants = true
}

// Freeze makes reads of m return this snapshot of it.
func (c *staleClient) Freeze(m *computev1alpha1.Machine) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.frozen[client.ObjectKeyFromObject(m)] = m.DeepCopy()
}

// FreezeInstance makes reads of inst return this snapshot of it.
func (c *staleClient) FreezeInstance(inst *runtimev1alpha1.MachineInstance) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.frozenInsts[client.ObjectKeyFromObject(inst)] = inst.DeepCopy()
}

// HideFences makes every Fence read and list as absent.
func (c *staleClient) HideFences() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hideFences = true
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
	c.frozenFences = map[client.ObjectKey]*runtimev1alpha1.Fence{}
	c.frozenInsts = map[client.ObjectKey]*runtimev1alpha1.MachineInstance{}
	c.hideInstances = false
	c.hideGrants = false
	c.hideFences = false
}

func (c *staleClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	c.mu.Lock()
	hidden, fencesHidden := c.hideInstances, c.hideFences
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
	case *runtimev1alpha1.Fence:
		if fencesHidden {
			return apierrors.NewNotFound(runtimev1alpha1.SchemeGroupVersion.WithResource("fences").GroupResource(), key.Name)
		}
		c.mu.Lock()
		f, frozen := c.frozenFences[key]
		c.mu.Unlock()
		if frozen {
			f.DeepCopyInto(o)
			return nil
		}
	case *runtimev1alpha1.MachineInstance:
		if hidden {
			return apierrors.NewNotFound(runtimev1alpha1.SchemeGroupVersion.WithResource("machineinstances").GroupResource(), key.Name)
		}
		c.mu.Lock()
		f, frozen := c.frozenInsts[key]
		c.mu.Unlock()
		if frozen {
			f.DeepCopyInto(o)
			return nil
		}
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c *staleClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	c.mu.Lock()
	hidden, fencesHidden := c.hideGrants, c.hideFences
	c.mu.Unlock()
	switch list.(type) {
	case *runtimev1alpha1.NetworkAttachmentList, *runtimev1alpha1.VolumeAttachmentList:
		if hidden {
			return nil
		}
	case *runtimev1alpha1.FenceList:
		if fencesHidden {
			return nil
		}
	}
	if err := c.Client.List(ctx, list, opts...); err != nil {
		return err
	}
	if fences, ok := list.(*runtimev1alpha1.FenceList); ok {
		c.freezeListed(fences, opts)
	}
	return nil
}

// freezeListed shows the frozen Fences in fences as their snapshots: in
// place of the Fence of the name, or added when the selection matches one.
func (c *staleClient) freezeListed(fences *runtimev1alpha1.FenceList, opts []client.ListOption) {
	c.mu.Lock()
	defer c.mu.Unlock()
	listed := map[client.ObjectKey]bool{}
	for i := range fences.Items {
		key := client.ObjectKeyFromObject(&fences.Items[i])
		if f, frozen := c.frozenFences[key]; frozen {
			fences.Items[i] = *f.DeepCopy()
			listed[key] = true
		}
	}
	o := (&client.ListOptions{}).ApplyOptions(opts)
	for key, f := range c.frozenFences {
		if listed[key] || (o.Namespace != "" && o.Namespace != key.Namespace) ||
			(o.LabelSelector != nil && !o.LabelSelector.Matches(labels.Set(f.Labels))) {
			continue
		}
		fences.Items = append(fences.Items, *f.DeepCopy())
	}
}

// indexed is c, with the indexes that a pass of the two controllers lists by.
func indexed(c client.Client) client.Client {
	return indextest.Client(c, index.Machine, index.MachineUID, index.Provider, index.VolumeHolder)
}
