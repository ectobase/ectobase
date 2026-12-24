// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// uninitialised is a volume plugin without its state: it stages nothing, so that a
// repeated Stage does not hide the loss.
type uninitialised struct {
	grpc.ClientConnInterface
	on atomic.Bool
}

func (c *uninitialised) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if c.on.Load() && method == volumepluginv1alpha1.VolumePlugin_Stage_FullMethodName {
		return status.Error(codes.FailedPrecondition, "the plugin has no state")
	}
	return c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
}

// A storage backend that cannot end a client by itself moves a volume on only
// once its host said that it let go (M5 contracts, section 13). These specs run
// a cell of two hosts, whose volume plugins sign, on such a backend.
var _ = Describe("a storage backend that needs its hosts' word", Ordered, func() {
	const (
		cellName    = "cell-word"
		provisioner = "word.storage.ectobase.dev"
	)
	ctx := context.Background()
	var (
		backend *fake.VolumeRuntime
		pair    []*fakeHost
		ns      string
	)
	selector := &metav1.LabelSelector{MatchLabels: map[string]string{"golden": cellName}}

	BeforeAll(func() {
		cas := fake.NewCellCAs()
		backend = fake.NewVolumeRuntime()
		backend.NeedStatements(cas.Roots)
		DeferCleanup(removePool, "vpool-word")
		teststorage.Serve(testenv.RegisterVolumePool(ctx, central, centralCfg, "vpool-word", "vpool-word"), "vpool-word", provisioner, backend)
		class := &storagev1alpha1.VolumeClass{ObjectMeta: metav1.ObjectMeta{Name: "word"}, Spec: storagev1alpha1.VolumeClassSpec{Provisioner: provisioner}}
		Expect(central.Create(ctx, class)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) error { return client.IgnoreNotFound(central.Delete(ctx, class)) })

		c, cell := testenv.StartCellClient(scheme)
		var ranges []string
		for _, name := range []string{"host-w1", "host-w2"} {
			h := newFakeHost(name, c, cell)
			ranges = append(ranges, h.elsewhere()...)
			pair = append(pair, h)
		}
		testenv.CreateCell(ctx, central, cellName, map[string]string{"golden": cellName}, ranges...)
		stopCell := startCell(cell, cellName)
		registered := &computev1alpha1.ComputeCell{}
		Expect(central.Get(ctx, client.ObjectKey{Name: cellName}, registered)).To(Succeed())
		for _, h := range pair {
			h.volumePlugin.Authority, h.volumePlugin.CheckCredential = backend.Hosts, backend.CheckCredential
			h.volumePlugin.Backend, h.volumePlugin.Signer = backend, cas.Signer(string(registered.UID), h.name)
			h.journalDir, h.boot = testenv.NewJournalDir(), "boot-1"
			h.volumePlugin.SetBoot(h.boot)
			h.start()
		}
		DeferCleanup(func(ctx SpecContext) {
			for _, h := range pair {
				h.stop()
			}
			stopCell()
			testenv.DeleteCell(ctx, central, cellName)
		})
		expectPlaceable(cellName)
	})
	BeforeEach(func() {
		n := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "word-"}}
		Expect(central.Create(ctx, n)).To(Succeed())
		ns = n.Name
	})

	newVolume := func(name string) *storagev1alpha1.Volume {
		GinkgoHelper()
		vol := &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Spec: storagev1alpha1.VolumeSpec{
			VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "word"}, Size: resource.MustParse("1Gi")}}
		Expect(central.Create(ctx, vol)).To(Succeed())
		return vol
	}
	grantOf := func(m *computev1alpha1.Machine, epoch int64) (*runtimev1alpha1.VolumeAttachment, error) {
		va := &runtimev1alpha1.VolumeAttachment{}
		return va, central.Get(ctx, client.ObjectKey{Namespace: m.Namespace, Name: fmt.Sprintf("%s.e%d.data", m.Name, epoch)}, va)
	}
	// goes deletes m and waits until it and what central made of its epochs is
	// gone. Nobody helps: it deletes only the Machine's dependents, as the
	// garbage collector would, which envtest does not run.
	goes := func(m *computev1alpha1.Machine, epochs int64) {
		GinkgoHelper()
		Expect(client.IgnoreNotFound(central.Delete(ctx, m))).To(Succeed())
		Eventually(func(g Gomega) {
			objs := []client.Object{m.DeepCopy()}
			for e := int64(1); e <= epochs; e++ {
				at := metav1.ObjectMeta{Namespace: m.Namespace, Name: fmt.Sprintf("%s.e%d", m.Name, e)}
				nic, disk := at, at
				nic.Name, disk.Name = at.Name+".eth0", at.Name+".data"
				objs = append(objs, &runtimev1alpha1.MachineInstance{ObjectMeta: at}, &runtimev1alpha1.Fence{ObjectMeta: at},
					&runtimev1alpha1.NetworkAttachment{ObjectMeta: nic}, &runtimev1alpha1.VolumeAttachment{ObjectMeta: disk})
			}
			for _, obj := range objs {
				g.Expect(client.IgnoreNotFound(central.Delete(ctx, obj))).To(Succeed())
			}
			for _, obj := range objs {
				err := central.Get(ctx, client.ObjectKeyFromObject(obj), obj)
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%T %s: %v", obj, obj.GetName(), err)
			}
		}).WithTimeout(recoveryTimeout).Should(Succeed())
	}

	It("ends a Machine deleted at any moment after its creation, with no Fence, no exclusion and no operator", func() {
		for name, reached := range map[string]func(g Gomega, m *computev1alpha1.Machine){
			"at-once": func(Gomega, *computev1alpha1.Machine) {},
			"granted": func(g Gomega, m *computev1alpha1.Machine) {
				_, err := grantOf(m, 1)
				g.Expect(err).NotTo(HaveOccurred())
			},
			"bound": func(g Gomega, m *computev1alpha1.Machine) {
				va, err := grantOf(m, 1)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(va.Status.HostBinding).NotTo(BeNil())
			},
			"authorized": func(g Gomega, m *computev1alpha1.Machine) {
				va, err := grantOf(m, 1)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(va.Status.Authorization).NotTo(BeNil())
			},
			"running": func(g Gomega, m *computev1alpha1.Machine) {
				got := &computev1alpha1.Machine{}
				g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
				g.Expect(got.Status.State).To(Equal(computev1alpha1.MachineStateRunning))
			},
		} {
			By("deleting it: " + name)
			vol := newVolume(name)
			m := recoveryMachine(ns, name, "small", vol, selector)
			Eventually(reached).WithArguments(m).WithPolling(10 * time.Millisecond).Should(Succeed())
			goes(m, 1)
			Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
			Expect(backend.Exclusions(string(vol.UID))).To(BeEmpty(), name)

			// The next holder takes the Volume without waiting for anything.
			next := waitRunning(recoveryMachine(ns, name+"-next", "small", vol, selector), 1)
			goes(next, 1)
			Expect(backend.Exclusions(string(vol.UID))).To(BeEmpty(), name)
			deleteVolume(vol)
		}
		fences := &runtimev1alpha1.FenceList{}
		Expect(central.List(ctx, fences, client.InNamespace(ns))).To(Succeed())
		Expect(fences.Items).To(BeEmpty())
		Expect(backend.AttachmentIDs()).To(BeEmpty())
	})

	It("ends the grant of a lost host by its Fence, without that host's word", func() {
		vol := newVolume("data")
		m := waitRunning(recoveryMachine(ns, "lost", "small", vol, selector), 1)
		lostHost := hostNamed(pair, m.Status.Host)
		lostHost.stop()
		back := false
		DeferCleanup(func() {
			if !back {
				lostHost.returnToService()
			}
		})

		m = waitRunning(m, 2)
		Expect(m.Status.Host).NotTo(Equal(lostHost.name))
		expectFenced(ns, "lost.e1", runtimev1alpha1.FenceReasonHostLost, lostHost.storageAddresses, "evpn", runtimev1alpha1.VolumePoolEnforcer("vpool-word"))
		Eventually(func() bool { _, err := grantOf(m, 1); return apierrors.IsNotFound(err) }).Should(BeTrue(), "the fenced grant goes without the lost host")
		Expect(backend.Exclusions(string(vol.UID))).To(HaveLen(1), "the lost host's client stays cut off")

		lostHost.returnToService()
		back = true
		Eventually(func(g Gomega) { g.Expect(machineOn(g, lostHost, m)).To(BeFalse()) }).Should(Succeed())
		goes(m, 2)
		deleteVolume(vol)
	})

	// Its word would be false: it says NEVER_STAGED of a volume that it staged. Nothing
	// is released by it, and both ways out work: the operator's recovery, and a restart
	// of the host, after which it says that the host's generation is over, and names no
	// client. A storage that ends no generations takes no such word, and still waits for
	// the operator.
	//
	// It is the last one here: the plugins it gives the hosts end with it.
	It("does not take the word of a plugin that lost its state", func() {
		for i, restartFirst := range []bool{false, true} {
			By(fmt.Sprintf("a Machine whose host restarts first: %v", restartFirst))
			name := fmt.Sprintf("forgot-%d", i)
			vol := newVolume(name)
			m := waitRunning(recoveryMachine(ns, name, "small", vol, selector), 1)
			host := hostNamed(pair, m.Status.Host)

			By("the plugin losing its state, and the Machine being deleted")
			host.stop()
			old := host.volumePlugin
			host.volumePlugin = fake.NewVolumePlugin()
			host.volumePlugin.SetBoot(host.boot)
			host.volumePlugin.Authority, host.volumePlugin.CheckCredential = old.Authority, old.CheckCredential
			host.volumePlugin.Backend, host.volumePlugin.Signer = old.Backend, old.Signer
			conn := &uninitialised{ClientConnInterface: fake.Serve(GinkgoT(), host.volumePlugin.Register)}
			conn.on.Store(true)
			host.volumePluginConn = &stagingRecorder{ClientConnInterface: conn, s: host.stagings}
			host.start()
			Expect(central.Delete(ctx, m)).To(Succeed())
			copies := func(g Gomega) []runtimev1alpha1.VolumeAttachment {
				list := &runtimev1alpha1.VolumeAttachmentList{}
				g.Expect(host.client.List(ctx, list, client.MatchingLabels{runtimev1alpha1.LabelHost: host.name})).To(Succeed())
				return list.Items
			}
			Eventually(func(g Gomega) {
				h := &runtimev1alpha1.Host{}
				g.Expect(host.client.Get(ctx, client.ObjectKey{Name: host.name}, h)).To(Succeed())
				c := meta.FindStatusCondition(h.Status.Conditions, runtimev1alpha1.ConditionVolumePluginsReady)
				g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonPluginStateLost), c.Message)
				g.Expect(c.Message).To(ContainSubstring(computev1alpha1.AnnotationRecover))
			}).WithTimeout(recoveryTimeout).Should(Succeed())
			waits := func(g Gomega) {
				_, err := grantOf(m, 1)
				g.Expect(err).NotTo(HaveOccurred(), "the grant stays")
				g.Expect(backend.AttachmentIDs()).To(HaveLen(1))
			}
			Consistently(func(g Gomega) {
				waits(g)
				g.Expect(copies(g)).To(HaveLen(1), "the host may still have the device")
			}).WithTimeout(3 * time.Second).Should(Succeed())

			restart := func() {
				GinkgoHelper()
				By("restarting the host, which has no device any more")
				host.stop()
				host.boot += "x"
				host.volumePlugin.SetBoot(host.boot)
				host.start()
				Eventually(func(g Gomega) { g.Expect(copies(g)).To(BeEmpty()) }).WithTimeout(recoveryTimeout).Should(Succeed())
			}
			if restartFirst {
				restart()
				Consistently(waits).WithTimeout(3 * time.Second).Should(Succeed())
				Eventually(func(g Gomega) {
					va, err := grantOf(m, 1)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionReady).Reason).To(Equal(runtimev1alpha1.ReasonReleaseRequired))
					g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
					g.Expect(meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionRecovery).Message).To(ContainSubstring(computev1alpha1.AnnotationRecover + "=1"))
				}).WithTimeout(recoveryTimeout).Should(Succeed())
			}

			By("the operator ordering the recovery")
			Eventually(func() error {
				if err := central.Get(ctx, client.ObjectKeyFromObject(m), m); err != nil {
					return err
				}
				metav1.SetMetaDataAnnotation(&m.ObjectMeta, computev1alpha1.AnnotationRecover, "1")
				return central.Update(ctx, m)
			}).Should(Succeed())
			goes(m, 1)
			Expect(backend.Exclusions(string(vol.UID))).To(HaveLen(1), "nobody knows that the client is gone")
			if !restartFirst {
				restart()
			}

			By("the plugin serving again, and the host and the volume going on")
			conn.on.Store(false)
			next := waitRunning(recoveryMachine(ns, name+"-next", "small", vol, selector), 1)
			goes(next, 1)
			deleteVolume(vol)
		}
	})
})
