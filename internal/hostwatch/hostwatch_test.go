// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostwatch_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/storage/names"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/cellconfig"
	"github.com/ectobase/ectobase/internal/cellserver/refusal"
	"github.com/ectobase/ectobase/internal/fencingtoken"
	"github.com/ectobase/ectobase/internal/hostlease"
	"github.com/ectobase/ectobase/internal/hostwatch"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/computelet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("hostwatch", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }
	// Hosts are cluster-scoped: every spec names its hosts after its namespace.
	hostName := func(suffix string) string { return ns.Name + "-" + suffix }

	newHost := func(suffix string) string {
		h := &runtimev1alpha1.Host{
			ObjectMeta: metav1.ObjectMeta{Name: hostName(suffix), Labels: map[string]string{}},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi"),
			}},
		}
		Expect(pool.Create(ctx, h)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(pool.Delete(ctx, h)) })
		return h.Name
	}

	// renew writes host's Lease in namespace as its computelet would: renewed
	// ago before now, for seconds.
	renewIn := func(namespace, host string, ago time.Duration, seconds int32) {
		lease := coordinationv1ac.Lease(host, namespace).WithSpec(coordinationv1ac.LeaseSpec().
			WithHolderIdentity(testenv.HostLeaseHolder(ctx, pool, host)).
			WithLeaseDurationSeconds(seconds).
			WithRenewTime(metav1.NewMicroTime(time.Now().Add(-ago))))
		Expect(pool.Apply(ctx, lease, client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())
	}
	renew := func(host string, ago time.Duration, seconds int32) {
		renewIn(runtimev1alpha1.DefaultHostLeaseNamespace, host, ago, seconds)
	}

	// hold puts the computelet's finalizer on obj, by apply under the computelet's
	// field manager, as the computelet does.
	hold := func(obj client.Object) {
		Expect(cellEnv.Hold(ctx, pool, testenv.Scheme(), obj)).To(Succeed())
	}

	// newCopy creates an instance copy named name bound to host, held by the
	// computelet's finalizer. Each copy is of its own Machine (m-<name>):
	// two copies of a Machine never share a host. Its interface eth0 takes
	// its slot once its grant copy exists (newGrantCopies). It is bound to an
	// incarnation that is gone, unless uid names one.
	newCopy := func(name, host string, uid ...types.UID) *runtimev1alpha1.MachineInstance {
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name, Labels: map[string]string{runtimev1alpha1.LabelHost: host}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: types.UID("m-" + name)},
				Epoch:      1,
				Role:       runtimev1alpha1.RoleActive,
				Class:      runtimev1alpha1.InstanceClass{Name: "small"},
				HostRef:    &runtimev1alpha1.HostReference{Name: host, UID: append(uid, "host-uid")[0], Generation: "x"},
				Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: name + ".eth0"}},
			},
		}
		Expect(testenv.CreateBound(ctx, pool, inst)).To(Succeed())
		hold(inst)
		return inst
	}

	copyMeta := func(inst *runtimev1alpha1.MachineInstance, name string) metav1.ObjectMeta {
		return metav1.ObjectMeta{Namespace: ns.Name, Name: name, Labels: map[string]string{runtimev1alpha1.LabelHost: inst.Spec.HostRef.Name},
			Annotations: testenv.HostUIDAnnotation(inst),
			OwnerReferences: []metav1.OwnerReference{{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance",
				Name: inst.Name, UID: inst.UID, Controller: ptr.To(true)}}}
	}
	// newVolumeCopy creates the grant copy of inst's volume, as newGrantCopies does.
	newVolumeCopy := func(inst *runtimev1alpha1.MachineInstance, volume string) *runtimev1alpha1.VolumeAttachment {
		va := &runtimev1alpha1.VolumeAttachment{
			ObjectMeta: copyMeta(inst, inst.Name+"."+volume),
			Spec: runtimev1alpha1.VolumeAttachmentSpec{
				VolumeRef: runtimev1alpha1.LocalObjectReference{Name: volume}, InstanceName: inst.Name, InstanceUID: inst.UID,
				Volume: volume, Epoch: 3, Mode: runtimev1alpha1.GrantModeActive,
			},
		}
		Expect(testenv.CreateGrant(ctx, pool, va)).To(Succeed()) // held with its label
		return va
	}

	// newGrantCopies creates inst's network and volume grant copies, held by
	// the computelet's finalizer, controlled by inst and labelled with its
	// host, as the binding controller labels them: a computelet holds only
	// the grant copies its label-selected cache shows, and the forced release
	// on a gone Host finds a grant's host by that label (cell-controllers
	// spec §5.4).
	newGrantCopies := func(inst *runtimev1alpha1.MachineInstance) (*runtimev1alpha1.NetworkAttachment, *runtimev1alpha1.VolumeAttachment) {
		na := &runtimev1alpha1.NetworkAttachment{
			ObjectMeta: copyMeta(inst, inst.Name+".eth0"),
			Spec: runtimev1alpha1.NetworkAttachmentSpec{
				ClassName: "evpn", InstanceName: inst.Name, InstanceUID: inst.UID, Interface: "eth0", PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn", UID: "plugin-uid"}, Epoch: 1, Mode: runtimev1alpha1.GrantModeActive,
			},
		}
		Expect(testenv.CreateGrant(ctx, pool, na)).To(Succeed())
		va := newVolumeCopy(inst, "data")
		hold(na)
		return na, va
	}

	lostOf := func(g Gomega, host string) *metav1.Condition {
		h := &runtimev1alpha1.Host{}
		g.Expect(pool.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
		return meta.FindStatusCondition(h.Status.Conditions, runtimev1alpha1.ConditionLost)
	}
	isLost := func(g Gomega, host string) bool {
		c := lostOf(g, host)
		return c != nil && c.Status == metav1.ConditionTrue
	}
	recoveryOf := func(g Gomega, name string) (*metav1.Condition, int64) {
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(pool.Get(ctx, key(name), inst)).To(Succeed())
		return meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested), inst.Generation
	}

	finalizersOf := func(g Gomega, obj client.Object) []string {
		live := obj.DeepCopyObject().(client.Object)
		g.Expect(pool.Get(ctx, client.ObjectKeyFromObject(obj), live)).To(Succeed())
		return live.GetFinalizers()
	}
	// released: nobody holds obj any more.
	released := func(g Gomega, obj client.Object) {
		live := obj.DeepCopyObject().(client.Object)
		if err := pool.Get(ctx, client.ObjectKeyFromObject(obj), live); !apierrors.IsNotFound(err) {
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(live.GetFinalizers()).To(BeEmpty(), "%s released", obj.GetName())
		}
	}
	// brokerReleases: inst and its network grant copy na stay held for a gone host,
	// until the broker finds central's grant gone, and drops the hold of na.
	brokerReleases := func(inst *runtimev1alpha1.MachineInstance, na *runtimev1alpha1.NetworkAttachment) {
		GinkgoHelper()
		Expect(client.IgnoreNotFound(pool.Delete(ctx, na))).To(Succeed())
		Consistently(func(g Gomega) {
			for _, obj := range []client.Object{inst, na} {
				g.Expect(finalizersOf(g, obj)).To(ContainElement(runtimev1alpha1.FinalizerComputelet), "%s: the host never let go of the interface", obj.GetName())
			}
		}).WithTimeout(time.Second).Should(Succeed())
		broker, err := client.New(cellEnv.BrokerConfig(), client.Options{Scheme: testenv.Scheme()})
		Expect(err).NotTo(HaveOccurred())
		live := &runtimev1alpha1.NetworkAttachment{}
		Expect(pool.Get(ctx, client.ObjectKeyFromObject(na), live)).To(Succeed())
		Expect(applyutil.DropFinalizer(ctx, broker, pool, live, runtimev1alpha1.FinalizerComputelet)).To(Succeed())
	}

	BeforeEach(func() {
		// A cell has no Namespace objects (cell-apiserver spec §3.4): a namespace is a name.
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.SimpleNameGenerator.GenerateName("hostwatch-")}}
	})

	It("changes nothing while a Lease expires and is renewed within the grace period", func() {
		h := newHost("a")
		newCopy("web.e1", h)
		renew(h, 0, 1)
		Consistently(func(g Gomega) { g.Expect(isLost(g, h)).To(BeFalse()) }).WithTimeout(1500 * time.Millisecond).Should(Succeed())

		By("renewing it after it expired, before the grace period ended")
		renew(h, 0, 40)
		Consistently(func(g Gomega) {
			g.Expect(isLost(g, h)).To(BeFalse())
			c, _ := recoveryOf(g, "web.e1")
			g.Expect(c).To(BeNil())
		}).WithTimeout(2 * grace).Should(Succeed())
	})

	It("declares a host Lost once its Lease stayed expired beyond the grace period, and asks to recover what is bound to it", func() {
		h, other := newHost("b"), newHost("c")
		renew(other, 0, 40)
		beats := time.NewTicker(500 * time.Millisecond)
		DeferCleanup(beats.Stop)
		newCopy("web.e1", h)
		newCopy("db.e1", other)
		renew(h, 10*time.Second, 5)

		Eventually(func(g Gomega) {
			select {
			case <-beats.C:
				renew(other, 0, 40)
			default:
			}
			c := lostOf(g, h)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonLeaseExpired))
			r, generation := recoveryOf(g, "web.e1")
			g.Expect(r).NotTo(BeNil())
			g.Expect(r.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(r.Reason).To(Equal(runtimev1alpha1.ReasonHostLost))
			g.Expect(r.ObservedGeneration).To(Equal(generation), "current for the copy, so the broker reflects it")
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(isLost(g, other)).To(BeFalse())
			r, _ := recoveryOf(g, "db.e1")
			g.Expect(r).To(BeNil(), "an instance on a live host is left alone")
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})

	// hostOf is the Host h, and markerOf what its Lease in namespace is marked with.
	hostOf := func(g Gomega, h string) *runtimev1alpha1.Host {
		host := &runtimev1alpha1.Host{}
		g.Expect(pool.Get(ctx, client.ObjectKey{Name: h}, host)).To(Succeed())
		return host
	}
	markerOf := func(g Gomega, namespace, h string) string {
		lease := &coordinationv1.Lease{}
		g.Expect(pool.Get(ctx, client.ObjectKey{Namespace: namespace, Name: h}, lease)).To(Succeed())
		return lease.Annotations[runtimev1alpha1.AnnotationLost]
	}
	// says has h's computelet write its generation and the loss it has returned from.
	says := func(h, generation, returnedFrom string) {
		GinkgoHelper()
		status := runtimeac.HostStatus().WithHostGeneration(runtimeac.HostGeneration().WithName(generation).WithBootID("boot-1"))
		if returnedFrom != "" {
			status.WithReturnedFrom(returnedFrom)
		}
		Expect(pool.Status().Apply(ctx, runtimeac.Host(h).WithStatus(status), client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())
	}

	// M5 contracts, 13.17.11.
	It("takes the loss of a host back once the host has returned from that very loss, and with it its own recovery requests", func() {
		h := newHost("d")
		says(h, "x", "")
		renew(h, 10*time.Second, 5)
		uid := hostOf(Default, h).UID
		mine, elsewhere := newCopy("mine", h, uid), newCopy("elsewhere", h, uid)
		Eventually(func(g Gomega) {
			g.Expect(isLost(g, h)).To(BeTrue())
			for _, inst := range []*runtimev1alpha1.MachineInstance{mine, elsewhere} {
				c, _ := recoveryOf(g, inst.Name)
				g.Expect(c).To(HaveValue(HaveField("Reason", runtimev1alpha1.ReasonHostLost)))
			}
		}).Should(Succeed())
		Expect(pool.Delete(ctx, elsewhere)).To(Succeed()) // held by the computelet's finalizer

		stays := func(why string) {
			GinkgoHelper()
			Consistently(func(g Gomega) {
				g.Expect(isLost(g, h)).To(BeTrue())
				g.Expect(markerOf(g, runtimev1alpha1.DefaultHostLeaseNamespace, h)).NotTo(BeEmpty())
			}).WithTimeout(grace).Should(Succeed(), why)
		}
		renew(h, 0, 40)
		stays("a renewed Lease alone says nothing")
		says(h, "x", hostlease.Marker(testenv.HostLeaseHolder(ctx, pool, h), "1"))
		stays("the echo of another loss")

		says(h, "x", markerOf(Default, runtimev1alpha1.DefaultHostLeaseNamespace, h))
		Eventually(func(g Gomega) {
			g.Expect(isLost(g, h)).To(BeFalse())
			g.Expect(markerOf(g, runtimev1alpha1.DefaultHostLeaseNamespace, h)).To(BeEmpty())
			c, _ := recoveryOf(g, mine.Name)
			g.Expect(c).To(BeNil())
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(isLost(g, h)).To(BeFalse())
			c, _ := recoveryOf(g, elsewhere.Name)
			g.Expect(c).To(HaveValue(HaveField("Reason", runtimev1alpha1.ReasonHostLost)), "the host takes nothing new before it let go of this one")
		}).WithTimeout(2 * grace).Should(Succeed())
	})

	It("keeps a host Lost whose generation has ended until it has another one", func() {
		h := newHost("ended")
		says(h, "x", "")
		renew(h, 10*time.Second, 5)
		Eventually(func(g Gomega) { g.Expect(isLost(g, h)).To(BeTrue()) }).Should(Succeed())
		ended := hostOf(Default, h)
		ended.Status.EndedHostGeneration = "x"
		Expect(pool.Status().Update(ctx, ended)).To(Succeed())
		marker := markerOf(Default, runtimev1alpha1.DefaultHostLeaseNamespace, h)
		says(h, "x", marker)
		Consistently(func(g Gomega) { g.Expect(isLost(g, h)).To(BeTrue()) }).WithTimeout(grace).Should(Succeed())
		says(h, "y", marker)
		Eventually(func(g Gomega) {
			g.Expect(isLost(g, h)).To(BeFalse())
			g.Expect(markerOf(g, runtimev1alpha1.DefaultHostLeaseNamespace, h)).To(BeEmpty())
		}).Should(Succeed())
	})

	Describe("the brake on the loss of many hosts", func() {
		var now time.Time
		var r *hostwatch.Reconciler
		look := func(h string) ctrl.Result {
			GinkgoHelper()
			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: h}})
			Expect(err).NotTo(HaveOccurred())
			return res
		}
		// beat: h renews its Lease, and the hostwatch sees it.
		beats := 0
		beat := func(h string) {
			GinkgoHelper()
			beats++
			renewIn(frozenLeases, h, time.Duration(beats)*time.Millisecond, 5)
			look(h)
		}
		four := func() (hosts []string) {
			GinkgoHelper()
			for _, name := range []string{"many-a", "many-b", "many-c", "many-d"} {
				h := newHost(name)
				says(h, "x", "")
				beat(h)
				newCopy("vm-"+name, h, hostOf(Default, h).UID)
				hosts = append(hosts, h)
			}
			return hosts
		}
		asked := func(name string) *metav1.Condition {
			GinkgoHelper()
			c, _ := recoveryOf(Default, "vm-"+name)
			return c
		}
		held := HaveValue(And(HaveField("Status", metav1.ConditionFalse), HaveField("Reason", runtimev1alpha1.ReasonHostsLost)))
		goes := HaveValue(And(HaveField("Status", metav1.ConditionTrue), HaveField("Reason", runtimev1alpha1.ReasonHostLost)))
		BeforeEach(func() {
			suiteBrake.held.Store(true)
			DeferCleanup(suiteBrake.held.Store, false)
			now, beats = time.Now(), 0
			r = &hostwatch.Reconciler{Client: pool, LeaseNamespace: frozenLeases, Config: graceOf(time.Minute), Now: func() time.Time { return now }}
		})

		// The hosts vanish at once, and their Leases run out some seconds apart.
		It("holds from the first host on that is declared Lost, and lets go once half of the hosts work", func() {
			hosts := four()
			for _, h := range hosts {
				beat(h)
				now = now.Add(time.Second)
			}
			a, b, c, d := hosts[0], hosts[1], hosts[2], hosts[3]
			now = now.Add(61 * time.Second) // 65 s since a's last renewal, 64 s since b's
			beat(d)
			Expect(look(a).RequeueAfter).To(Equal(hostwatch.BrakePoll))
			Expect(isLost(Default, a)).To(BeTrue())
			Expect(isLost(Default, b)).To(BeFalse())
			Expect(asked("many-a")).To(held)
			Expect(asked("many-a").Message).To(And(ContainSubstring("host "+a+" is lost"), ContainSubstring("3 of the cell's 4 hosts"),
				ContainSubstring("delete their Host objects")))

			By("another host is declared Lost, and one renews before that")
			now = now.Add(time.Second)
			look(b)
			Expect(isLost(Default, b)).To(BeTrue())
			Expect(asked("many-b")).To(held)
			beat(c)
			Expect(isLost(Default, c)).To(BeFalse())
			look(a)
			Expect(asked("many-a")).To(goes)

			By("more hosts vanish: what was asked for is not taken back")
			now = now.Add(6 * time.Second)
			look(a)
			Expect(asked("many-a")).To(goes)
			look(b)
			Expect(asked("many-b")).To(held)
		})

		It("holds nothing of a host whose generation is over, or whose Host was deleted", func() {
			hosts := four()
			for _, h := range hosts {
				beat(h)
			}
			now = now.Add(65 * time.Second)
			beat(hosts[3])
			for i, name := range []string{"many-a", "many-b", "many-c"} {
				look(hosts[i])
				Expect(asked(name)).To(held)
			}
			ended := hostOf(Default, hosts[0])
			ended.Status.EndedHostGeneration = "x"
			Expect(pool.Status().Update(ctx, ended)).To(Succeed())
			look(hosts[0])
			Expect(asked("many-a")).To(goes)
			look(hosts[1])
			Expect(asked("many-b")).To(held)

			Expect(pool.Delete(ctx, hostOf(Default, hosts[2]))).To(Succeed())
			look(hosts[2])
			Expect(asked("many-c")).To(goes)
			look(hosts[1])
			Expect(asked("many-b")).To(held, "two of three")
		})

		It("holds after a change of leaders until the hosts were seen to renew, and is over when its host returns", func() {
			hosts := four()
			for _, h := range hosts {
				beat(h)
			}
			now = now.Add(65 * time.Second)
			for _, h := range hosts[1:] {
				beat(h)
			}
			r = &hostwatch.Reconciler{Client: pool, LeaseNamespace: frozenLeases, Config: graceOf(time.Minute), Now: func() time.Time { return now }}
			a := hosts[0]
			look(a)
			now = now.Add(65 * time.Second)
			for _, h := range hosts[1:3] {
				look(h)
			}
			look(a)
			Expect(isLost(Default, a)).To(BeTrue())
			Expect(asked("many-a")).To(held)

			says(a, "x", markerOf(Default, frozenLeases, a))
			look(a)
			look(a)
			Expect(isLost(Default, a)).To(BeFalse())
			Expect(asked("many-a")).To(BeNil())
		})

		// Central would wait for the host to let go, and not know that it is lost. When
		// the host is back, the computelet asks again (computelet.RecoveryRequest).
		It("says so over a request of the computelet, and leaves room for it when the host returns", func() {
			hosts := four()
			a, inst := hosts[0], &runtimev1alpha1.MachineInstance{}
			Expect(pool.Get(ctx, key("vm-many-a"), inst)).To(Succeed())
			Expect(pool.Status().Apply(ctx, runtimeac.MachineInstance(inst.Name, inst.Namespace).WithUID(inst.UID).
				WithStatus(runtimeac.MachineInstanceStatus().WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionRecoveryRequested).
					WithStatus(metav1.ConditionTrue).WithReason(runtimev1alpha1.ReasonTerminated).WithMessage("the computelet's").
					WithObservedGeneration(inst.Generation).WithLastTransitionTime(metav1.Now()))),
				client.FieldOwner(computelet.FieldManager), client.ForceOwnership)).To(Succeed())
			now = now.Add(65 * time.Second)
			look(a)
			Expect(asked("many-a")).To(held)

			says(a, "x", markerOf(Default, frozenLeases, a))
			look(a)
			look(a)
			Expect(asked("many-a")).To(BeNil())
		})
	})

	// The Lease shows the renewal from before the loss still. The model has no time
	// (models/tla, HostLost), so this spec has a clock of its own.
	It("gives a host that has returned a whole Lease duration and grace for its next renewal", func() {
		h := newHost("clock")
		says(h, "x", "")
		renewIn(frozenLeases, h, 0, 5)
		now := time.Now()
		r := &hostwatch.Reconciler{Client: pool, LeaseNamespace: frozenLeases, Config: graceOf(time.Minute), Now: func() time.Time { return now }}
		look := func() ctrl.Result {
			GinkgoHelper()
			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: h}})
			Expect(err).NotTo(HaveOccurred())
			return res
		}
		look()
		now = now.Add(65 * time.Second)
		look()
		Expect(isLost(Default, h)).To(BeTrue())

		says(h, "x", markerOf(Default, frozenLeases, h))
		look()
		Expect(isLost(Default, h)).To(BeFalse())
		Expect(markerOf(Default, frozenLeases, h)).NotTo(BeEmpty(), "Lost goes off the Host first")
		look()
		Expect(isLost(Default, h)).To(BeFalse(), "the marker of a loss that is over is not completed into a new one")
		Expect(markerOf(Default, frozenLeases, h)).To(BeEmpty())

		Expect(look().RequeueAfter).To(Equal(65 * time.Second))
		now = now.Add(64 * time.Second)
		look()
		Expect(isLost(Default, h)).To(BeFalse())
		now = now.Add(time.Second)
		look()
		Expect(isLost(Default, h)).To(BeTrue(), "and it is lost again if it does not renew")
	})

	// recreate deletes Host h and creates it anew under the same name, at
	// once, as a computelet's heartbeat does after an operator's delete: the
	// apiserver never shows the name absent for long. It returns the new UID.
	recreate := func(h string) types.UID {
		old := &runtimev1alpha1.Host{}
		Expect(pool.Get(ctx, client.ObjectKey{Name: h}, old)).To(Succeed())
		Expect(pool.Delete(ctx, old)).To(Succeed())
		fresh := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h, Labels: old.Labels}, Spec: old.Spec}
		Expect(pool.Create(ctx, fresh)).To(Succeed())
		Expect(fresh.UID).NotTo(Equal(old.UID))
		return fresh.UID
	}

	// Per incarnation (cell allocation and fencing design §4.21): a copy
	// bound to an incarnation the Host no longer has is a lost incarnation,
	// at once and whether or not the hostwatch saw the Host absent.
	It("asks to recover, and releases, a copy bound to a recreated Host's old incarnation, and leaves the new one alone", func() {
		h := newHost("r")
		renew(h, 0, 40)
		old := newCopy("web.e1", h)
		na, va := newGrantCopies(old)
		oldUID := old.Spec.HostRef.UID
		newUID := recreate(h)
		renew(h, 0, 40)

		Eventually(func(g Gomega) {
			c, _ := recoveryOf(g, "web.e1")
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonHostLost))
			// The suite's hostwatch may see the name absent between the delete
			// and the create: either message names what was lost.
			g.Expect(c.Message).To(Or(And(ContainSubstring(string(oldUID)), ContainSubstring(string(newUID))), ContainSubstring("Host absent")))
			released(g, va)
		}).Should(Succeed())
		brokerReleases(old, na)
		Eventually(func(g Gomega) {
			released(g, old)
			released(g, na)
		}).Should(Succeed())

		By("the new incarnation taking a copy while the old one's is still bound")
		// No placement reaches the name before the old record is retired.
		Expect(testenv.RetireRecord(ctx, pool, h)).To(Succeed())
		host := &runtimev1alpha1.Host{}
		Expect(pool.Get(ctx, client.ObjectKey{Name: h}, host)).To(Succeed())
		_, err := testenv.EnsureRecord(ctx, pool, host)
		Expect(err).NotTo(HaveOccurred())
		current := newCopy("db.e1", h)
		Consistently(func(g Gomega) {
			c, _ := recoveryOf(g, "db.e1")
			g.Expect(c).To(BeNil(), "the new incarnation's copy")
			g.Expect(finalizersOf(g, current)).To(ConsistOf(runtimev1alpha1.FinalizerComputelet))
			g.Expect(isLost(g, h)).To(BeFalse())
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})

	It("finds a copy of an old incarnation when it starts with the Host already recreated", func() {
		h := newHost("s2")
		old := newCopy("web.e1", h)
		recreate(h)
		r := &hostwatch.Reconciler{Client: pool, APIReader: pool, LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace, Config: graceOf(grace)}
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: h}})
		Expect(err).NotTo(HaveOccurred())
		c, _ := recoveryOf(Default, "web.e1")
		Expect(c).NotTo(BeNil())
		Expect(finalizersOf(Default, old)).To(BeEmpty())
	})

	It("decides Lost only from a Lease of the Host's current incarnation", func() {
		h := newHost("t")
		newCopy("web.e1", h)
		recreate(h)
		By("the old incarnation's Lease, long expired: no evidence for the new one")
		Expect(pool.Apply(ctx, coordinationv1ac.Lease(h, runtimev1alpha1.DefaultHostLeaseNamespace).WithSpec(coordinationv1ac.LeaseSpec().
			WithHolderIdentity(hostlease.Holder("old-incarnation", "0f6c1e2a-8a3b-4c5d-9e7f-102030405060")).
			WithLeaseDurationSeconds(1).WithRenewTime(metav1.NewMicroTime(time.Now().Add(-time.Hour)))),
			client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())
		Consistently(func(g Gomega) { g.Expect(isLost(g, h)).To(BeFalse()) }).WithTimeout(2 * grace).Should(Succeed())
	})

	It("releases the computelet's hold on every copy bound to a deleted Host", func() {
		h := newHost("e")
		renew(h, 0, 40)
		inst := newCopy("web.e1", h)
		na, va := newGrantCopies(inst)
		for _, obj := range []client.Object{inst, na, va} {
			Expect(pool.Delete(ctx, obj)).To(Succeed())
		}
		Consistently(func(g Gomega) {
			g.Expect(pool.Get(ctx, key(inst.Name), &runtimev1alpha1.MachineInstance{})).To(Succeed(), "held while its host is there")
			g.Expect(pool.Get(ctx, key(na.Name), &runtimev1alpha1.NetworkAttachment{})).To(Succeed())
			g.Expect(pool.Get(ctx, key(va.Name), &runtimev1alpha1.VolumeAttachment{})).To(Succeed())
		}).WithTimeout(time.Second).Should(Succeed())

		By("deleting the Host, the operator's signal that it is gone")
		Expect(pool.Delete(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h}})).To(Succeed())
		Eventually(pool.Get).WithArguments(ctx, key(va.Name), &runtimev1alpha1.VolumeAttachment{}).Should(Satisfy(apierrors.IsNotFound))
		brokerReleases(inst, na)
		Eventually(pool.Get).WithArguments(ctx, key(inst.Name), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(pool.Get).WithArguments(ctx, key(na.Name), &runtimev1alpha1.NetworkAttachment{}).Should(Satisfy(apierrors.IsNotFound))
	})

	It("declares nothing Lost while the cell has no CellConfiguration, and looks again", func() {
		h := newHost("nc")
		renewIn(frozenLeases, h, time.Hour, 5)
		started := time.Now()
		now, missing := started, false
		config := func(context.Context) (runtimev1alpha1.CellConfigurationSpec, error) {
			if missing {
				return runtimev1alpha1.CellConfigurationSpec{}, cellconfig.ErrMissing
			}
			return cellConfiguration(time.Minute), nil
		}
		r := &hostwatch.Reconciler{Client: pool, LeaseNamespace: frozenLeases, Config: config, Now: func() time.Time { return now }}
		reconcile := func() ctrl.Result {
			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: h}})
			Expect(err).NotTo(HaveOccurred())
			return res
		}

		By("seeing the Lease while the cell has its configuration")
		Expect(reconcile().RequeueAfter).To(Equal(65*time.Second), "the Lease's duration plus grace from now")

		By("losing the configuration, then looking long after the Lease's duration plus grace")
		missing, now = true, started.Add(10*time.Minute)
		Expect(reconcile().RequeueAfter).To(Equal(cellconfig.Retry))
		Expect(isLost(Default, h)).To(BeFalse(), "without a configuration no host is declared Lost, however long its Lease expired")

		By("the configuration back: the same look declares it Lost")
		missing = false
		Expect(reconcile().RequeueAfter).To(BeZero())
		Expect(isLost(Default, h)).To(BeTrue())
	})

	It("releases a deleted Host's holds and asks to recover what a Lost Host holds while the cell has no CellConfiguration", func() {
		By("a cell admin deleting the cell's CellConfiguration, until the suite's hostwatch reads it missing")
		Expect(pool.Delete(ctx, &runtimev1alpha1.CellConfiguration{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellConfigurationName}})).To(Succeed())
		DeferCleanup(func(ctx SpecContext) { testenv.SetCellConfiguration(ctx, pool, cellConfiguration(grace)) })
		Eventually(func() error {
			_, err := cellconfig.NewReader(suiteCache).Get(ctx)
			return err
		}).Should(MatchError(cellconfig.ErrMissing))

		By("a Host the hostwatch declared Lost, which still holds a copy bound to it")
		lostHost := newHost("ncl")
		// Bound before the Host is Lost: a Lost Host takes no reservation.
		onLost := newCopy("db.e1", lostHost)
		lost := runtimeac.Host(lostHost).WithStatus(runtimeac.HostStatus().WithConditions(metav1ac.Condition().
			WithType(runtimev1alpha1.ConditionLost).WithStatus(metav1.ConditionTrue).WithReason(runtimev1alpha1.ReasonLeaseExpired).
			WithMessage("lost").WithLastTransitionTime(metav1.Now())))
		Expect(pool.Status().Apply(ctx, lost, client.FieldOwner(hostwatch.FieldManager), client.ForceOwnership)).To(Succeed())
		Eventually(func(g Gomega) {
			c, generation := recoveryOf(g, onLost.Name)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.ObservedGeneration).To(Equal(generation))
		}).Should(Succeed(), "a copy bound to a Lost host asks for recovery")

		By("deleting a Host whose copies the computelet holds")
		gone := newHost("ncd")
		renew(gone, 0, 40)
		inst := newCopy("web.e1", gone)
		na, va := newGrantCopies(inst)
		Expect(pool.Delete(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: gone}})).To(Succeed())
		Eventually(func(g Gomega) {
			c, _ := recoveryOf(g, inst.Name)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			released(g, va)
		}).Should(Succeed())
		brokerReleases(inst, na)
		Eventually(func(g Gomega) {
			released(g, inst)
			released(g, na)
		}).Should(Succeed())
	})

	It("declares nothing Lost before a whole Lease duration plus grace has passed since it first saw the Lease", func() {
		h := newHost("f")
		// Renewed an hour ago by the local clock: by the renewTime alone it
		// would be long lost.
		renewIn(frozenLeases, h, time.Hour, 5)
		started := time.Now()
		now := started
		r := &hostwatch.Reconciler{Client: pool, LeaseNamespace: frozenLeases, Config: graceOf(time.Minute), Now: func() time.Time { return now }}
		reconcile := func() ctrl.Result {
			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: h}})
			Expect(err).NotTo(HaveOccurred())
			return res
		}

		Expect(reconcile().RequeueAfter).To(Equal(65*time.Second), "looks again at the Lease's duration plus grace, with no event to wait for")
		Expect(isLost(Default, h)).To(BeFalse(), "a hostwatch that just started does not take its own downtime for host loss")

		now = started.Add(64 * time.Second)
		Expect(reconcile().RequeueAfter).To(Equal(time.Second))
		Expect(isLost(Default, h)).To(BeFalse())

		now = started.Add(65 * time.Second)
		Expect(reconcile().RequeueAfter).To(BeZero())
		Expect(isLost(Default, h)).To(BeTrue(), "unrenewed for a whole duration plus grace since it was first seen")
	})

	It("declares a host Lost at its Lease's expiry plus grace, with no further event", func() {
		h := newHost("g")
		newCopy("web.e1", h)
		renew(h, 0, 1)
		Consistently(func(g Gomega) { g.Expect(isLost(g, h)).To(BeFalse()) }).WithTimeout(2 * time.Second).Should(Succeed())
		Eventually(func(g Gomega) { g.Expect(isLost(g, h)).To(BeTrue()) }).WithTimeout(4 * time.Second).Should(Succeed())
	})

	It("keeps a host live whose computelet's clock lags far behind, as long as it renews", func() {
		h := newHost("h")
		newCopy("web.e1", h)
		// Renewed every 200ms for a second each, by a clock three hours
		// behind: every renewTime is long past by the local clock.
		rctx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(done)
			for rctx.Err() == nil {
				renew(h, 3*time.Hour, 1)
				select {
				case <-rctx.Done():
				case <-time.After(200 * time.Millisecond):
				}
			}
		}()
		DeferCleanup(func() {
			stop()
			<-done
		})
		Consistently(func(g Gomega) {
			g.Expect(isLost(g, h)).To(BeFalse())
			c, _ := recoveryOf(g, "web.e1")
			g.Expect(c).To(BeNil())
		}).WithTimeout(3 * (time.Second + grace)).Should(Succeed())

		By("stopping the renewals")
		stop()
		<-done
		Eventually(func(g Gomega) { g.Expect(isLost(g, h)).To(BeTrue()) }).Should(Succeed())
	})

	// Design §4.21, §4.28 (user decision 2026-12-20): no clock judges a
	// renewTime, neither here nor in the cell's admission. A renewTime three
	// hours ahead of every clock delays nothing.
	It("declares a host Lost whose computelet's clock runs far ahead once it stops renewing, having marked the Lease it saw unrenewed", func() {
		h := newHost("ahead")
		newCopy("web.e1", h)
		renew(h, -3*time.Hour, 1)
		Eventually(func(g Gomega) { g.Expect(isLost(g, h)).To(BeTrue()) }).WithTimeout(4 * time.Second).Should(Succeed())
		host, lease := &runtimev1alpha1.Host{}, &coordinationv1.Lease{}
		Expect(pool.Get(ctx, client.ObjectKey{Name: h}, host)).To(Succeed())
		Expect(pool.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h}, lease)).To(Succeed())
		Expect(hostlease.MarkedLost(host.UID, lease)).To(BeTrue(), "the decision is on the Lease it saw unrenewed: %v", lease.Annotations)
	})

	// finalizersOf returns the finalizers of the copy obj names, as the
	// apiserver shows them.
	It("releases only the deleted Host's copies, and of them only the computelet's hold", func() {
		gone, kept := newHost("i"), newHost("j")
		renew(gone, 0, 40)
		renew(kept, 0, 40)
		inst := newCopy("web.e1", gone)
		na, va := newGrantCopies(inst)
		other := newCopy("db.e1", kept)
		otherNA, otherVA := newGrantCopies(other)

		By("putting another party's finalizer, a label and the computelet's Ready condition on the gone Host's copies")
		const otherHold = "test.ectobase.dev/hold"
		for _, obj := range []client.Object{inst, na, va} {
			var apply runtime.ApplyConfiguration
			switch o := obj.(type) {
			case *runtimev1alpha1.MachineInstance:
				apply = runtimeac.MachineInstance(o.Name, o.Namespace).WithUID(o.UID).WithFinalizers(otherHold).WithLabels(map[string]string{"test": "kept"})
			case *runtimev1alpha1.NetworkAttachment:
				apply = runtimeac.NetworkAttachment(o.Name, o.Namespace).WithUID(o.UID).WithFinalizers(otherHold).WithLabels(map[string]string{"test": "kept"})
			case *runtimev1alpha1.VolumeAttachment:
				apply = runtimeac.VolumeAttachment(o.Name, o.Namespace).WithUID(o.UID).WithFinalizers(otherHold).WithLabels(map[string]string{"test": "kept"})
			}
			Expect(pool.Apply(ctx, apply, client.FieldOwner("test-other"), client.ForceOwnership)).To(Succeed())
			DeferCleanup(func() {
				live := obj.DeepCopyObject().(client.Object)
				if err := pool.Get(ctx, client.ObjectKeyFromObject(obj), live); err != nil {
					return
				}
				patch := client.MergeFrom(live.DeepCopyObject().(client.Object))
				live.SetFinalizers(nil)
				Expect(pool.Patch(ctx, live, patch)).To(Succeed())
			})
		}
		ready := runtimeac.MachineInstance(inst.Name, ns.Name).WithUID(inst.UID).WithStatus(runtimeac.MachineInstanceStatus().
			WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionReady).WithStatus(metav1.ConditionTrue).
				WithReason("Running").WithMessage("running").WithLastTransitionTime(metav1.Now())))
		Expect(pool.Status().Apply(ctx, ready, client.FieldOwner(computelet.FieldManager), client.ForceOwnership)).To(Succeed())

		By("deleting the Host")
		Expect(pool.Delete(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: gone}})).To(Succeed())
		Eventually(finalizersOf).WithArguments(va).Should(ConsistOf(otherHold))
		brokerReleases(inst, na)
		for _, obj := range []client.Object{inst, na, va} {
			Eventually(finalizersOf).WithArguments(obj).Should(ConsistOf(otherHold), "%s: only the computelet's hold is released", obj.GetName())
		}
		got := &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, key(inst.Name), got)).To(Succeed())
		Expect(got.Labels).To(HaveKeyWithValue("test", "kept"))
		Expect(got.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelHost, gone))
		Expect(meta.IsStatusConditionTrue(got.Status.Conditions, runtimev1alpha1.ConditionReady)).To(BeTrue(), "the computelet's status stays")
		for _, obj := range []client.Object{na, va} {
			live := obj.DeepCopyObject().(client.Object)
			Expect(pool.Get(ctx, client.ObjectKeyFromObject(obj), live)).To(Succeed())
			Expect(live.GetLabels()).To(HaveKeyWithValue("test", "kept"))
		}

		By("leaving the copies of the instance on the other host, its grants included, alone")
		Consistently(func(g Gomega) {
			for _, obj := range []client.Object{other, otherNA, otherVA} {
				g.Expect(finalizersOf(g, obj)).To(ConsistOf(runtimev1alpha1.FinalizerComputelet), obj.GetName())
			}
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})

	// A cell runs no garbage collector and adds no foregroundDeletion of its
	// own (a foreground deletion there is an ordinary one); one set by hand,
	// as a collector would, is another writer's finalizer like any other.
	It("keeps the foregroundDeletion finalizer of a deleted copy when it releases a deleted Host's copies", func() {
		h := newHost("p")
		renew(h, 0, 40)
		inst := newCopy("web.e1", h)
		Expect(pool.Get(ctx, key(inst.Name), inst)).To(Succeed())
		patch := client.MergeFrom(inst.DeepCopy())
		inst.Finalizers = append(inst.Finalizers, metav1.FinalizerDeleteDependents)
		Expect(pool.Patch(ctx, inst, patch)).To(Succeed())
		Expect(pool.Delete(ctx, inst)).To(Succeed())
		DeferCleanup(func() {
			// Nothing removes foregroundDeletion here.
			live := &runtimev1alpha1.MachineInstance{}
			if err := pool.Get(ctx, key(inst.Name), live); err == nil {
				patch := client.MergeFrom(live.DeepCopy())
				live.Finalizers = nil
				Expect(client.IgnoreNotFound(pool.Patch(ctx, live, patch))).To(Succeed())
			}
		})
		Expect(finalizersOf(Default, inst)).To(ConsistOf(runtimev1alpha1.FinalizerComputelet, metav1.FinalizerDeleteDependents))

		By("deleting the Host")
		Expect(pool.Delete(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h}})).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key(inst.Name), &runtimev1alpha1.MachineInstance{})).To(Succeed(), "the deletion ended before foregroundDeletion was removed")
			g.Expect(finalizersOf(g, inst)).To(ConsistOf(metav1.FinalizerDeleteDependents))
		}).Should(Succeed())
	})

	It("asks again for the recovery of a copy whose generation moved on", func() {
		h := newHost("k")
		inst := newCopy("web.e1", h)
		renew(h, 0, 1)
		var first int64
		Eventually(func(g Gomega) {
			r, generation := recoveryOf(g, inst.Name)
			g.Expect(r).NotTo(BeNil())
			g.Expect(r.ObservedGeneration).To(Equal(generation))
			first = generation
		}).Should(Succeed())

		By("changing the copy's spec, as the broker does when central's changes")
		live := &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, key(inst.Name), live)).To(Succeed())
		patch := client.MergeFrom(live.DeepCopy())
		live.Spec.Power = runtimev1alpha1.PowerOff
		Expect(pool.Patch(ctx, live, patch)).To(Succeed())
		Eventually(func(g Gomega) {
			r, generation := recoveryOf(g, inst.Name)
			g.Expect(generation).To(BeNumerically(">", first))
			g.Expect(r.ObservedGeneration).To(Equal(generation), "current again, so the broker reflects it")
		}).Should(Succeed())
	})

	// Central waits until its host let go of it, which a lost one never does.
	It("asks for the recovery of a copy being deleted", func() {
		h := newHost("l")
		terminating := newCopy("old.e1", h)
		Expect(pool.Delete(ctx, terminating)).To(Succeed()) // held by the computelet's finalizer
		renew(h, 0, 1)
		Eventually(func(g Gomega) {
			r, generation := recoveryOf(g, terminating.Name)
			g.Expect(r).NotTo(BeNil())
			g.Expect(r.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(r.Reason).To(Equal(runtimev1alpha1.ReasonHostLost))
			g.Expect(r.ObservedGeneration).To(Equal(generation))
		}).Should(Succeed())
	})

	It("asks for the recovery of what is bound to a Host deleted before it was Lost", func() {
		h := newHost("n")
		// Expired for a while, but not Lost yet: the hostwatch saw the Lease
		// only now, so it waits a whole Lease duration plus grace.
		renew(h, 10*time.Second, 5)
		inst := newCopy("web.e1", h)
		terminating := newCopy("old.e1", h)
		Expect(pool.Delete(ctx, terminating)).To(Succeed()) // held by the computelet's finalizer
		Expect(isLost(Default, h)).To(BeFalse())

		By("deleting the Host before it is Lost")
		Expect(pool.Delete(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h}})).To(Succeed())
		Eventually(func(g Gomega) {
			r, generation := recoveryOf(g, inst.Name)
			g.Expect(r).NotTo(BeNil())
			g.Expect(r.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(r.Reason).To(Equal(runtimev1alpha1.ReasonHostLost))
			g.Expect(r.ObservedGeneration).To(Equal(generation))
			g.Expect(finalizersOf(g, inst)).To(BeEmpty(), "its copies are released as well")
		}).Should(Succeed())
		Eventually(pool.Get).WithArguments(ctx, key(terminating.Name), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound),
			"a copy being deleted is released too")
	})

	// requestedBy has the computelet set inst's RecoveryRequested with
	// status and reason, as it does when a guest terminates or its network
	// must be rebound (or, status False, to hold a recovery back).
	requestedBy := func(inst *runtimev1alpha1.MachineInstance, status metav1.ConditionStatus, reason string) {
		requested := runtimeac.MachineInstance(inst.Name, ns.Name).WithUID(inst.UID).WithStatus(runtimeac.MachineInstanceStatus().
			WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionRecoveryRequested).WithStatus(status).
				WithReason(reason).WithMessage("the computelet's").WithObservedGeneration(inst.Generation).WithLastTransitionTime(metav1.Now())))
		Expect(pool.Status().Apply(ctx, requested, client.FieldOwner(computelet.FieldManager), client.ForceOwnership)).To(Succeed())
	}
	// hostLostNow: name's RecoveryRequested is True/HostLost at its current
	// generation.
	hostLostNow := func(g Gomega, name string) {
		r, generation := recoveryOf(g, name)
		g.Expect(r).NotTo(BeNil())
		g.Expect(r.Status).To(Equal(metav1.ConditionTrue))
		g.Expect(r.Reason).To(Equal(runtimev1alpha1.ReasonHostLost))
		g.Expect(r.ObservedGeneration).To(Equal(generation))
	}

	// Central fences a host's storage-network addresses only for HostLost
	// (or CellLost): a Terminated or BindingChanged request of a copy on a
	// lost host would leave them unfenced, so the hostwatch upgrades it.
	It("upgrades another writer's recovery request to HostLost and releases a deleted Host's copies", func() {
		h := newHost("q")
		renew(h, 0, 40)
		terminated := newCopy("dead.e1", h)
		rebind := newCopy("net.e1", h)
		heldBack := newCopy("held.e1", h)
		inst := newCopy("web.e1", h)
		requestedBy(terminated, metav1.ConditionTrue, runtimev1alpha1.ReasonTerminated)
		requestedBy(rebind, metav1.ConditionTrue, runtimev1alpha1.ReasonBindingChanged)
		requestedBy(heldBack, metav1.ConditionFalse, runtimev1alpha1.ReasonTerminated)

		By("deleting the Host")
		Expect(pool.Delete(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h}})).To(Succeed())
		Eventually(func(g Gomega) {
			for _, c := range []*runtimev1alpha1.MachineInstance{terminated, rebind, heldBack, inst} {
				hostLostNow(g, c.Name)
				g.Expect(finalizersOf(g, c)).To(BeEmpty(), "%s released", c.Name)
			}
		}).Should(Succeed())
	})

	It("upgrades a stale-generation Terminated request to HostLost when the host is Lost", func() {
		h := newHost("r")
		inst := newCopy("web.e1", h)
		requestedBy(inst, metav1.ConditionTrue, runtimev1alpha1.ReasonTerminated)
		By("moving the copy's generation on, so the computelet's request is stale")
		live := &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, key(inst.Name), live)).To(Succeed())
		patch := client.MergeFrom(live.DeepCopy())
		live.Spec.Power = runtimev1alpha1.PowerOff
		Expect(pool.Patch(ctx, live, patch)).To(Succeed())
		Expect(live.Generation).To(BeNumerically(">", inst.Generation))

		renew(h, 10*time.Second, 5)
		Eventually(func(g Gomega) {
			g.Expect(isLost(g, h)).To(BeTrue())
			hostLostNow(g, inst.Name)
		}).Should(Succeed())
		Expect(finalizersOf(Default, inst)).To(ConsistOf(runtimev1alpha1.FinalizerComputelet), "a Lost Host's copies stay held until it is deleted")
	})

	It("skips a grant copy the cell will not release, and releases the rest of a deleted Host's copies", func() {
		h := newHost("s")
		renew(h, 0, 40)
		inst := newCopy("web.e1", h)
		va := newVolumeCopy(inst, "data")
		By("a held grant copy the cell refuses to release, as not this Host's")
		stray := newVolumeCopy(inst, "stray")

		// A hostwatch that sees the Host gone (the suite's own does not: the
		// Host is there; a copy can no longer be held without naming its host,
		// F-add) and to which the cell refuses every release of the stray.
		// A 403 that does not say the copy is not this Host's to release is
		// retried, as any failure (B7.4b review, I3): its instance stays held.
		plain := &failingRelease{Client: pool, goneHost: h, grant: stray.Name, times: 1000,
			answer: apierrors.NewForbidden(runtimev1alpha1.Resource("volumeattachments"), stray.Name, errors.New("refused for another reason"))}
		r := &hostwatch.Reconciler{Client: plain, APIReader: plain, LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace, Config: graceOf(grace)}
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: h}})
		Expect(err).To(HaveOccurred(), "a refusal of no known cause is retried")
		Expect(finalizersOf(Default, inst)).To(ConsistOf(runtimev1alpha1.FinalizerComputelet), "its instance stays held until then")

		// The cell says so with the cause refusal.CauseHoldNotReleasable.
		notHis := apierrors.NewForbidden(runtimev1alpha1.Resource("volumeattachments"), stray.Name, errors.New("not this Host's to release"))
		notHis.ErrStatus.Details.Causes = append(notHis.ErrStatus.Details.Causes, metav1.StatusCause{Type: refusal.CauseHoldNotReleasable})
		refuse := &failingRelease{Client: pool, goneHost: h, grant: stray.Name, times: 1000, answer: notHis}
		r = &hostwatch.Reconciler{Client: refuse, APIReader: refuse, LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace, Config: graceOf(grace)}
		_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: h}})
		Expect(err).NotTo(HaveOccurred(), "a copy the cell will not release is skipped")
		for _, obj := range []client.Object{inst, va} {
			Expect(finalizersOf(Default, obj)).To(BeEmpty(), "%s released", obj.GetName())
		}
		Expect(finalizersOf(Default, stray)).To(ConsistOf(runtimev1alpha1.FinalizerComputelet), "left for the operator")
	})

	It("asks for recovery before it releases a deleted Host's copies, by what the apiserver shows", func() {
		h := newHost("o")
		renew(h, 0, 40)
		inst := newCopy("web.e1", h)
		// A hostwatch whose cache shows the Host gone and no copy bound to it.
		r := &hostwatch.Reconciler{
			Client:         emptyCache{Client: pool, goneHost: h},
			APIReader:      pool,
			LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace,
			Config:         graceOf(grace),
		}
		By("taking no Host for deleted that the apiserver still has")
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: h}})
		Expect(err).NotTo(HaveOccurred())
		c, _ := recoveryOf(Default, inst.Name)
		Expect(c).To(BeNil(), "a Host on the server is not gone, whatever the cache shows")
		Expect(finalizersOf(Default, inst)).To(ConsistOf(runtimev1alpha1.FinalizerComputelet))

		By("deleting the Host on the server")
		Expect(pool.Delete(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h}})).To(Succeed())
		_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: h}})
		Expect(err).NotTo(HaveOccurred())
		c, generation := recoveryOf(Default, inst.Name)
		Expect(c).NotTo(BeNil(), "read past the cache")
		Expect(c.Status).To(Equal(metav1.ConditionTrue))
		Expect(c.ObservedGeneration).To(Equal(generation))
		Expect(finalizersOf(Default, inst)).To(BeEmpty())
	})

	// Q5 (cell allocation and fencing design §10): a Lost declaration is
	// conditional on the Host's UID, so one decided for an incarnation that
	// was deleted and recreated in the meantime never lands on its
	// successor.
	It("never declares a recreated Host Lost on its predecessor's behalf: the write carries the UID", func() {
		h := newHost("q5")
		old := &runtimev1alpha1.Host{}
		Expect(pool.Get(ctx, client.ObjectKey{Name: h}, old)).To(Succeed())
		Expect(pool.Delete(ctx, old)).To(Succeed())
		newHost("q5")
		fresh := &runtimev1alpha1.Host{}
		Expect(pool.Get(ctx, client.ObjectKey{Name: h}, fresh)).To(Succeed())
		Expect(fresh.UID).NotTo(Equal(old.UID))

		r := &hostwatch.Reconciler{Client: pool, LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace, Config: graceOf(grace)}
		lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h}}
		landed, err := r.SetLost(ctx, old, lease, time.Now(), testenv.DefaultCellConfiguration())
		Expect(err).NotTo(HaveOccurred(), "a conflict is no error: the Host is reconciled anew")
		Expect(landed).To(BeFalse())
		Expect(pool.Get(ctx, client.ObjectKey{Name: h}, fresh)).To(Succeed())
		Expect(meta.FindStatusCondition(fresh.Status.Conditions, runtimev1alpha1.ConditionLost)).To(BeNil(), "the successor is not Lost")
	})

	// models/tla, HostLost, blindHostWrites: a deposed leader's write lands late.
	It("never declares a host Lost that wrote its Host since the decision", func() {
		h := newHost("late")
		old := &runtimev1alpha1.Host{}
		Expect(pool.Get(ctx, client.ObjectKey{Name: h}, old)).To(Succeed())
		back := old.DeepCopy()
		back.Status.HostGeneration = &runtimev1alpha1.HostGeneration{Name: "y", BootID: "boot-2"}
		Expect(pool.Status().Update(ctx, back)).To(Succeed())

		r := &hostwatch.Reconciler{Client: pool, LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace, Config: graceOf(grace)}
		renew(h, 0, 40)
		lease := &coordinationv1.Lease{}
		leaseKey := client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h}
		Expect(pool.Get(ctx, leaseKey, lease)).To(Succeed())
		lease.Annotations = map[string]string{runtimev1alpha1.AnnotationLost: hostlease.Marker(*lease.Spec.HolderIdentity, lease.ResourceVersion)}
		Expect(pool.Update(ctx, lease)).To(Succeed(), "so that nothing but the version can refuse it")
		landed, err := r.SetLost(ctx, old, lease, time.Now(), testenv.DefaultCellConfiguration())
		Expect(err).NotTo(HaveOccurred())
		Expect(landed).To(BeFalse())
	})

	It("releases a deleted Host's copies by what the apiserver shows, not its cache", func() {
		h := newHost("m")
		renew(h, 0, 40)
		inst := newCopy("web.e1", h)
		na, va := newGrantCopies(inst)
		// A hostwatch whose cache shows the Host gone, and its copies
		// without the computelet's hold, which the computelet has put on since.
		r := &hostwatch.Reconciler{
			Client:         staleCache{Client: pool, goneHost: h},
			APIReader:      pool,
			LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace,
			Config:         graceOf(grace),
		}
		By("releasing nothing while the apiserver still has the Host")
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: h}})
		Expect(err).NotTo(HaveOccurred())
		for _, obj := range []client.Object{inst, na, va} {
			Expect(finalizersOf(Default, obj)).To(ConsistOf(runtimev1alpha1.FinalizerComputelet), "%s: held while its Host is there", obj.GetName())
		}

		By("deleting the Host on the server")
		Expect(pool.Delete(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h}})).To(Succeed())
		_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: h}})
		Expect(err).NotTo(HaveOccurred())
		released(Default, va)
		brokerReleases(inst, na)
		_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: h}})
		Expect(err).NotTo(HaveOccurred())
		released(Default, inst)
		released(Default, na)
	})

	// The cell answers a release it cannot decide on now (its election
	// Lease read failed, or its renewal expired) with a retryable status,
	// and a write of a deposed tenure with a fencing refusal: neither is a
	// copy the cell will not release (B7.4a review, Important 1).
	for _, tc := range []struct {
		name   string
		answer error
	}{
		{"an unreadable election Lease", fencingtoken.Retry(errors.New("the cell could not read the election Lease: retry later"))},
		{"an expired election Lease", fencingtoken.Retry(fmt.Errorf("%w at 12:00", fencingtoken.ErrExpired))},
		{"a stale token", fencingtoken.Refusal(runtimev1alpha1.Resource("volumeattachments"), "web.e1.data",
			fmt.Errorf("%w: the election Lease is held by %q since transition %d", fencingtoken.ErrStale, "other", 3))},
	} {
		It("retries a grant copy's release the cell answers with "+tc.name+", and keeps the instance held until it went", func() {
			h := newHost("f")
			inst := newCopy("web.e1", h)
			va, other := newVolumeCopy(inst, "data"), newVolumeCopy(inst, "other")
			// A hostwatch that sees the Host gone (the suite's own does not:
			// the Host is there) and whose first release of va the cell answers so.
			failing := &failingRelease{Client: pool, goneHost: h, grant: va.Name, answer: tc.answer, times: 1}
			r := &hostwatch.Reconciler{Client: failing, APIReader: failing, LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace, Config: graceOf(grace)}
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: h}})
			Expect(err).To(HaveOccurred(), "the release is retried")
			Expect(finalizersOf(Default, va)).To(ConsistOf(runtimev1alpha1.FinalizerComputelet))
			Expect(finalizersOf(Default, inst)).To(ConsistOf(runtimev1alpha1.FinalizerComputelet),
				"the instance stays held, so its grant copies are found again")
			_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: h}})
			Expect(err).NotTo(HaveOccurred())
			for _, obj := range []client.Object{inst, va, other} {
				Expect(finalizersOf(Default, obj)).To(BeEmpty(), "%s released once the cell answers", obj.GetName())
			}
		})
	}
})

// staleCache reads as a cache that has seen goneHost deleted but none of the
// finalizers on the copies.
type staleCache struct {
	client.Client
	goneHost string
}

func (c staleCache) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*runtimev1alpha1.Host); ok && key.Name == c.goneHost {
		return apierrors.NewNotFound(runtimev1alpha1.Resource("hosts"), key.Name)
	}
	if err := c.Client.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	obj.SetFinalizers(nil)
	return nil
}

// emptyCache reads as a cache that has seen goneHost deleted and no instance
// copy at all.
type emptyCache struct {
	client.Client
	goneHost string
}

func (c emptyCache) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*runtimev1alpha1.Host); ok && key.Name == c.goneHost {
		return apierrors.NewNotFound(runtimev1alpha1.Resource("hosts"), key.Name)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c emptyCache) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*runtimev1alpha1.MachineInstanceList); ok {
		return nil
	}
	return c.Client.List(ctx, list, opts...)
}

func (c staleCache) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := c.Client.List(ctx, list, opts...); err != nil {
		return err
	}
	return meta.EachListItem(list, func(obj runtime.Object) error {
		obj.(client.Object).SetFinalizers(nil)
		return nil
	})
}

// failingRelease reads as a cell without goneHost, and answers the first
// times patches of the grant copy named grant with answer.
type failingRelease struct {
	client.Client
	goneHost, grant string
	answer          error
	times           int
}

func (c *failingRelease) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*runtimev1alpha1.Host); ok && key.Name == c.goneHost {
		return apierrors.NewNotFound(runtimev1alpha1.Resource("hosts"), key.Name)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c *failingRelease) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if obj.GetName() == c.grant && c.times > 0 {
		c.times--
		return c.answer
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}
