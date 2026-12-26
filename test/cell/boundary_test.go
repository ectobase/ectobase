// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	"github.com/ectobase/ectobase/client-go/informers/externalversions"
	"github.com/ectobase/ectobase/internal/fence"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const hostSel = runtimev1alpha1.LabelHost + "="

func hostClient(h string) *versioned.Clientset {
	return versioned.NewForConfigOrDie(cell.HostConfig(h))
}

// bindInstance creates the execution of machine, or rebinds it, to host, as the host
// scheduler does: through a reservation on the host's record (testenv.Bind), the
// binding's spec.hostRef and host label in one write. The instance is called
// testenv.ExecutionName(machine): <machine>.e2.
func bindInstance(ctx context.Context, ns, machine, host string) *runtimev1alpha1.MachineInstance {
	return bindInstanceIn(ctx, admin, ns, machine, host)
}

// bindInstanceIn is bindInstance with the cell admin client admin.
func bindInstanceIn(ctx context.Context, admin client.Client, ns, machine, host string) *runtimev1alpha1.MachineInstance {
	inst := &runtimev1alpha1.MachineInstance{}
	err := admin.Get(ctx, client.ObjectKey{Namespace: ns, Name: testenv.ExecutionName(machine)}, inst)
	if apierrors.IsNotFound(err) {
		// Instances are never created bound: create it unbound, then bind.
		inst = &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: machine},
				Class: runtimev1alpha1.InstanceClass{Name: "small"}}}
		Expect(testenv.CreateExecution(ctx, admin, inst)).To(Succeed())
	} else {
		Expect(err).NotTo(HaveOccurred())
	}
	if inst.Spec.HostRef != nil && inst.Spec.HostRef.Name == host {
		return inst
	}
	// A rebind is an unbind, then a bind: the cell refuses spec.hostRef
	// moving from one host to another in one write (the binding invariant).
	if inst.Spec.HostRef != nil {
		inst.Spec.HostRef = nil
		delete(inst.Labels, runtimev1alpha1.LabelHost)
		Expect(admin.Update(ctx, inst)).To(Succeed())
	}
	if host == "" {
		return inst
	}
	hostUIDIn(ctx, admin, host)
	Expect(testenv.Bind(ctx, admin, inst, host)).To(Succeed())
	return inst
}

// hostUIDIn is the UID of Host host as admin reads it, admin creating it
// first if there is none: a copy is bound to a Host
// incarnation, and only that incarnation's hypervisor holds it (F-add).
func hostUIDIn(ctx context.Context, admin client.Client, host string) types.UID {
	h := &runtimev1alpha1.Host{}
	if err := admin.Get(ctx, client.ObjectKey{Name: host}, h); err != nil {
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%v", err)
		h = &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: host},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")}}}
		if err := admin.Create(ctx, h); apierrors.IsAlreadyExists(err) {
			Expect(admin.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
		} else {
			Expect(err).NotTo(HaveOccurred())
		}
	}
	return h.UID
}

// grantFor creates the NetworkAttachment <inst>.<iface>, owned (controller)
// by inst and labelled host, with the host-uid annotation inst'"'"'s binding
// names (or, if inst is not bound to host, host'"'"'s current UID).
func grantFor(ctx context.Context, inst *runtimev1alpha1.MachineInstance, host, iface string) *runtimev1alpha1.NetworkAttachment {
	return grantForIn(ctx, admin, inst, host, iface)
}

// grantForIn is grantFor with the cell admin client admin. The grant is Ready: the cell
// reserves no host for an execution with one that is not.
func grantForIn(ctx context.Context, admin client.Client, inst *runtimev1alpha1.MachineInstance, host, iface string) *runtimev1alpha1.NetworkAttachment {
	uid := hostUIDIn(ctx, admin, host)
	if ref := inst.Spec.HostRef; ref != nil && ref.Name == host {
		uid = ref.UID
	}
	na := &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: inst.Namespace, Name: inst.Name + "." + iface,
		Labels:      map[string]string{runtimev1alpha1.LabelHost: host},
		Annotations: map[string]string{runtimev1alpha1.AnnotationHostUID: string(uid)},
		OwnerReferences: []metav1.OwnerReference{{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance",
			Name: inst.Name, UID: inst.UID, Controller: ptr.To(true)}}},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", InstanceName: inst.Name, InstanceUID: inst.UID, Interface: iface, PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn", UID: "plugin-uid"}, Epoch: inst.Spec.Epoch, Mode: runtimev1alpha1.GrantModeActive}}
	Expect(testenv.CreateGrant(ctx, admin, na)).To(Succeed())
	na.Status.Phase = runtimev1alpha1.GrantPhaseReady
	Expect(admin.Status().Update(ctx, na)).To(Succeed())
	return na
}

// collect reads w until it closes (true) or d passes (false).
func collect(w watch.Interface, d time.Duration) ([]watch.Event, bool) {
	var evs []watch.Event
	t := time.After(d)
	for {
		select {
		case ev, ok := <-w.ResultChan():
			if !ok {
				return evs, true
			}
			evs = append(evs, ev)
		case <-t:
			w.Stop()
			return evs, false
		}
	}
}

var _ = Describe("the resource boundary", func() {
	var ns string
	BeforeEach(func() { ns = "ecto-" + uuidShort() })

	It("shows a host only what it is bound to, by hostRef and owner UID (§8.2)", func(ctx SpecContext) {
		mine := bindInstance(ctx, ns, "mine", "a")
		// A stale label: theirs.e2.eth1 labelled a while its owner was bound
		// to a, the owner then rebound to b (the cell labels a grant copy
		// only for its owner's current binding).
		theirs := bindInstance(ctx, ns, "theirs", "a")
		grantFor(ctx, theirs, "a", "eth1")
		theirs = bindInstance(ctx, ns, "theirs", "b")
		target := bindInstance(ctx, ns, "target", "")
		target.Spec.TargetHostRef = &runtimev1alpha1.LocalObjectReference{Name: "a"}
		Expect(admin.Update(ctx, target)).To(Succeed())
		grantFor(ctx, mine, "a", "eth0")
		grantFor(ctx, theirs, "b", "eth0")

		a := hostClient("a").RuntimeV1alpha1()
		_, err := a.MachineInstances(ns).Get(ctx, "mine.e2", metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		for _, n := range []string{"theirs.e2", "target.e2"} {
			_, err = a.MachineInstances(ns).Get(ctx, n, metav1.GetOptions{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%s: %v", n, err)
		}
		_, err = a.NetworkAttachments(ns).Get(ctx, "theirs.e2.eth0", metav1.GetOptions{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "B's grant: %v", err)

		for _, sel := range []string{"", runtimev1alpha1.LabelHost + " in (a, b)", runtimev1alpha1.LabelHost + "!=b", hostSel + "b"} {
			_, err = a.NetworkAttachments(ns).List(ctx, metav1.ListOptions{LabelSelector: sel})
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "selector %q: %v", sel, err)
		}
		list, err := a.NetworkAttachments(ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		Expect(list.Items).To(ConsistOf(HaveField("Name", "mine.e2.eth0")), "the grant labelled a but owned by B's instance is filtered")
	})

	It("does not transfer an old UID's access to a replacement with the same name (§8.2)", func(ctx SpecContext) {
		old := bindInstance(ctx, ns, "web", "a")
		grantFor(ctx, old, "a", "eth0")
		Expect(admin.Delete(ctx, old)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(admin.Get(ctx, client.ObjectKeyFromObject(old), &runtimev1alpha1.MachineInstance{}))
		}).Should(BeTrue())
		Expect(testenv.Release(ctx, admin, old, "a")).To(Succeed()) // no scheduler runs here
		bindInstance(ctx, ns, "web", "a")                           // new UID, bound to a again

		a := hostClient("a").RuntimeV1alpha1()
		_, err := a.NetworkAttachments(ns).Get(ctx, "web.e2.eth0", metav1.GetOptions{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%v", err)
		list, err := a.NetworkAttachments(ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		Expect(list.Items).To(BeEmpty())
	})

	It("answers a watch resumed from before a reassignment with 410 Gone and never discloses history (§8.2)", func(ctx SpecContext) {
		inst := bindInstance(ctx, ns, "web", "a")
		grantFor(ctx, inst, "a", "eth0")
		a := hostClient("a").RuntimeV1alpha1().NetworkAttachments(ns)
		list, err := a.List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		from := list.ResourceVersion

		bindInstance(ctx, ns, "web", "b") // rebound; the grant is unchanged
		g := &runtimev1alpha1.NetworkAttachment{}
		Expect(admin.Get(ctx, client.ObjectKey{Namespace: ns, Name: "web.e2.eth0"}, g)).To(Succeed())
		g.Annotations["touched"] = "after-rebind" // a later change the old host must not see
		Expect(admin.Update(ctx, g)).To(Succeed())

		var seen []watch.Event
		Eventually(func() error {
			w, err := a.Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a", ResourceVersion: from, AllowWatchBookmarks: true})
			if err != nil {
				return err
			}
			evs, _ := collect(w, time.Second)
			seen = append(seen, evs...)
			return nil
		}).Should(Satisfy(apierrors.IsResourceExpired))
		for _, ev := range seen {
			if na, ok := ev.Object.(*runtimev1alpha1.NetworkAttachment); ok {
				Expect(na.Annotations).NotTo(HaveKey("touched"), "historical or current disclosure after the rebind")
				Expect(ev.Type).NotTo(Equal(watch.Deleted), "no synthetic deletion")
			}
		}

		By("a resume from after the rebind: no revocation since, so it resumes (§10a.2)")
		list, err = hostClient("b").RuntimeV1alpha1().NetworkAttachments(ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + "b"})
		Expect(err).NotTo(HaveOccurred())
		w, err := hostClient("b").RuntimeV1alpha1().NetworkAttachments(ns).Watch(ctx,
			metav1.ListOptions{LabelSelector: hostSel + "b", ResourceVersion: list.ResourceVersion})
		Expect(err).NotTo(HaveOccurred())
		w.Stop()
		w, err = hostClient("a").RuntimeV1alpha1().NetworkAttachments(ns).Watch(ctx,
			metav1.ListOptions{LabelSelector: hostSel + "a", ResourceVersion: list.ResourceVersion})
		Expect(err).NotTo(HaveOccurred(), "a resume of a from after its revocation is allowed too: its relist dropped the grant")
		w.Stop()
	})

	It("answers a watch resumed from after etcd's current revision with 410 Gone: a reassignment before it would not end it", func(ctx SpecContext) {
		inst := bindInstance(ctx, ns, "web", "a")
		g := grantFor(ctx, inst, "a", "eth0")
		a := hostClient("a").RuntimeV1alpha1().NetworkAttachments(ns)
		list, err := a.List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		now, err := strconv.ParseUint(list.ResourceVersion, 10, 64)
		Expect(err).NotTo(HaveOccurred())
		future := now + 40 // every change below commits within it
		w, err := a.Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a", ResourceVersion: strconv.FormatUint(future, 10), AllowWatchBookmarks: true})
		var seen []watch.Event
		done := make(chan struct{})
		if err == nil {
			go func() {
				defer close(done)
				seen, _ = collect(w, 5*time.Second)
			}()
		} else {
			close(done)
		}

		bindInstance(ctx, ns, "web", "b") // rebound before future; the grant is unchanged
		var at uint64
		for i := 0; at <= future; i++ {
			// Later changes the old host must not see.
			at = fence.ResourceVersion(annotate(ctx, admin, g, "touched", strconv.Itoa(i)))
		}
		<-done
		for _, ev := range seen {
			if na, ok := ev.Object.(*runtimev1alpha1.NetworkAttachment); ok {
				Expect(na.Annotations).NotTo(HaveKey("touched"), "a disclosure after the rebind")
			}
		}
		Expect(apierrors.IsResourceExpired(err) || apierrors.IsGone(err)).To(BeTrue(), "a resume from after etcd's current revision: %v", err)
	})

	It("closes the previous host's watch when the owner is rebound with the grant unchanged; its relist drops the grant (§8.2)", func(ctx SpecContext) {
		inst := bindInstance(ctx, ns, "web", "a")
		grantFor(ctx, inst, "a", "eth0")
		f := externalversions.NewSharedInformerFactoryWithOptions(hostClient("a"), 0, externalversions.WithNamespace(ns),
			externalversions.WithTweakListOptions(func(o *metav1.ListOptions) { o.LabelSelector = hostSel + "a" }))
		inf := f.Runtime().V1alpha1().NetworkAttachments().Informer()
		var mu sync.Mutex
		var deleted []string
		_, err := inf.AddEventHandler(cache.ResourceEventHandlerFuncs{DeleteFunc: func(o any) {
			if t, ok := o.(cache.DeletedFinalStateUnknown); ok {
				o = t.Obj
			}
			mu.Lock()
			deleted = append(deleted, o.(*runtimev1alpha1.NetworkAttachment).Name)
			mu.Unlock()
		}})
		Expect(err).NotTo(HaveOccurred())
		ictx, cancel := context.WithCancel(ctx)
		defer cancel()
		f.Start(ictx.Done())
		Eventually(inf.HasSynced).Should(BeTrue())
		Expect(inf.GetStore().ListKeys()).To(ConsistOf(ns + "/web.e2.eth0"))

		bindInstance(ctx, ns, "web", "b")
		Eventually(inf.GetStore().ListKeys).Should(BeEmpty())
		Eventually(func() []string { mu.Lock(); defer mu.Unlock(); return deleted }).Should(ConsistOf("web.e2.eth0"),
			"the informer emitted the deletion from its own cache")
		Consistently(inf.GetStore().ListKeys, 2*time.Second).Should(BeEmpty())
	})

	It("ends a host's instance watch when the instance is unbound, without a DELETED event (§4.5)", func(ctx SpecContext) {
		bindInstance(ctx, ns, "web", "a")
		a := hostClient("a").RuntimeV1alpha1().MachineInstances(ns)
		list, err := a.List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		// A watch from "" starts from current state: no resume.
		w, err := a.Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		bindInstance(ctx, ns, "web", "")
		evs, closed := collect(w, 10*time.Second)
		Expect(closed).To(BeTrue())
		for _, ev := range evs {
			Expect(ev.Type).NotTo(Equal(watch.Deleted))
		}
		_, err = a.Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a", ResourceVersion: list.ResourceVersion})
		Expect(apierrors.IsResourceExpired(err)).To(BeTrue(), "%v", err)
	})

	It("forwards the genuine deletion of a host's instance and grant copy, and keeps its watches open (§10a.2)", func(ctx SpecContext) {
		inst := bindInstance(ctx, ns, "web", "a")
		g := grantFor(ctx, inst, "a", "eth0")
		a := hostClient("a").RuntimeV1alpha1()
		wi, err := a.MachineInstances(ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		defer wi.Stop()
		wg, err := a.NetworkAttachments(ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		defer wg.Stop()

		Expect(admin.Delete(ctx, inst)).To(Succeed())
		Expect(testenv.ReleaseGrant(ctx, admin, g)).To(Succeed()) // its owner is gone: still the host's to see go
		for _, w := range []watch.Interface{wi, wg} {
			var ev watch.Event
			Eventually(func() watch.EventType {
				Eventually(w.ResultChan()).WithTimeout(10 * time.Second).Should(Receive(&ev))
				return ev.Type
			}).WithTimeout(20*time.Second).Should(Equal(watch.Deleted), "the initial events, then the deletion")
			Expect(ev.Object.(client.Object).GetName()).To(HavePrefix("web.e2"))
			Consistently(w.ResultChan(), time.Second).ShouldNot(BeClosed(), "a deletion is no revocation")
		}
	})

	It("lets a host's informer see a new binding promptly after deletions: no backoff (§10a.2)", func(ctx SpecContext) {
		f := externalversions.NewSharedInformerFactoryWithOptions(hostClient("lag"), 0, externalversions.WithNamespace(ns),
			externalversions.WithTweakListOptions(func(o *metav1.ListOptions) { o.LabelSelector = hostSel + "lag" }))
		inf := f.Runtime().V1alpha1().MachineInstances().Informer()
		ictx, cancel := context.WithCancel(ctx)
		defer cancel()
		f.Start(ictx.Done())
		Eventually(inf.HasSynced).Should(BeTrue())
		// Before the fix (never resume, §10a.2 as first decided), the lag
		// grew with every close: 0.03, 1.3, 2.0, 5.2, 8.1, 18, 36, 38 s.
		for i := range 8 {
			name := fmt.Sprintf("i%d", i)
			start := time.Now()
			inst := bindInstance(ctx, ns, name, "lag")
			Eventually(func() bool { _, ok, _ := inf.GetStore().GetByKey(ns + "/" + inst.Name); return ok }).
				WithTimeout(time.Minute).WithPolling(20 * time.Millisecond).Should(BeTrue())
			lag := time.Since(start)
			GinkgoWriter.Printf("binding %d seen after %v\n", i, lag)
			Expect(lag).To(BeNumerically("<", 2*time.Second), "binding %d", i)
			Expect(admin.Delete(ctx, inst)).To(Succeed())
			Eventually(func() bool { _, ok, _ := inf.GetStore().GetByKey(ns + "/" + inst.Name); return ok }).Should(BeFalse())
		}
	})

	It("refuses a host's writes outside its binding", func(ctx SpecContext) {
		bindInstance(ctx, ns, "theirs", "b")
		mine := bindInstance(ctx, ns, "mine", "a")
		a := hostClient("a").RuntimeV1alpha1().MachineInstances(ns)
		theirs, err := hostClient("b").RuntimeV1alpha1().MachineInstances(ns).Get(ctx, "theirs.e2", metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		_, err = a.UpdateStatus(ctx, theirs, metav1.UpdateOptions{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%v", err)
		err = a.Delete(ctx, mine.Name, metav1.DeleteOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
	})

	// Found at the checkpoint: the store applies a patch, checks preconditions
	// and the resourceVersion before its update validation runs, so a guard
	// that sits only in the update validation answers differently depending
	// on the content of an object the host must not see.
	It("answers a host's write to another host's object NotFound, whatever the request asserts about it", func(ctx SpecContext) {
		theirs := bindInstance(ctx, ns, "theirs", "b")
		a := hostClient("a").RuntimeV1alpha1().MachineInstances(ns)
		code := func(err error) int32 {
			GinkgoHelper()
			Expect(err).To(HaveOccurred())
			var s apierrors.APIStatus
			Expect(errors.As(err, &s)).To(BeTrue(), "%v", err)
			Expect(s.Status().Message).NotTo(ContainSubstring(string(theirs.UID)), "the object's UID in the error")
			return s.Status().Code
		}
		test := func(value string) error {
			_, err := a.Patch(ctx, theirs.Name, types.JSONPatchType,
				[]byte(`[{"op":"test","path":"/spec/hostRef/name","value":"`+value+`"}]`), metav1.PatchOptions{})
			return err
		}
		Expect(code(test("b"))).To(BeEquivalentTo(http.StatusNotFound), "a JSON patch test that holds")
		Expect(code(test("x"))).To(BeEquivalentTo(http.StatusNotFound), "a JSON patch test that fails")

		stale := theirs.DeepCopy()
		stale.ResourceVersion = "1"
		_, err := a.Update(ctx, stale, metav1.UpdateOptions{})
		Expect(code(err)).To(BeEquivalentTo(http.StatusNotFound), "an update with a stale resourceVersion")
		otherUID := theirs.DeepCopy()
		otherUID.UID = "00000000-0000-0000-0000-000000000000"
		_, err = a.Update(ctx, otherUID, metav1.UpdateOptions{})
		Expect(code(err)).To(BeEquivalentTo(http.StatusNotFound), "an update with another UID")

		apply := func(name string) error {
			_, err := a.Patch(ctx, name, types.ApplyPatchType, []byte(`{"apiVersion":"runtime.ectobase.dev/v1alpha1","kind":"MachineInstance",`+
				`"metadata":{"name":"`+name+`","namespace":"`+ns+`"}}`), metav1.PatchOptions{FieldManager: "computelet"})
			return err
		}
		Expect(code(apply(theirs.Name))).To(Equal(code(apply("absent.e2"))), "an apply to an existing and to an absent instance")
	})

	// The store validates an object that an apply would create before it asks whether it may
	// be created: the answer for a name that is not there must not hang on what was sent.
	It("answers an apply NotFound for another host's object and for none, however invalid the object", func(ctx SpecContext) {
		theirs := bindInstance(ctx, ns, "theirs", "b")
		grant := grantFor(ctx, theirs, "b", "eth0")
		a := hostClient("a").RuntimeV1alpha1().RESTClient()
		for _, w := range []struct{ kind, resource, exists, body string }{
			{"MachineInstance", "machineinstances", theirs.Name, `"spec":{}`},
			{"MachineInstance", "machineinstances", theirs.Name, `"spec":{"role":"Nobody"}`},
			{"MachineInstance", "machineinstances", theirs.Name, `"spec":{"power":"Half"}`},
			{"NetworkAttachment", "networkattachments", grant.Name, `"spec":{}`},
			{"NetworkAttachment", "networkattachments", grant.Name, `"spec":{"epoch":-1,"mode":"Nobody"}`},
			{"VolumeAttachment", "volumeattachments", "", `"spec":{}`},
			{"VolumeAttachment", "volumeattachments", "", `"spec":{"epoch":-1,"mode":"Nobody"}`},
		} {
			for _, name := range []string{w.exists, "absent.e2"} {
				if name == "" {
					continue
				}
				err := a.Patch(types.ApplyPatchType).Namespace(ns).Resource(w.resource).Name(name).Param("fieldManager", "computelet").
					Body([]byte(`{"apiVersion":"runtime.ectobase.dev/v1alpha1","kind":"` + w.kind + `","metadata":{"name":"` + name + `","namespace":"` + ns + `"},` + w.body + `}`)).
					Do(ctx).Error()
				Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%s %s with %s: %v", w.resource, name, w.body, err)
			}
		}
	})

	// Found at the checkpoint: the scope check of the new object looked the
	// instance up in storage, so it judged the stored (old) binding.
	It("refuses a host's change that moves its own instance or grant out of its scope", func(ctx SpecContext) {
		mine := bindInstance(ctx, ns, "mine", "a")
		grantFor(ctx, mine, "a", "eth0")
		a := hostClient("a").RuntimeV1alpha1()
		for _, patch := range []string{`{"spec":{"hostRef":{"name":"b"}}}`, `{"spec":{"hostRef":null}}`} {
			_, err := a.MachineInstances(ns).Patch(ctx, mine.Name, types.MergePatchType, []byte(patch), metav1.PatchOptions{})
			// A move of a bound instance is invalid for every writer (B-frozen);
			// an unbind is the host's to make for no instance.
			Expect(apierrors.IsForbidden(err) || apierrors.IsInvalid(err)).To(BeTrue(), "%s: %v", patch, err)
		}
		_, err := a.NetworkAttachments(ns).Patch(ctx, "mine.e2.eth0", types.MergePatchType,
			[]byte(`{"metadata":{"labels":{"`+runtimev1alpha1.LabelHost+`":"b"}}}`), metav1.PatchOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "grant relabelled: %v", err)
		got := &runtimev1alpha1.MachineInstance{}
		Expect(admin.Get(ctx, client.ObjectKeyFromObject(mine), got)).To(Succeed())
		Expect(got.Spec.HostRef).To(HaveField("Name", "a"))
	})

	It("lets a host register itself by apply, and only itself", func(ctx SpecContext) {
		h := "reg-" + uuidShort()
		hosts := hostClient(h).RuntimeV1alpha1().Hosts()
		apply := func(name, cpu string) error {
			_, err := hosts.Patch(ctx, name, types.ApplyPatchType, []byte(`{"apiVersion":"runtime.ectobase.dev/v1alpha1","kind":"Host",`+
				`"metadata":{"name":"`+name+`"},`+
				`"spec":{"resources":{"cpu":"`+cpu+`","memory":"8Gi"}}}`), metav1.PatchOptions{FieldManager: "computelet"})
			return err
		}
		Expect(apply(h, "4")).To(Succeed(), "create by apply")
		Expect(apply(h, "8")).To(Succeed(), "update by apply")
		err := apply("other-"+h, "4")
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "another host's name (the Host authorizer): %v", err)
	})

	It("lets an informer on watch-list follow a rebind without a relist loop (§10a.2)", func(ctx SpecContext) {
		inst := bindInstance(ctx, ns, "web", "a")
		grantFor(ctx, inst, "a", "eth0")
		var watches, watchLists atomic.Int64
		cfg := cell.HostConfig("a")
		cfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
			return roundTripperFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Query().Get("watch") == "true" || r.URL.Query().Get("watch") == "1" {
					watches.Add(1)
					if r.URL.Query().Get("sendInitialEvents") == "true" {
						watchLists.Add(1)
					}
				}
				return rt.RoundTrip(r)
			})
		}
		f := externalversions.NewSharedInformerFactoryWithOptions(versioned.NewForConfigOrDie(cfg), 0, externalversions.WithNamespace(ns),
			externalversions.WithTweakListOptions(func(o *metav1.ListOptions) { o.LabelSelector = hostSel + "a" }))
		inf := f.Runtime().V1alpha1().NetworkAttachments().Informer()
		ictx, cancel := context.WithCancel(ctx)
		defer cancel()
		f.Start(ictx.Done())
		Eventually(inf.GetStore().ListKeys).Should(ConsistOf(ns + "/web.e2.eth0"))

		bindInstance(ctx, ns, "web", "b")
		Eventually(inf.GetStore().ListKeys).Should(BeEmpty())
		before := watches.Load()
		Expect(before).To(BeNumerically(">=", 1), "the informer watches")
		GinkgoWriter.Printf("watch requests so far: %d (sendInitialEvents: %d)\n", before, watchLists.Load())
		Consistently(watches.Load, 3*time.Second).Should(BeNumerically("<=", before+3), "the informer does not loop on 410")
	})

	It("lets a host read, patch or delete no other host's Host or Lease", func(ctx SpecContext) {
		a := versioned.NewForConfigOrDie(cell.HostConfig("a"))
		_, err := a.RuntimeV1alpha1().Hosts().Get(ctx, "b", metav1.GetOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "Host b: %v", err)
		_, err = a.RuntimeV1alpha1().Hosts().Patch(ctx, "b", types.MergePatchType, []byte(`{"spec":{"drain":true}}`), metav1.PatchOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "patch Host b: %v", err)
		err = a.RuntimeV1alpha1().Hosts().Delete(ctx, "a", metav1.DeleteOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "delete Host a: %v", err)
		leases := kubernetes.NewForConfigOrDie(cell.HostConfig("a")).CoordinationV1().Leases(runtimev1alpha1.DefaultHostLeaseNamespace)
		_, err = leases.Patch(ctx, "b", types.MergePatchType, []byte(`{"spec":{"holderIdentity":"a"}}`), metav1.PatchOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "patch Lease b: %v", err)
		err = leases.Delete(ctx, "a", metav1.DeleteOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "delete Lease a: %v", err)
		_, err = a.RuntimeV1alpha1().Hosts().List(ctx, metav1.ListOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "list Hosts without a selector: %v", err)
		_, err = a.RuntimeV1alpha1().Hosts().List(ctx, metav1.ListOptions{FieldSelector: "metadata.name=a"})
		Expect(err).NotTo(HaveOccurred(), "list Hosts by its own name")
	})
})

// uuidShort is a short random name suffix.
func uuidShort() string { return string(uuid.NewUUID())[:8] }
