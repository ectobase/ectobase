// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// history is when one cluster's instances, grants and Fences were created and when
// they went, by resourceVersion: one order over all kinds, as one etcd counts
// it. So a spec can check afterwards what was there first, and that something
// never was. Two clusters have no common order.
type history struct {
	c    client.Client
	mu   sync.Mutex
	seen map[string]span
	err  error
}

// span is the resourceVersion an object was first created at, the one from which its
// provider had let go of it, and the one it was last deleted at, 0 for what did not
// happen yet. A grant that its provider let go of stays a moment for the bookkeeping.
type span struct{ created, released, deleted int64 }

// past is the history of central, and pastInCell that of the golden cell.
var past, pastInCell = &history{seen: map[string]span{}}, &history{seen: map[string]span{}}

func entryOf(obj client.Object, key client.ObjectKey) string { return fmt.Sprintf("%T %s", obj, key) }

// letGo reports whether obj, a grant, is deleted and its provider let go of it.
func letGo(obj client.Object) bool {
	return !obj.GetDeletionTimestamp().IsZero() &&
		!controllerutil.ContainsFinalizer(obj, storagev1alpha1.FinalizerVolumeProvider) && !controllerutil.ContainsFinalizer(obj, runtimev1alpha1.FinalizerNetworkProvider)
}

// record follows the cluster of c from now until the suite ends.
func (h *history) record(c client.WithWatch) {
	h.c = c
	ctx, cancel := context.WithCancel(context.Background())
	var done sync.WaitGroup
	for _, list := range []client.ObjectList{&runtimev1alpha1.MachineInstanceList{}, &runtimev1alpha1.NetworkAttachmentList{},
		&runtimev1alpha1.VolumeAttachmentList{}, &runtimev1alpha1.FenceList{}} {
		Expect(c.List(ctx, list)).To(Succeed())
		done.Go(func() {
			for rv := list.GetResourceVersion(); ctx.Err() == nil; {
				var err error
				if rv, err = h.follow(ctx, c, list, rv); err != nil && ctx.Err() == nil {
					h.mu.Lock()
					h.err = fmt.Errorf("following %T: %w", list, err)
					h.mu.Unlock()
					return
				}
			}
		})
	}
	DeferCleanup(func() {
		cancel()
		done.Wait()
	})
}

// follow notes what one watch of list's kind from rv shows, and returns the
// resourceVersion it got to.
func (h *history) follow(ctx context.Context, c client.WithWatch, list client.ObjectList, rv string) (string, error) {
	w, err := c.Watch(ctx, list, &client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: rv, AllowWatchBookmarks: true}})
	if err != nil {
		return rv, err
	}
	defer w.Stop()
	for ev := range w.ResultChan() {
		if ev.Type == watch.Error {
			return rv, apierrors.FromObject(ev.Object)
		}
		obj, ok := ev.Object.(client.Object)
		if !ok {
			return rv, fmt.Errorf("a watch event of %T", ev.Object)
		}
		rv = obj.GetResourceVersion()
		at, err := strconv.ParseInt(rv, 10, 64)
		if err != nil {
			return rv, err
		}
		h.mu.Lock()
		s := h.seen[entryOf(obj, client.ObjectKeyFromObject(obj))]
		switch ev.Type {
		case watch.Added:
			if s.created == 0 {
				s.created = at
			}
			s.released, s.deleted = 0, 0
		case watch.Modified:
			if s.released == 0 && letGo(obj) {
				s.released = at
			}
		case watch.Deleted:
			s.deleted = at
			if s.released == 0 {
				s.released = at
			}
		}
		if ev.Type != watch.Bookmark {
			h.seen[entryOf(obj, client.ObjectKeyFromObject(obj))] = s
		}
		h.mu.Unlock()
	}
	return rv, nil
}

// of returns the span of the object of obj's kind at key.
func (h *history) of(g Gomega, obj client.Object, key client.ObjectKey) span {
	h.mu.Lock()
	defer h.mu.Unlock()
	g.Expect(h.err).NotTo(HaveOccurred())
	return h.seen[entryOf(obj, key)]
}

// grantsOf returns the spans of every grant that the epoch at of a Machine ever
// had, by name.
func (h *history) grantsOf(at client.ObjectKey) map[string]span {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := map[string]span{}
	for _, kind := range []client.Object{&runtimev1alpha1.NetworkAttachment{}, &runtimev1alpha1.VolumeAttachment{}} {
		prefix := entryOf(kind, at) + "."
		for entry, s := range h.seen {
			if strings.HasPrefix(entry, prefix) {
				out[entry] = s
			}
		}
	}
	return out
}

// expectReleased checks that the assignment of m at epoch from ended by its cell's
// release: it never had a Fence, and it let go of everything before the one at next had
// anything. (A move makes an instance earlier, to hold a place.)
func expectReleased(m *computev1alpha1.Machine, from, next int64) {
	GinkgoHelper()
	past.expectEndedBefore(m, from, next)
	past.expectNoFence(m, from)
}

// expectRunReleased checks that run n of m, in the golden cell, ended by its host's
// release: neither the cell nor central ever had a Fence of it, and it let go of
// everything before the run after it had anything, so that no host was ever to run that
// one beside it.
func expectRunReleased(m *computev1alpha1.Machine, n int64) {
	GinkgoHelper()
	pastInCell.expectEndedBefore(m, runEpoch(n), runEpoch(n+1))
	pastInCell.expectNoFence(m, runEpoch(n))
	past.expectNoFence(m, 1)
}

// expectEndedBefore checks that the epoch from of m let go of everything before next had
// anything, whether it was released or cut off.
func (h *history) expectEndedBefore(m *computev1alpha1.Machine, from, next int64) {
	GinkgoHelper()
	at := func(epoch int64) client.ObjectKey {
		return client.ObjectKey{Namespace: m.Namespace, Name: fmt.Sprintf("%s.e%d", m.Name, epoch)}
	}
	Eventually(func(g Gomega) {
		var began int64
		for _, s := range h.grantsOf(at(next)) {
			if began == 0 || s.created < began {
				began = s.created
			}
		}
		g.Expect(began).NotTo(BeZero(), "epoch %d never had a grant", next)
		grants := h.grantsOf(at(from))
		g.Expect(grants).To(HaveLen(len(m.Spec.Interfaces)+len(m.Spec.Volumes)), "the grants of epoch %d", from)
		for name, s := range grants {
			g.Expect(s.released).NotTo(BeZero(), "the provider still has %s", name)
			g.Expect(s.released).To(BeNumerically("<", began), "the provider let go of %s only after epoch %d had a grant", name, next)
			g.Expect(s.deleted).NotTo(BeZero(), "%s is still there", name)
		}
		g.Expect(h.of(g, &runtimev1alpha1.MachineInstance{}, at(from)).deleted).NotTo(BeZero(), "the instance of epoch %d is still there", from)
	}).Should(Succeed())
}

// expectNoFence checks that the epoch of m never had a Fence.
func (h *history) expectNoFence(m *computev1alpha1.Machine, epoch int64) {
	GinkgoHelper()
	at := client.ObjectKey{Namespace: m.Namespace, Name: fmt.Sprintf("%s.e%d", m.Name, epoch)}
	// The history may not show the latest one yet, so the cluster is read too.
	Expect(h.c.Get(context.Background(), at, &runtimev1alpha1.Fence{})).To(Satisfy(apierrors.IsNotFound), "epoch %d is fenced", epoch)
	Expect(h.of(Default, &runtimev1alpha1.Fence{}, at).created).To(BeZero(), "epoch %d was fenced", epoch)
}

// expectNothingFenced checks that nothing of m, whose runs so far are those up to n in
// the golden cell, was ever fenced, that neither backend was asked for a Fence, of vol,
// m's volume (expectNoRunFenced), or of an interface of m, and that nobody is excluded
// from vol: a planned move leaves nothing behind.
func expectNothingFenced(m *computev1alpha1.Machine, vol *storagev1alpha1.Volume, n int64) {
	GinkgoHelper()
	past.expectNoFence(m, 1)
	for i := int64(1); i <= n; i++ {
		pastInCell.expectNoFence(m, runEpoch(i))
	}
	Expect(network.Fenced()).NotTo(ContainElement(HaveField("Subject.MachineId", string(m.UID))), "the network backend was asked to fence the Machine")
	expectNoRunFenced(storage.Backend, vol)
	Expect(storage.Backend.Exclusions(string(vol.UID))).To(BeEmpty(), "the backend excludes a client of the volume")
}

// expectNoRunFenced checks that the epochs of vol that backend takes no more end with a
// whole range that central gave a cell, and that no grant in central is of one of them. The
// release of a range ends it at the backend up to its last epoch, and the backend refuses
// that while a client is left (EndedDelegation). The Fence of a run ends within the range.
// Central's Fence of a range ends with it too: that there was none is for the caller to
// check, as is that nobody is excluded.
func expectNoRunFenced(backend *fake.VolumeRuntime, vol *storagev1alpha1.Volume) {
	GinkgoHelper()
	over := backend.FencedUpTo(string(vol.UID))
	Expect(over%(1+runtimev1alpha1.DelegatedEpochs)).To(BeZero(), "the backend was asked to fence Volume %s up to epoch %d, within a range", vol.Name, over)
	grants := &runtimev1alpha1.VolumeAttachmentList{}
	Expect(central.List(context.Background(), grants, client.InNamespace(vol.Namespace), client.MatchingLabels{storagev1alpha1.LabelVolumeUID: string(vol.UID)})).To(Succeed())
	for _, g := range grants.Items {
		if g.DeletionTimestamp.IsZero() {
			Expect(g.Spec.Epoch).To(BeNumerically(">", over), "the backend takes no epoch of grant %s any more", g.Name)
		}
	}
}
