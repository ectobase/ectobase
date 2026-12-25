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

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// history is when central's instances, grants and Fences were created and when
// they went, by resourceVersion: one order over all kinds, as one etcd counts
// it. So a spec can check afterwards what was there first, and that something
// never was.
type history struct {
	mu   sync.Mutex
	seen map[string]span
	err  error
}

// span is the resourceVersion an object was first created at, and the one it
// was last deleted at, 0 while it is there.
type span struct{ created, deleted int64 }

// past is the history of the suite.
var past = &history{seen: map[string]span{}}

func entryOf(obj client.Object, key client.ObjectKey) string { return fmt.Sprintf("%T %s", obj, key) }

// record follows central from now until the suite ends.
func (h *history) record(c client.WithWatch) {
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
			s.deleted = 0
		case watch.Deleted:
			s.deleted = at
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

// expectReleased checks that the epoch from of m ended by its host's release:
// it never had a Fence, its instance and its grants are gone, and every one of
// the grants was gone before the epoch next first had a grant, so that no host
// was ever to run next beside from. (A move makes the next instance earlier, to
// hold a place.)
func expectReleased(m *computev1alpha1.Machine, from, next int64) {
	GinkgoHelper()
	expectEndedBefore(m, from, next)
	expectNoFence(m, from)
}

// expectEndedBefore checks that the epoch from of m let go of everything before next had
// anything, whether it was released or cut off.
func expectEndedBefore(m *computev1alpha1.Machine, from, next int64) {
	GinkgoHelper()
	at := func(epoch int64) client.ObjectKey {
		return client.ObjectKey{Namespace: m.Namespace, Name: fmt.Sprintf("%s.e%d", m.Name, epoch)}
	}
	Eventually(func(g Gomega) {
		var began int64
		for _, s := range past.grantsOf(at(next)) {
			if began == 0 || s.created < began {
				began = s.created
			}
		}
		g.Expect(began).NotTo(BeZero(), "epoch %d never had a grant", next)
		grants := past.grantsOf(at(from))
		g.Expect(grants).To(HaveLen(len(m.Spec.Interfaces)+volumeGrants(m)), "the grants of epoch %d", from)
		for name, s := range grants {
			g.Expect(s.deleted).NotTo(BeZero(), "%s is still there", name)
			g.Expect(s.deleted).To(BeNumerically("<", began), "%s went only after epoch %d had a grant", name, next)
		}
		g.Expect(past.of(g, &runtimev1alpha1.MachineInstance{}, at(from)).deleted).NotTo(BeZero(), "the instance of epoch %d is still there", from)
	}).Should(Succeed())
}

// expectNoFence checks that the epoch of m never had a Fence. The history may
// not show the latest one yet, so central is read too.
func expectNoFence(m *computev1alpha1.Machine, epoch int64) {
	GinkgoHelper()
	at := client.ObjectKey{Namespace: m.Namespace, Name: fmt.Sprintf("%s.e%d", m.Name, epoch)}
	Expect(central.Get(context.Background(), at, &runtimev1alpha1.Fence{})).To(Satisfy(apierrors.IsNotFound), "epoch %d is fenced", epoch)
	Expect(past.of(Default, &runtimev1alpha1.Fence{}, at).created).To(BeZero(), "epoch %d was fenced", epoch)
}

// volumeGrants is how many volumes of m have a grant.
func volumeGrants(m *computev1alpha1.Machine) int {
	n := 0
	for _, v := range m.Spec.Volumes {
		if v.VolumeRef != nil {
			n++
		}
	}
	return n
}

// expectNothingFenced checks that nothing of m, whose epochs so far are those up
// to epoch, was ever fenced, that neither backend was asked for a Fence, of vol,
// m's volume, or of an interface of m, and that nobody is excluded from vol: a
// planned move leaves nothing behind.
func expectNothingFenced(m *computev1alpha1.Machine, vol *storagev1alpha1.Volume, epoch int64) {
	GinkgoHelper()
	for e := int64(1); e <= epoch; e++ {
		expectNoFence(m, e)
	}
	Expect(network.Fenced()).NotTo(ContainElement(HaveField("Subject.MachineId", string(m.UID))), "the network backend was asked to fence the Machine")
	Expect(storage.Backend.FencedUpTo(string(vol.UID))).To(BeZero(), "the backend was asked to fence the volume")
	Expect(storage.Backend.Exclusions(string(vol.UID))).To(BeEmpty(), "the backend excludes a client of the volume")
}
