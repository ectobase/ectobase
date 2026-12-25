//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

// The names of a Machine's volume and interface.
const (
	volumeName    = "data"
	interfaceName = "eth0"
)

// on calls act with the first object of l's kind in api that match accepts,
// as soon as the API reports it. The faults that have to hit a certain moment
// use it: a poll could miss it. wait waits until act returned.
func (w *world) on(ctx context.Context, api client.WithWatch, l client.ObjectList, expected string,
	match func(client.Object) bool, act func(client.Object) error) (wait func() error, err error) {
	ctx, cancel := context.WithTimeout(ctx, w.patience)
	events, err := api.Watch(ctx, l)
	if err != nil {
		cancel()
		return nil, err
	}
	done := make(chan error, 1)
	go func() {
		defer cancel()
		defer events.Stop()
		for e := range events.ResultChan() {
			if o, ok := e.Object.(client.Object); ok && e.Type != watch.Deleted && match(o) {
				done <- act(o)
				return
			}
		}
		done <- w.unexpected(expected, errors.New("nothing of the kind"), 0)
	}()
	return func() error { return <-done }, nil
}

// entry is the entry that a HostAllocation has for the Machine m.
func (w *world) entry(o client.Object, machine string) *runtimev1alpha1.AllocationEntry {
	record, ok := o.(*runtimev1alpha1.HostAllocation)
	if !ok {
		return nil
	}
	for i, e := range record.Spec.Entries {
		if e.Instance.Namespace == w.ns && strings.HasPrefix(e.Instance.Name, machine+".e") {
			return &record.Spec.Entries[i]
		}
	}
	return nil
}

// order records in which order central, and each cell, completes Fences and creates
// instances. All kinds of one API are in one etcd, so the resource versions of two of its
// objects say which was written first.
type order struct {
	mu sync.Mutex
	// complete is when a Fence became Complete, created when an instance
	// was created.
	complete, created map[written]int64
}

// written is an object of central or of a cell.
type written struct{ where, name string }

func (w *world) record(ctx context.Context) (*order, error) {
	r := &order{complete: map[written]int64{}, created: map[written]int64{}}
	ctx, cancel := context.WithCancel(ctx)
	w.atTheEnd(func(context.Context) error { cancel(); return nil })
	apis := map[string]client.WithWatch{"central": w.central}
	for _, c := range w.cells {
		apis[c.Name()] = c.api
	}
	for where, api := range apis {
		for _, l := range []client.ObjectList{&runtimev1alpha1.FenceList{}, &runtimev1alpha1.MachineInstanceList{}} {
			events, err := api.Watch(ctx, l, client.InNamespace(w.ns))
			if err != nil {
				return nil, err
			}
			go func() {
				defer events.Stop()
				for e := range events.ResultChan() {
					if o, ok := e.Object.(client.Object); ok {
						r.see(where, e.Type, o)
					}
				}
			}()
		}
	}
	return r, nil
}

func (r *order) see(where string, event watch.EventType, o client.Object) {
	revision, err := strconv.ParseInt(o.GetResourceVersion(), 10, 64)
	if err != nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	at := written{where, o.GetName()}
	switch o := o.(type) {
	case *runtimev1alpha1.Fence:
		if _, seen := r.complete[at]; !seen && meta.IsStatusConditionTrue(o.Status.Conditions, runtimev1alpha1.ConditionComplete) {
			r.complete[at] = revision
		}
	case *runtimev1alpha1.MachineInstance:
		if event == watch.Added {
			r.created[at] = revision
		}
	}
}

// fencedFirst checks that what ended by l was fenced before the next one was made.
func (w *world) fencedFirst(ctx context.Context, r *order, l lossOfRun) error {
	where, _, look := w.fencedIn(l)
	var complete, created int64
	if err := w.await(ctx, fmt.Sprintf("in %s, the Fence %s is Complete, and the MachineInstance %s exists", where, l.fence, l.next), func() error {
		r.mu.Lock()
		defer r.mu.Unlock()
		complete, created = r.complete[written{where, l.fence}], r.created[written{where, l.next}]
		if complete == 0 || created == 0 {
			return fmt.Errorf("the Fence was Complete at resource version %d, and the instance created at %d (0 is not at all)", complete, created)
		}
		return nil
	}, look("get fences,machineinstances -o yaml")); err != nil {
		return err
	}
	if complete > created {
		return w.unexpected(fmt.Sprintf("the Fence %s is Complete before the MachineInstance %s is created: otherwise two copies of the Machine could write to its volume", l.fence, l.next),
			fmt.Errorf("the instance was created at resource version %d, and the Fence Complete at %d", created, complete), 0,
			look("get fences,machineinstances -o yaml"), "the lifecycle controller of "+where)
	}
	return nil
}

// recovered checks the Machine m after its first run ended by l: it runs for the second
// time, and everybody who has to keep the first run out confirmed that it does.
func (w *world) recovered(ctx context.Context, m *computev1alpha1.Machine, volume string, l lossOfRun) error {
	if l.reason == runtimev1alpha1.FenceReasonCellLost {
		w.newRange(m, 2, false)
	}
	if err := w.runsAt(ctx, m, 2); err != nil {
		return err
	}
	if err := w.fenced(ctx, m, volume, l); err != nil {
		return err
	}
	return w.holds(ctx, m, volume, 2)
}

// fenced checks that everybody who has to keep out the run of m that ended by l confirmed
// that he does.
func (w *world) fenced(ctx context.Context, m *computev1alpha1.Machine, volume string, l lossOfRun) error {
	vol, fence := &storagev1alpha1.Volume{}, &runtimev1alpha1.Fence{}
	if err := w.central.Get(ctx, w.key(volume), vol); err != nil {
		return err
	}
	name := l.fence
	where, api, look := w.fencedIn(l)
	if err := api.Get(ctx, w.key(name), fence); err != nil {
		return w.unexpected("the Fence "+name+" of the lost epoch of "+m.Name+" is in "+where+" while the Machine is there", err, 0, look("get fences"))
	}
	see := look("get fence " + name + " -o yaml")
	if !meta.IsStatusConditionTrue(fence.Status.Conditions, runtimev1alpha1.ConditionComplete) || fence.Spec.Reason != l.reason {
		return w.unexpected(fmt.Sprintf("the Fence %s has the reason %s and is Complete", name, l.reason), errors.New(line(fence)), 0, see)
	}
	if len(fence.Spec.HostAddresses) == 0 {
		return w.unexpected("the Fence "+name+" names the storage addresses of the lost host", errors.New("it names none"), 0, see)
	}
	if vol.Status.VolumePoolRef == nil {
		return w.unexpected("the Volume "+volume+" has a pool", errors.New(line(vol)), 0)
	}
	if pool := runtimev1alpha1.VolumePoolEnforcer(vol.Status.VolumePoolRef.Name); !slices.Contains(fence.Spec.Enforcers, pool) {
		return w.unexpected("the Fence "+name+" waits for the storage provider ("+pool+"), so that the lost epoch can no longer use the volume", errors.New(line(fence)), 0, see)
	}
	for _, e := range fence.Spec.Enforcers {
		if !runtimev1alpha1.Enforced(fence, e) {
			return w.unexpected("the provider "+e+" confirmed the Fence "+name, errors.New(line(fence)), 0, see)
		}
	}
	return nil
}

// holds waits until the present run of m has its grants, of its cell's part of the volume's
// epochs. It is the n-th run, of whatever Machine, that has the volume.
func (w *world) holds(ctx context.Context, m *computev1alpha1.Machine, volume string, n int64) error {
	return w.await(ctx, fmt.Sprintf("the Machine %s holds the Volume %s, as run %d to have it, and its network", m.Name, volume, n), func() error {
		c, name, err := w.executionOf(ctx, m)
		if err != nil {
			return err
		}
		vol, va, na := &storagev1alpha1.Volume{}, &runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.NetworkAttachment{}
		if err := w.central.Get(ctx, w.key(volume), vol); err != nil {
			return err
		}
		if err := c.api.Get(ctx, w.key(name+"."+volumeName), va); err != nil {
			return err
		}
		if err := c.api.Get(ctx, w.key(name+"."+interfaceName), na); err != nil {
			return err
		}
		// Central raised the volume to the end of the range that it gave to the cell.
		if va.Spec.Epoch > vol.Status.AttachmentEpoch || va.Spec.Epoch <= vol.Status.AttachmentEpoch-runtimev1alpha1.DelegatedEpochs ||
			va.Status.Phase != runtimev1alpha1.GrantPhaseReady || na.Status.Phase != runtimev1alpha1.GrantPhaseReady {
			return fmt.Errorf("%s; %s; %s", line(vol), line(va), line(na))
		}
		return w.heldAt(volume, n, va.Spec.Epoch)
	}, w.inCentral("get volumes,volumeattachments,networkattachments -o yaml"), w.inCells("get volumeattachments,networkattachments -o yaml"))
}

// copyIn waits until the copy of an epoch in the cell c is as check wants it.
func (w *world) copyIn(ctx context.Context, c *cell, name, expected string, check func(*runtimev1alpha1.MachineInstance) bool) error {
	return w.await(ctx, fmt.Sprintf("in %s, the MachineInstance %s %s", c.Name(), name, expected), func() error {
		inst := &runtimev1alpha1.MachineInstance{}
		if err := c.api.Get(ctx, w.key(name), inst); err != nil {
			return err
		}
		if !check(inst) {
			return errors.New(line(inst))
		}
		return nil
	}, w.in(c, "get machineinstance "+name+" -o yaml"), w.in(c, "get cellidentity -o yaml"))
}

func running(i *runtimev1alpha1.MachineInstance) bool {
	return i.Status.State == runtimev1alpha1.InstanceStateRunning
}

// authority waits until the CellIdentity of c shows the authority to start
// Machines that check wants.
func (w *world) authority(ctx context.Context, c *cell, expected string, check func(*runtimev1alpha1.CellAuthority) bool) error {
	return w.await(ctx, expected, func() error {
		id := &runtimev1alpha1.CellIdentity{}
		if err := c.api.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id); err != nil {
			return err
		}
		if a := id.Status.Authority; a == nil || !check(a) {
			return fmt.Errorf("status.authority of the CellIdentity: %+v", a)
		}
		return nil
	}, w.in(c, "get cellidentity -o yaml"))
}

// missing waits until no cell takes the provider for ready on any of its hosts.
func (w *world) missing(ctx context.Context, provider string) error {
	for _, c := range w.cells {
		if err := w.await(ctx, "in "+c.Name()+", no host counts the provider "+provider+" as ready", func() error {
			reports := &runtimev1alpha1.HostProviderStatusList{}
			if err := c.api.List(ctx, reports); err != nil {
				return err
			}
			for _, r := range reports.Items {
				if r.Spec.ProviderRef.Name == provider && r.Status.ObservedGeneration == r.Generation &&
					meta.IsStatusConditionTrue(r.Status.Conditions, runtimev1alpha1.ConditionProviderReady) {
					return fmt.Errorf("it is ready on %s", r.Spec.HostRef.Name)
				}
			}
			return nil
		}, w.in(c, "get hostproviderstatuses -o yaml")); err != nil {
			return err
		}
	}
	return nil
}

// backendAway takes provider's backend away for a while. Its controller runs on, so the
// report on each host of every cell says that the provider is not ready, with the backend's
// reason: an Unknown one would say that the backend was not asked. The report is ready again
// once the backend is back.
func (w *world) backendAway(ctx context.Context, provider string) error {
	reports := func(status metav1.ConditionStatus, reason string) func() error {
		return func() error {
			for _, c := range w.cells {
				l := &runtimev1alpha1.HostProviderStatusList{}
				if err := c.api.List(ctx, l); err != nil {
					return err
				}
				n := 0
				for _, r := range l.Items {
					if r.Spec.ProviderRef.Name != provider {
						continue
					}
					n++
					got := meta.FindStatusCondition(r.Status.Conditions, runtimev1alpha1.ConditionProviderReady)
					if r.Status.ObservedGeneration != r.Generation || got == nil || got.Status != status || got.Reason != reason {
						return fmt.Errorf("on %s in %s: %s", r.Spec.HostRef.Name, c.Name(), condition(r.Status.Conditions, runtimev1alpha1.ConditionProviderReady))
					}
				}
				if n == 0 {
					return fmt.Errorf("%s has no report of it", c.Name())
				}
			}
			return nil
		}
	}
	var look []string
	for _, c := range w.cells {
		look = append(look, w.in(c, "get hostproviderstatuses -o yaml"))
	}
	p, away := w.env.Provider(provider), reports(metav1.ConditionFalse, runtimev1alpha1.ReasonProviderUnavailable)
	w.atTheEnd(func(ctx context.Context) error { return p.LosesBackend(ctx, false) })
	if err := p.LosesBackend(ctx, true); err != nil {
		return err
	}
	expected := "each host's report says that the provider " + provider + " is not ready, as its backend is away (ProviderUnavailable)"
	if err := w.await(ctx, expected, away, look...); err != nil {
		return err
	}
	// Longer than the controller takes to notice by its own check, every second.
	if err := w.stays(ctx, 5*time.Second, expected, away, look...); err != nil {
		return err
	}
	if err := p.LosesBackend(ctx, false); err != nil {
		return err
	}
	return w.await(ctx, "each host's report says that the provider "+provider+" is ready again", reports(metav1.ConditionTrue, runtimev1alpha1.ReasonReady), look...)
}

// inventory waits until what a host reports of its machines, from a look at
// them after since, is as check wants it. The computelet writes a report only
// if it changed: the one that is there is also from the last look, and it
// looks each time after it renewed its Lease. So a second renewal says that
// the look after the first one is over.
func (w *world) inventory(ctx context.Context, c *cell, host, expected string, since time.Time, check func(*runtimev1alpha1.HostInventory) bool) error {
	var first time.Time
	return w.await(ctx, expected, func() error {
		lease := &coordinationv1.Lease{}
		if err := c.api.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: host}, lease); err != nil {
			return err
		}
		// Read after the Lease.
		h := &runtimev1alpha1.Host{}
		if err := c.api.Get(ctx, client.ObjectKey{Name: host}, h); err != nil {
			return err
		}
		if r := lease.Spec.RenewTime; first.IsZero() && r != nil && r.After(since) {
			first = r.Time
		}
		looked := !first.IsZero() && lease.Spec.RenewTime.After(first)
		inv := h.Status.Inventory
		if inv == nil {
			return errors.New("the Host has no inventory")
		}
		if looked = looked || inv.ObservedAt.After(since); !looked || !check(inv) {
			return fmt.Errorf("the Host reported %d machines, %d attachments of none and the unresolved operations %v at %s; it looked again since %s: %t",
				inv.Machines, len(inv.ForeignAttachments), inv.UnresolvedOperations, inv.ObservedAt.Format(time.TimeOnly), since.Format(time.TimeOnly), looked)
		}
		return nil
	}, w.in(c, "get host "+host+" -o yaml"))
}

// returnHost starts a host again and waits until it is in service: a lost one
// says itself that it has returned, and the cell takes the loss back.
func (w *world) returnHost(ctx context.Context, c *cell, h *sim.Host) error {
	// Whatever it was about to do: Start would wait for an armed crash.
	if err := h.Kill(ctx); err != nil {
		return err
	}
	if err := h.Start(ctx); err != nil {
		return err
	}
	return w.inService(ctx, c, h)
}

// inService waits until a host that runs again is in service.
func (w *world) inService(ctx context.Context, c *cell, h *sim.Host) error {
	return w.await(ctx, "the host "+h.Name()+" is in service again", func() error {
		lease := &coordinationv1.Lease{}
		if err := c.api.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h.Name()}, lease); err != nil {
			return err
		}
		host, record := &runtimev1alpha1.Host{}, &runtimev1alpha1.HostAllocation{}
		if err := c.api.Get(ctx, client.ObjectKey{Name: h.Name()}, host); err != nil {
			return err
		}
		if err := c.api.Get(ctx, client.ObjectKey{Name: h.Name()}, record); err != nil {
			return err
		}
		live := lease.Spec.RenewTime != nil && lease.Spec.LeaseDurationSeconds != nil &&
			time.Since(lease.Spec.RenewTime.Time) < time.Duration(*lease.Spec.LeaseDurationSeconds)*time.Second
		switch {
		case meta.IsStatusConditionTrue(host.Status.Conditions, runtimev1alpha1.ConditionLost):
			return errors.New("the Host is Lost")
		case !live: // nor can it be while it is marked lost; the marker of an earlier Host of that name stays, and says nothing
			return errors.New("its Lease is not renewed")
		case record.Spec.Quarantine != nil:
			return fmt.Errorf("its HostAllocation is quarantined: %+v", *record.Spec.Quarantine)
		}
		return nil
	}, w.in(c, "get host,hostallocation "+h.Name()+" -o yaml"),
		w.in(c, "get lease "+h.Name()+" -n "+runtimev1alpha1.DefaultHostLeaseNamespace+" -o yaml"))
}

// readmit connects a cell again, and has it take Machines again if it was
// lost.
func (w *world) readmit(ctx context.Context, c *cell) error {
	if err := c.Connect(ctx); err != nil {
		return err
	}
	if err := w.await(ctx, "the cell "+c.Name()+" is readmitted", func() error {
		cc := &computev1alpha1.ComputeCell{}
		if err := w.central.Get(ctx, client.ObjectKey{Name: c.Name()}, cc); err != nil {
			return err
		}
		if loss := computev1alpha1.LossID(cc); loss != "" {
			// Readmitted before it is heard of again, it would be lost anew.
			if err := w.isHeard(ctx, c); err != nil {
				return err
			}
			if cc.Annotations[computev1alpha1.AnnotationReadmit] != loss {
				if err := w.annotate(ctx, w.central, cc, computev1alpha1.AnnotationReadmit, loss); err != nil {
					return err
				}
			}
			return errors.New(condition(cc.Status.Conditions, computev1alpha1.ConditionLost))
		}
		return nil
	}, w.inCentral("get computecell "+c.Name()+" -o yaml")); err != nil {
		return err
	}
	return w.authority(ctx, c, "the cell "+c.Name()+" may start Machines again", func(a *runtimev1alpha1.CellAuthority) bool {
		return a.ValidUntil != nil && a.ValidUntil.After(time.Now())
	})
}

// isHeard is nil if central has a fresh heartbeat of the cell c.
func (w *world) isHeard(ctx context.Context, c *cell) error {
	lease := &coordinationv1.Lease{}
	if err := w.central.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName(c.Name())}, lease); err != nil {
		return err
	}
	if s := lease.Spec; s.RenewTime == nil || s.LeaseDurationSeconds == nil || time.Since(s.RenewTime.Time) > time.Duration(*s.LeaseDurationSeconds)*time.Second {
		return errors.New("no heartbeat of it since it was lost")
	}
	return nil
}

// more is a list of resources that only one Machine on a host can have, or
// none if whole is set, on every host of c.
func (w *world) more(ctx context.Context, c *cell, whole bool) (corev1.ResourceList, error) {
	hosts := &runtimev1alpha1.HostList{}
	if err := c.api.List(ctx, hosts); err != nil {
		return nil, err
	}
	var most int64
	least := corev1.ResourceList{}
	for i, h := range hosts.Items {
		cpu := h.Spec.Resources[corev1.ResourceCPU]
		most = max(most, cpu.Value())
		if memory := h.Spec.Resources[corev1.ResourceMemory]; i == 0 || memory.Cmp(least[corev1.ResourceMemory]) < 0 {
			least[corev1.ResourceMemory] = memory
		}
	}
	cpus := most/2 + 1
	if whole {
		cpus = most + 1
	}
	memory := least[corev1.ResourceMemory]
	return corev1.ResourceList{corev1.ResourceCPU: *quantity(cpus), corev1.ResourceMemory: *quantity(memory.Value() / 8)}, nil
}
