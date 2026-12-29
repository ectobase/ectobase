//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var twoTenants = withLoss("two-tenants",
	"Two namespaces have Machines and Volumes of the same names, on the same host and at the same epochs. Neither gets, shows or changes anything of the other: while both run, when their host is lost, when a Machine of one moves, when one names what only the other has, and when one is deleted with its namespace.",
	func(ctx context.Context, w *world) error {
		second, err := w.tenant(ctx)
		if err != nil {
			return err
		}
		a, b := newTenant(w), newTenant(second)
		c, there := w.cells[0], w.cells[1]
		h := c.Hosts()[0]

		// The API server gives each its own UIDs. All else is the same.
		for _, t := range []*tenant{a, b} {
			if t.order, err = t.record(ctx); err != nil {
				return err
			}
			if err := t.together(ctx, c, h, t.machines()...); err != nil {
				return err
			}
			for _, m := range t.machines() {
				if err := t.holds(ctx, m, m.Name, 1); err != nil {
					return err
				}
				if err := t.eachHasItsOwn(ctx, m); err != nil {
					return err
				}
			}
		}
		if err := sameNames(ctx, c, a, b); err != nil {
			return err
		}
		if err := apart(ctx, a, b); err != nil {
			return err
		}
		if err := onHost(ctx, h, a, b); err != nil {
			return err
		}

		if err := a.lacks(ctx, b); err != nil {
			return err
		}
		if err := apart(ctx, a, b); err != nil {
			return err
		}
		if err := loseBoth(ctx, c, h, a, b); err != nil {
			return err
		}

		// The Machine that moves had the same names and epochs as the one of b until now, and
		// the two that stay have them until the end.
		if err := b.unchanged(ctx, "while a Machine of the namespace "+a.ns+" moved", func() error {
			if err := a.moveTo(ctx, a.mover, there, computev1alpha1.MigrationModeOffline); err != nil {
				return err
			}
			err := a.liveNetwork(ctx)
			var u *unmet
			if errors.As(err, &u) {
				leaveOut(ctx, "a live move beside another tenant: %s", u)
				return nil
			}
			if err != nil {
				return err
			}
			return a.moveTo(ctx, a.mover, c, computev1alpha1.MigrationModeLive)
		}); err != nil {
			return err
		}
		if err := apart(ctx, a, b); err != nil {
			return err
		}

		return a.unchanged(ctx, "while the namespace "+b.ns+" was deleted with all that it had", func() error { return b.deleted(ctx) })
	}, TwoCells, TwoHosts)

// tenant is a namespace with two Machines, each with a Volume of its name.
type tenant struct {
	*world
	mover, resident *computev1alpha1.Machine
	order           *order
	// marks are the name of the namespace and the UID of everything that was ever seen in it.
	// What another tenant has names none of them.
	marks map[string]string
}

func newTenant(w *world) *tenant {
	return &tenant{world: w, mover: w.machine("moves", w.cells[:1]), resident: w.machine("stays", w.cells[:1]),
		marks: map[string]string{w.ns: "the namespace"}}
}

func (t *tenant) machines() []*computev1alpha1.Machine {
	return []*computev1alpha1.Machine{t.mover, t.resident}
}

// all calls f for each object of t in central and in the cells.
func (t *tenant) all(ctx context.Context, f func(where string, o client.Object) error) error {
	look := func(where string, api client.Client, kinds []client.ObjectList) error {
		for _, l := range kinds {
			objects, err := t.objects(ctx, api, l)
			if err != nil {
				return err
			}
			for _, o := range objects {
				if err := f(where, o); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := look("central", t.central, leftovers(true)); err != nil {
		return err
	}
	for _, c := range t.cells {
		if err := look(c.Name(), c.api, leftovers(false)); err != nil {
			return err
		}
	}
	return nil
}

// mark adds what t has now to its marks.
func (t *tenant) mark(ctx context.Context) error {
	return t.all(ctx, func(where string, o client.Object) error {
		t.marks[string(o.GetUID())] = where + ": " + kindOf(o) + " " + o.GetName()
		return nil
	})
}

// names is what text names of t, "" for nothing.
func (t *tenant) names(text string) string {
	for mark, of := range t.marks {
		if strings.Contains(text, mark) {
			return fmt.Sprintf("%s (%s of %s)", mark, of, t.ns)
		}
	}
	return ""
}

// apart checks that no object of the one names anything of the other, wherever it might: in
// a reference, a label, a condition or an event.
func apart(ctx context.Context, a, b *tenant) error {
	if err := errors.Join(a.mark(ctx), b.mark(ctx)); err != nil {
		return err
	}
	for _, two := range [][]*tenant{{a, b}, {b, a}} {
		own, other := two[0], two[1]
		alone := func(where string, o client.Object) error {
			text, err := json.Marshal(o)
			if err != nil {
				return err
			}
			if named := other.names(string(text)); named != "" {
				return own.unexpected("nothing in the namespace "+own.ns+" names anything of the namespace "+other.ns,
					fmt.Errorf("%s: %s names %s: %s", where, line(o), named, text), 0)
			}
			return nil
		}
		if err := own.all(ctx, alone); err != nil {
			return err
		}
		events, err := own.objects(ctx, own.central, &corev1.EventList{}) // a cell has none
		if err != nil {
			return err
		}
		for _, e := range events {
			if err := alone("central", e); err != nil {
				return err
			}
		}
	}
	return nil
}

// sameNames waits until a and b collide as they are to: the runs of their Machines and the
// grants of these have the same names and epochs in c. The name of a Fence has a part of the
// Machine's UID.
func sameNames(ctx context.Context, c *cell, a, b *tenant) error {
	have := func(t *tenant) (all []string, err error) {
		for _, l := range leftovers(false) {
			objects, err := t.objects(ctx, c.api, l)
			if err != nil {
				return nil, err
			}
			for _, o := range objects {
				if _, fence := o.(*runtimev1alpha1.Fence); !fence {
					all = append(all, kindOf(o)+" "+o.GetName()+" of epoch "+o.GetLabels()[runtimev1alpha1.LabelEpoch])
				}
			}
		}
		slices.Sort(all)
		return all, nil
	}
	return a.await(ctx, "both namespaces have objects of the same names and epochs in "+c.Name(), func() error {
		first, err := have(a)
		if err != nil {
			return err
		}
		second, err := have(b)
		if err != nil {
			return err
		}
		if len(first) == 0 || !slices.Equal(first, second) {
			return fmt.Errorf("the one has %q, and the other one %q", first, second)
		}
		return nil
	})
}

// onHost checks that h runs the Machines of all tenants, each once and with its own devices,
// and nothing else.
func onHost(ctx context.Context, h *sim.Host, tenants ...*tenant) error {
	var ids, machines []string
	for _, t := range tenants {
		for _, m := range t.machines() {
			attached, err := t.attachments(ctx, m)
			if err != nil {
				return err
			}
			for _, a := range attached {
				ids = append(ids, a.id)
			}
			machines = append(machines, fmt.Sprintf("%s at epoch %d", m.UID, m.Status.ExecutionEpoch))
		}
	}
	devices, err := h.Devices(ctx)
	if err != nil {
		return err
	}
	runs, err := h.Running(ctx)
	if err != nil {
		return err
	}
	var running []string
	for _, r := range runs {
		running = append(running, fmt.Sprintf("%s at epoch %d", r.Machine, r.Epoch))
	}
	for _, l := range [][]string{ids, machines, devices, running} {
		slices.Sort(l)
	}
	if !slices.Equal(ids, devices) || !slices.Equal(machines, running) {
		return tenants[0].unexpected("the host "+h.Name()+" runs the Machines of both namespaces, each with a volume and an interface of its own",
			fmt.Errorf("it runs %q with %q, and the APIs say %q with %q", running, devices, machines, ids), 0)
	}
	return nil
}

// lacks has a Machine and a Volume of t name a Volume and a pull Secret that only other has.
// Both wait and say what is missing, until t has its own.
func (t *tenant) lacks(ctx context.Context, other *tenant) error {
	const missing, image = "missing", "image"
	if err := other.volume(ctx, missing); err != nil {
		return err
	}
	if err := other.volumeIs(ctx, missing, "1Gi"); err != nil {
		return err
	}
	m := t.machine(missing, t.cells[:1])
	if err := t.central.Create(ctx, m); err != nil {
		return err
	}
	waits := func() error {
		if err := t.central.Get(ctx, t.key(missing), m); err != nil {
			return err
		}
		c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionDelegationReady)
		if c == nil || c.Status != metav1.ConditionFalse || !strings.Contains(c.Message, "Volume "+missing+" does not exist") || m.Status.Host != "" {
			return errors.New(machineLine(m))
		}
		vol := &storagev1alpha1.Volume{}
		if err := other.central.Get(ctx, other.key(missing), vol); err != nil {
			return err
		}
		if vol.Status.Holder != nil {
			return errors.New(line(vol))
		}
		return nil
	}
	expected := "the Machine " + missing + " waits, as its namespace has no Volume of that name (DelegationReady says so), and nobody holds the one of the other namespace"
	if err := t.waits(ctx, expected, waits, t.inCentral("get machine "+missing+" -o yaml"), other.inCentral("get volume "+missing+" -o yaml")); err != nil {
		return err
	}
	if err := t.volume(ctx, missing); err != nil {
		return err
	}
	if err := t.runsAt(ctx, m, 1); err != nil {
		return fmt.Errorf("the namespace %s has a Volume %s of its own now:\n%w", t.ns, missing, err)
	}
	if err := t.holds(ctx, m, missing, 1); err != nil {
		return err
	}
	if err := apart(ctx, t, other); err != nil {
		return err
	}
	if err := t.remove(ctx, m); err != nil {
		return err
	}

	if t.fixture.Volume != nil {
		leaveOut(ctx, "a pull Secret that only another tenant has, as the fixture's storage would need a real image")
		return nil
	}
	if err := other.imported(ctx, image); err != nil {
		return err
	}
	if err := t.fromImage(ctx, image); err != nil {
		return err
	}
	if err := t.waits(ctx, "the Volume "+image+" waits, as its namespace has no pull Secret of that name (SourcePullFailed)", func() error {
		vol := &storagev1alpha1.Volume{}
		if err := t.central.Get(ctx, t.key(image), vol); err != nil {
			return err
		}
		c := meta.FindStatusCondition(vol.Status.Conditions, storagev1alpha1.ConditionReady)
		if c == nil || c.Status != metav1.ConditionFalse || c.Reason != storagev1alpha1.ReasonSourcePullFailed || !strings.Contains(c.Message, t.ns+"/pull: not found") {
			return errors.New(line(vol))
		}
		return nil
	}, t.inCentral("get volume "+image+" -o yaml")); err != nil {
		return err
	}
	if err := t.pullSecret(ctx); err != nil {
		return err
	}
	return t.volumeIs(ctx, image, "1Gi")
}

// waits waits until check is nil, and checks that it stays so.
func (t *tenant) waits(ctx context.Context, expected string, check func() error, look ...string) error {
	if err := t.await(ctx, expected, check, look...); err != nil {
		return err
	}
	return t.stays(ctx, 5*time.Second, expected, check, look...)
}

// loseBoth loses the host h of c, which runs the Machines of both, and brings it back once
// they run elsewhere.
func loseBoth(ctx context.Context, c *cell, h *sim.Host, a, b *tenant) error {
	type run struct {
		*tenant
		m    *computev1alpha1.Machine
		loss lossOfRun
		old  []attachment
	}
	var runs []run
	for _, t := range []*tenant{a, b} {
		for _, m := range t.machines() {
			old, err := t.attachments(ctx, m)
			if err != nil {
				return err
			}
			runs = append(runs, run{t, m, t.hostLost(c, m), old})
		}
	}
	before, err := a.holdingsWith(ctx, h)
	if err != nil {
		return err
	}
	a.returnAtTheEnd(c, h)
	if err := h.Pause(ctx); err != nil {
		return err
	}
	for _, r := range runs {
		if err := r.recovered(ctx, r.m, r.m.Name, r.loss); err != nil {
			return fmt.Errorf("the namespace %s, after the loss of the host %s:\n%w", r.ns, h.Name(), err)
		}
		if err := r.fencedFirst(ctx, r.order, r.loss); err != nil {
			return err
		}
		if err := r.onlyTheHost(ctx, r.m, h, r.old, before); err != nil {
			return err
		}
	}
	for _, t := range []*tenant{a, b} {
		if err := t.ownFences(ctx, c); err != nil {
			return err
		}
	}
	if err := sameNames(ctx, c, a, b); err != nil {
		return err
	}
	if err := apart(ctx, a, b); err != nil {
		return err
	}

	returned := time.Now()
	if err := h.Resume(ctx); err != nil {
		return err
	}
	if err := a.inService(ctx, c, h); err != nil {
		return err
	}
	if err := a.inventory(ctx, c, h.Name(), "the returned host "+h.Name()+" ended the old VMs of both namespaces", returned,
		func(i *runtimev1alpha1.HostInventory) bool {
			return i.Machines == 0 && len(i.ForeignAttachments) == 0 && len(i.UnresolvedOperations) == 0
		}); err != nil {
		return err
	}
	for _, r := range runs {
		if err := r.nothingOf(ctx, r.run(r.m, 1), c); err != nil {
			return err
		}
		if err := r.runsAt(ctx, r.m, 2); err != nil {
			return fmt.Errorf("the namespace %s, after the return of the host %s:\n%w", r.ns, h.Name(), err)
		}
	}
	for _, t := range []*tenant{a, b} {
		if err := t.fencesEnd(ctx); err != nil {
			return err
		}
	}
	return apart(ctx, a, b)
}

// ownFences checks that c has one Fence for each Machine of t, of that Machine, its Volume
// and its interface alone.
func (t *tenant) ownFences(ctx context.Context, c *cell) error {
	fences, look := &runtimev1alpha1.FenceList{}, t.in(c, "get fences -o yaml")
	if err := c.api.List(ctx, fences, client.InNamespace(t.ns)); err != nil {
		return err
	}
	expected := fmt.Sprintf("in %s, the namespace %s has a Fence for each of its two Machines, and that is about its own Volume and interface", c.Name(), t.ns)
	if len(fences.Items) != len(t.machines()) {
		return t.unexpected(expected, fmt.Errorf("it has %d", len(fences.Items)), 0, look)
	}
	for _, m := range t.machines() {
		vol := &storagev1alpha1.Volume{}
		if err := t.central.Get(ctx, t.key(m.Name), vol); err != nil {
			return err
		}
		i := slices.IndexFunc(fences.Items, func(f runtimev1alpha1.Fence) bool { return f.Spec.MachineRef.UID == m.UID })
		if i < 0 {
			return t.unexpected(expected, errors.New("there is none for "+m.Name), 0, look)
		}
		s := fences.Items[i].Spec
		if len(s.Volumes) != 1 || s.Volumes[0].VolumeUID != vol.UID || s.Network != nil && (s.Network.MachineUID != m.UID || len(s.Network.Plugins) != 1 || len(s.Network.Plugins[0].Interfaces) != 1 || s.Network.Plugins[0].Interfaces[0].Name != interfaceName) {
			return t.unexpected(expected, fmt.Errorf("that of %s is about the volumes %+v and the network %+v", m.Name, s.Volumes, s.Network), 0, look)
		}
	}
	return nil
}

// unchanged calls f, and checks that what t has is the same afterwards, and that its VMs ran
// all the while. It is about what is asked for and what is on record: conditions may change.
func (t *tenant) unchanged(ctx context.Context, while string, f func() error) error {
	var ran []func() error
	for _, m := range t.machines() {
		c, name, err := t.executionOf(ctx, m)
		if err != nil {
			return err
		}
		runsOn, err := t.watchRunning(ctx, c, name)
		if err != nil {
			return err
		}
		ran = append(ran, runsOn)
	}
	before, err := t.records(ctx)
	if err != nil {
		return err
	}
	if err := f(); err != nil {
		return err
	}
	after, err := t.records(ctx)
	if err != nil {
		return err
	}
	var changed []error
	for what := range before {
		if before[what] != after[what] {
			changed = append(changed, fmt.Errorf("%s was %s, and is %s", what, before[what], after[what]))
		}
	}
	for what := range after {
		if before[what] == "" {
			changed = append(changed, fmt.Errorf("%s is new: %s", what, after[what]))
		}
	}
	if len(changed) > 0 {
		return t.unexpected("nothing of the namespace "+t.ns+" changed "+while, errors.Join(changed...), 0)
	}
	for _, runsOn := range ran {
		if err := runsOn(); err != nil {
			return fmt.Errorf("%s:\n%w", while, err)
		}
	}
	return nil
}

// records are the objects of t and its room on the hosts, each as text.
func (t *tenant) records(ctx context.Context) (map[string]string, error) {
	all := map[string]string{}
	note := func(key string, what ...any) error {
		text, err := json.Marshal(what)
		all[key] = string(text)
		return err
	}
	if err := t.all(ctx, func(where string, o client.Object) error {
		what := []any{o.GetUID(), o.GetLabels(), o.GetFinalizers(), !o.GetDeletionTimestamp().IsZero()}
		switch o := o.(type) {
		case *computev1alpha1.Machine:
			s := o.Status
			what = append(what, o.Spec, s.State, s.Host, s.Epoch, s.ExecutionEpoch, s.DelegatedUpToEpoch)
		case *storagev1alpha1.Volume:
			what = append(what, o.Spec, o.Status.Handle, o.Status.Holder, o.Status.AttachmentEpoch)
		case *runtimev1alpha1.MachineInstance:
			what = append(what, o.Spec, o.Status.State, o.Status.Host, o.Status.Execution)
		case *runtimev1alpha1.VolumeAttachment:
			what = append(what, o.Spec, o.Status.Phase, o.Status.HostBinding)
		case *runtimev1alpha1.NetworkAttachment:
			what = append(what, o.Spec, o.Status.Phase)
		case *runtimev1alpha1.Fence:
			what = append(what, o.Spec)
		}
		return note(where+": "+kindOf(o)+" "+o.GetName(), what...)
	}); err != nil {
		return nil, err
	}
	for _, c := range t.cells {
		hosts := &runtimev1alpha1.HostAllocationList{}
		if err := c.api.List(ctx, hosts); err != nil {
			return nil, err
		}
		for _, r := range hosts.Items {
			for _, e := range r.Spec.Entries {
				if e.Instance.Namespace != t.ns {
					continue
				}
				if err := note("the room for "+e.Instance.Name+" on "+r.Name, e); err != nil {
					return nil, err
				}
			}
		}
	}
	return all, nil
}

// deleted deletes all that t has, and then its namespace, and waits until nobody names
// anything of it: no object of any kind in central and in the cells, no host and no backend.
func (t *tenant) deleted(ctx context.Context) error {
	if err := t.mark(ctx); err != nil {
		return err
	}
	if err := t.deleteAll(ctx); err != nil {
		return err
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: t.ns}}
	if err := t.central.Delete(ctx, ns); err != nil {
		return err
	}
	if err := t.await(ctx, "the namespace "+t.ns+" is gone", func() error {
		return isGone(ctx, t.central, client.ObjectKeyFromObject(ns), &corev1.Namespace{})
	}, t.inCentral("get namespace "+t.ns+" -o yaml")); err != nil {
		return err
	}
	return t.await(ctx, "nothing of the deleted namespace "+t.ns+" is left in central, in a cell, on a host or at a backend", func() error {
		if err := t.unnamed(ctx, "central", t.central); err != nil {
			return err
		}
		for _, c := range t.cells {
			if err := t.unnamed(ctx, c.Name(), c.api); err != nil {
				return err
			}
		}
		parts, err := t.holdings(ctx)
		if err != nil {
			return err
		}
		for _, p := range parts {
			if named := t.names(fmt.Sprintf("%+v", p)); named != "" {
				return fmt.Errorf("%s has %s: %+v", p.Part, named, p)
			}
		}
		for _, c := range t.cells {
			for _, h := range c.Hosts() {
				devices, err := h.Devices(ctx)
				if err != nil {
					return err
				}
				runs, err := h.Running(ctx)
				if err != nil {
					return err
				}
				if named := t.names(fmt.Sprintf("%v %+v", devices, runs)); named != "" {
					return fmt.Errorf("the host %s runs %s", h.Name(), named)
				}
			}
		}
		return nil
	})
}

// unnamed is an error if an object in api, in whatever namespace, names anything of t.
func (t *tenant) unnamed(ctx context.Context, where string, api client.Client) error {
	for _, kind := range kindsOf(api.Scheme()) {
		l := &unstructured.UnstructuredList{}
		l.SetGroupVersionKind(kind)
		if err := api.List(ctx, l); meta.IsNoMatchError(err) {
			continue
		} else if err != nil {
			return err
		}
		for _, o := range l.Items {
			text, err := o.MarshalJSON()
			if err != nil {
				return err
			}
			if named := t.names(string(text)); named != "" {
				return fmt.Errorf("in %s, %s %s/%s names %s: %s", where, o.GetKind(), o.GetNamespace(), o.GetName(), named, text)
			}
		}
	}
	return nil
}
