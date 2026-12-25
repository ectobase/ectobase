//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/sim/wire"
	"github.com/ectobase/ectobase/pkg/sim"
)

const (
	// patience is how long a condition may take by default. Whoever watches an API that
	// went away twice within two minutes sleeps up to a minute before it asks
	// again, and, as its place in the watch is gone by then, up to another
	// minute before it lists (client-go's Reflector). Half a minute is for the
	// work itself.
	patience = 150 * time.Second
	// poll is how often it is looked at.
	poll = 100 * time.Millisecond
)

// errEnded: there is nothing left to clean up.
var errEnded = errors.New("the environment ended")

// world is what a scenario works with: the APIs, a namespace of its own, and
// what has to be undone at its end.
type world struct {
	env     *sim.Env
	central client.WithWatch
	cells   []*cell
	ns      string
	network computev1alpha1.NetworkAttachmentSource
	// volumeClass is the VolumeClass of the scenario's volumes.
	volumeClass string
	fixture     Fixture
	// loss: the scenario loses a host or a cell (Scenario.Loss).
	loss bool
	// patience is how long a condition may take.
	patience time.Duration
	// books are of the check after the scenario; nil until it began.
	books *books

	// undo are run at the end, the last one first.
	undo []func(context.Context) error
	// classes are what the scenario made that is in no namespace.
	classes []client.Object
	// ranges are those of the Machines that have not their first any more, and holders
	// are of the Volumes (runs.go).
	ranges  map[types.UID]epochRange
	holders map[string]holder
}

type cell struct {
	*sim.Cell
	api client.WithWatch
}

func newScheme() (*runtime.Scheme, error) {
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, computev1alpha1.AddToScheme,
		networkingv1alpha1.AddToScheme, runtimev1alpha1.AddToScheme, storagev1alpha1.AddToScheme} {
		if err := add(s); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// inWorld runs f in a new world and cleans up after it. Whatever f failed
// with comes with what the APIs showed at that moment.
func inWorld(ctx context.Context, env *sim.Env, fixture Fixture, loss bool, f func(context.Context, *world) error) error {
	w := &world{env: env, network: computev1alpha1.NetworkAttachmentSource{ClassName: sim.NetworkClass}, volumeClass: sim.VolumeClass,
		fixture: fixture, loss: loss, patience: patience,
		ranges: map[types.UID]epochRange{}, holders: map[string]holder{}}
	scheme, err := newScheme()
	if err != nil {
		return err
	}
	if w.central, err = client.NewWithWatch(env.Central().Config(), client.Options{Scheme: scheme}); err != nil {
		return err
	}
	for _, c := range env.Cells() {
		api, err := client.NewWithWatch(c.Config(), client.Options{Scheme: scheme})
		if err != nil {
			return err
		}
		w.cells = append(w.cells, &cell{c, api})
	}
	// Without its environment, nothing that a step waits for comes.
	alive, end := context.WithCancelCause(context.WithoutCancel(ctx))
	defer end(nil)
	go func() {
		err := errEnded
		if why := env.Wait(); why != nil {
			err = fmt.Errorf("%w: %w", errEnded, why)
		}
		end(err)
	}()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	defer context.AfterFunc(alive, func() { cancel(context.Cause(alive)) })()

	if err := w.whole(ctx); err != nil {
		if alive.Err() != nil {
			return context.Cause(alive)
		}
		return fmt.Errorf("before the scenario, the environment is not in order (an earlier scenario that failed can be the reason):\n%w", err)
	}
	err = w.prepare(ctx, fixture)
	if err == nil {
		err = w.open(alive)
	}
	if err == nil {
		err = f(ctx, w)
	}
	if alive.Err() != nil && err != nil {
		return fmt.Errorf("%w; the last error was: %w", context.Cause(alive), err)
	}
	var u *unmet
	if err != nil && !errors.As(err, &u) && !errors.Is(err, sim.ErrExternal) && !errors.Is(err, ErrUnavailable) {
		snapshot(ctx, env)
		err = fmt.Errorf("%w\n%s", err, w.describe())
	}
	if closed := w.close(alive); closed != nil {
		snapshot(ctx, env)
		if err == nil {
			return fmt.Errorf("cleaning up after the scenario:\n%w\n%s", closed, w.describe())
		}
		// Not wrapped: a cleanup that fails is a failure, whatever came
		// before.
		return fmt.Errorf("%v\n\ncleaning up after it failed as well:\n%v", err, closed) //nolint:errorlint // see above
	}
	return err
}

func (w *world) prepare(ctx context.Context, f Fixture) error {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "scenario-"}}
	if err := w.central.Create(ctx, ns); err != nil {
		return err
	}
	w.ns = ns.Name
	var err error
	if f.Network != nil {
		if w.network, err = f.Network(ctx, w.env, w.ns); err != nil {
			return fmt.Errorf("the fixture's network: %w", err)
		}
	}
	if f.Volume != nil {
		if w.volumeClass, err = f.Volume(ctx, w.env, w.ns); err != nil {
			return fmt.Errorf("the fixture's volume class: %w", err)
		}
	}
	if err := w.delegation(ctx); err != nil {
		return err
	}
	return w.fencing(ctx)
}

// fencing checks the need HostFencing: without it no Machine that uses the
// network is recovered from a lost host.
func (w *world) fencing(ctx context.Context) error {
	if !w.loss {
		return nil
	}
	class := &networkingv1alpha1.NetworkAttachmentClass{}
	if err := w.central.Get(ctx, client.ObjectKey{Name: w.network.ClassName}, class); err != nil {
		return fmt.Errorf("the network's class: %w", err)
	}
	if class.Spec.HostFencing == networkingv1alpha1.HostFencingNotRequired {
		return nil
	}
	plugin := &networkingv1alpha1.NetworkPlugin{}
	if err := w.central.Get(ctx, client.ObjectKey{Name: class.Spec.Plugin}, plugin); err != nil {
		return fmt.Errorf("the plugin of the NetworkAttachmentClass %s: %w", class.Name, err)
	}
	if networkingv1alpha1.CutsOffHosts(plugin.Status.Capabilities) {
		return nil
	}
	return &unmet{HostFencing, Unsupported, fmt.Sprintf("the NetworkAttachmentClass %s asks for it (spec.hostFencing), and the NetworkPlugin %s does not declare %s",
		class.Name, plugin.Name, networkingv1alpha1.NetworkPluginCapabilitySubjectFencing)}
}

// delegation checks the need Delegation: without it a Machine that uses the network does
// not start.
func (w *world) delegation(ctx context.Context) error {
	class := &networkingv1alpha1.NetworkAttachmentClass{}
	if err := w.central.Get(ctx, client.ObjectKey{Name: w.network.ClassName}, class); err != nil {
		return fmt.Errorf("the network's class: %w", err)
	}
	plugin := &networkingv1alpha1.NetworkPlugin{}
	if err := w.central.Get(ctx, client.ObjectKey{Name: class.Spec.Plugin}, plugin); err != nil {
		return fmt.Errorf("the plugin of the NetworkAttachmentClass %s: %w", class.Name, err)
	}
	if slices.Contains(plugin.Status.Capabilities, networkingv1alpha1.NetworkPluginCapabilityDelegation) {
		return nil
	}
	return &unmet{Delegation, Unsupported, fmt.Sprintf("the NetworkPlugin %s does not declare %s", plugin.Name, networkingv1alpha1.NetworkPluginCapabilityDelegation)}
}

// liveNetwork checks the need LiveNetwork by what the provider says of a grant of the
// network, so a Machine that uses it has to run. Of the simulated provider it does not ask:
// that one can, and a scenario in which it says that it cannot has to fail.
func (w *world) liveNetwork(ctx context.Context) error {
	if w.fixture.Network == nil {
		return nil
	}
	var says *runtimev1alpha1.NetworkAttachment
	if err := w.await(ctx, "in a cell, a grant of the NetworkAttachmentClass "+w.network.ClassName+" is ready", func() error {
		seen := 0
		for _, c := range w.cells {
			grants := &runtimev1alpha1.NetworkAttachmentList{}
			if err := c.api.List(ctx, grants, client.InNamespace(w.ns)); err != nil {
				return err
			}
			seen += len(grants.Items)
			for i := range grants.Items {
				if na := &grants.Items[i]; na.Spec.ClassName == w.network.ClassName && na.Status.Phase == runtimev1alpha1.GrantPhaseReady {
					says = na
					return nil
				}
			}
		}
		return fmt.Errorf("none of %d is", seen)
	}, w.inCells("get networkattachments -o yaml")); err != nil {
		return err
	}
	switch {
	case !says.Spec.LiveMigration:
		return &unmet{LiveNetwork, Unsupported, fmt.Sprintf("the NetworkAttachmentClass %s does not allow it (spec.liveMigration)", w.network.ClassName)}
	case !says.Status.LiveMigration:
		return &unmet{LiveNetwork, Unsupported, fmt.Sprintf("the provider of the NetworkAttachmentClass %s does not say of its grants that two hosts can hold one (status.liveMigration)", w.network.ClassName)}
	}
	return nil
}

// atTheEnd has f run at the end of the scenario, before the namespace goes.
func (w *world) atTheEnd(f func(context.Context) error) { w.undo = append(w.undo, f) }

// close undoes the faults, deletes what the scenario made, and waits until
// the environment is in order again. ctx is not the scenario's, which may
// have ended.
func (w *world) close(ctx context.Context) error {
	if w.books != nil && w.books.stop != nil {
		defer w.books.stop()
	}
	ctx, cancel := context.WithTimeout(ctx, 2*w.patience)
	defer cancel()
	var errs []error
	for _, f := range slices.Backward(w.undo) {
		errs = append(errs, f(ctx))
	}
	if w.ns != "" {
		errs = append(errs, w.deleteAll(ctx))
		errs = append(errs, client.IgnoreNotFound(w.central.Delete(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: w.ns}})))
	}
	for _, c := range w.classes {
		errs = append(errs, client.IgnoreNotFound(w.central.Delete(ctx, c)))
	}
	if errors.Join(errs...) == nil {
		errs = append(errs, w.whole(ctx))
	}
	if errors.Join(errs...) == nil && w.books != nil {
		errs = append(errs, w.settled(ctx))
	}
	return errors.Join(errs...)
}

// failure is a condition that did not come: what was expected, what was
// there instead, and where to look.
type failure struct {
	expected string
	seen     error
	after    time.Duration
	look     []string
}

func (f *failure) Error() string {
	b := &strings.Builder{}
	_, _ = fmt.Fprintf(b, "expected: %s\n", f.expected)
	if f.after > 0 {
		_, _ = fmt.Fprintf(b, "seen after %s: %v", f.after.Round(time.Second), f.seen)
	} else {
		_, _ = fmt.Fprintf(b, "seen: %v", f.seen)
	}
	for _, l := range f.look {
		_, _ = fmt.Fprintf(b, "\nlook at: %s", l)
	}
	return b.String()
}

// await waits until check returns nil. Its error says what is there instead
// of what is expected.
func (w *world) await(ctx context.Context, expected string, check func() error, look ...string) error {
	start := time.Now()
	limit := time.NewTimer(w.patience)
	defer limit.Stop()
	ticker := time.NewTicker(poll)
	defer ticker.Stop()
	for {
		seen := check()
		if seen == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("interrupted (%w) while waiting; expected: %s; seen: %w", context.Cause(ctx), expected, seen)
		case <-limit.C:
			return w.unexpected(expected, seen, time.Since(start), look...)
		case <-ticker.C:
		}
	}
}

// unexpected is the failure of something that is wrong already.
func (w *world) unexpected(expected string, seen error, after time.Duration, look ...string) error {
	return &failure{expected, seen, after, append(look, filepath.Join(w.env.Dir(), wire.LogFile))}
}

// inCentral and in are commands for whoever looks into a failure.
func (w *world) inCentral(args string) string {
	return w.kubectl(wire.CentralKubeconfig(w.env.Dir()), args)
}

func (w *world) in(c *cell, args string) string {
	return w.kubectl(wire.CellKubeconfig(w.env.Dir(), c.Name()), args)
}

func (w *world) kubectl(kubeconfig, args string) string {
	ns := ""
	if w.ns != "" {
		ns = " -n " + w.ns
	}
	return fmt.Sprintf("kubectl --kubeconfig %s%s %s", kubeconfig, ns, args)
}

// whole waits until every cell takes Machines on all of its hosts, as
// it does when the environment is new.
func (w *world) whole(ctx context.Context) error {
	for _, c := range w.cells {
		if err := w.await(ctx, "central places Machines on every host of "+c.Name(), func() error {
			got := &computev1alpha1.ComputeCell{}
			if err := w.central.Get(ctx, client.ObjectKey{Name: c.Name()}, got); err != nil {
				return err
			}
			for _, t := range []string{computev1alpha1.ConditionRegistered, computev1alpha1.ConditionConnected,
				computev1alpha1.ConditionHealthReported, computev1alpha1.ConditionSchedulingReady, computev1alpha1.ConditionTrusted} {
				if !meta.IsStatusConditionTrue(got.Status.Conditions, t) {
					return fmt.Errorf("the ComputeCell is not %s: %s", t, conditions(got.Status.Conditions))
				}
			}
			if meta.IsStatusConditionTrue(got.Status.Conditions, computev1alpha1.ConditionLost) {
				return fmt.Errorf("the ComputeCell is Lost: %s", conditions(got.Status.Conditions))
			}
			if h := got.Status.Health; h == nil || int(h.Hosts.Schedulable) != len(c.Hosts()) {
				return fmt.Errorf("of %d hosts these can take Machines: %+v", len(c.Hosts()), h)
			}
			return nil
		}, w.inCentral("get computecell "+c.Name()+" -o yaml"), w.in(c, "get hosts,hostallocations -o yaml")); err != nil {
			return err
		}
	}
	return nil
}

// key is an object of the scenario.
func (w *world) key(name string) client.ObjectKey {
	return client.ObjectKey{Namespace: w.ns, Name: name}
}

// machine is a Machine with an interface and a Volume of its own name, for one of cells.
// The options change it.
func (w *world) machine(name string, cells []*cell, options ...func(*computev1alpha1.Machine)) *computev1alpha1.Machine {
	names := make([]string, len(cells))
	for i, c := range cells {
		names[i] = c.Name()
	}
	m := &computev1alpha1.Machine{
		ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: name},
		Spec: computev1alpha1.MachineSpec{
			Power:           computev1alpha1.PowerOn,
			MachineClassRef: computev1alpha1.LocalObjectReference{Name: sim.MachineClass},
			CellSelector:    &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: wire.CellLabel, Operator: metav1.LabelSelectorOpIn, Values: names}}},
			Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: *w.network.DeepCopy()}},
			Volumes:         []computev1alpha1.MachineVolume{{Name: volumeName, VolumeRef: &computev1alpha1.LocalObjectReference{Name: name}}},
		},
	}
	for _, o := range options {
		o(m)
	}
	return m
}

// withVolume makes the Volume volume the Machine's only disk.
func withVolume(volume string) func(*computev1alpha1.Machine) {
	return func(m *computev1alpha1.Machine) {
		m.Spec.Volumes = []computev1alpha1.MachineVolume{{Name: volumeName, VolumeRef: &computev1alpha1.LocalObjectReference{Name: volume}}}
	}
}

func withoutNetwork(m *computev1alpha1.Machine) { m.Spec.Interfaces = nil }

func ofClass(class string) func(*computev1alpha1.Machine) {
	return func(m *computev1alpha1.Machine) { m.Spec.MachineClassRef.Name = class }
}

func (w *world) volume(ctx context.Context, name string) error {
	return w.central.Create(ctx, &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: name},
		Spec: storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: w.volumeClass}, Size: resource.MustParse("1Gi")}})
}

func (w *world) power(ctx context.Context, m *computev1alpha1.Machine, power computev1alpha1.Power) error {
	return w.central.Patch(ctx, m, client.RawPatch(mergePatch, fmt.Appendf(nil, `{"spec":{"power":%q}}`, power)))
}

func (w *world) annotate(ctx context.Context, api client.Client, o client.Object, key, value string) error {
	v := fmt.Sprintf("%q", value)
	if value == "" {
		v = "null"
	}
	return api.Patch(ctx, o, client.RawPatch(mergePatch, fmt.Appendf(nil, `{"metadata":{"annotations":{%q:%s}}}`, key, v)))
}

// reaches waits until m is in state at epoch, and reads it into m. The
// instance of the epoch has to say the same: right after a recovery began,
// the Machine shows the new epoch with the old one's state.
func (w *world) reaches(ctx context.Context, m *computev1alpha1.Machine, state computev1alpha1.MachineState, epoch int64) error {
	return w.await(ctx, fmt.Sprintf("the Machine %s is %s at epoch %d", m.Name, state, epoch), func() error {
		if err := w.central.Get(ctx, client.ObjectKeyFromObject(m), m); err != nil {
			return err
		}
		if m.Status.State != state || m.Status.Epoch != epoch || m.Status.Host == "" {
			return errors.New(machineLine(m))
		}
		inst := &runtimev1alpha1.MachineInstance{}
		if err := w.central.Get(ctx, w.key(copyName(m.Name, epoch)), inst); err != nil {
			return err
		}
		if string(inst.Status.State) != string(state) || inst.Status.Host != m.Status.Host {
			return fmt.Errorf("%s; %s", machineLine(m), line(inst))
		}
		return nil
	}, w.inCentral("get machine "+m.Name+" -o yaml"), w.inCentral("get machineinstances,volumeattachments,networkattachments,fences"))
}

func (w *world) runs(ctx context.Context, m *computev1alpha1.Machine, epoch int64) error {
	return w.reaches(ctx, m, computev1alpha1.MachineStateRunning, epoch)
}

// create adds m and waits until it runs.
func (w *world) create(ctx context.Context, m *computev1alpha1.Machine) error {
	if err := w.add(ctx, m); err != nil {
		return err
	}
	return w.runsAt(ctx, m, 1)
}

// remove deletes Machines that a scenario needs no more, and waits until
// their room is free.
func (w *world) remove(ctx context.Context, machines ...*computev1alpha1.Machine) error {
	for _, m := range machines {
		if err := client.IgnoreNotFound(w.central.Delete(ctx, m)); err != nil {
			return err
		}
	}
	for _, m := range machines {
		if err := w.await(ctx, "the deleted Machine "+m.Name+" is gone", func() error {
			return isGone(ctx, w.central, w.key(m.Name), &computev1alpha1.Machine{})
		}, w.inCentral("get machine "+m.Name+" -o yaml")); err != nil {
			return err
		}
	}
	return nil
}

// cellOf is the cell that m's epoch is placed on, and host the host in it.
func (w *world) cellOf(ctx context.Context, m *computev1alpha1.Machine) (*cell, *sim.Host, error) {
	inst := &runtimev1alpha1.MachineInstance{}
	if err := w.central.Get(ctx, w.key(copyName(m.Name, m.Status.Epoch)), inst); err != nil {
		return nil, nil, err
	}
	for _, c := range w.cells {
		if inst.Spec.CellRef == nil || inst.Spec.CellRef.Name != c.Name() {
			continue
		}
		for _, h := range c.Hosts() {
			if h.Name() == m.Status.Host {
				return c, h, nil
			}
		}
	}
	return nil, nil, w.unexpected("the Machine "+m.Name+" is on a host of the cell it is placed on",
		fmt.Errorf("its host is %q, and its cell %+v", m.Status.Host, inst.Spec.CellRef), 0, w.inCentral("get machineinstances -o yaml"))
}

// copyName is the name of the MachineInstance and the Fence of an epoch.
func copyName(machine string, epoch int64) string { return fmt.Sprintf("%s.e%d", machine, epoch) }

// letGo: the provider of the grant g released it, so its backend holds nothing of it any
// more. That is what a cell waits for before the next epoch begins. The object itself stays
// until the cell recorded that.
func letGo(g client.Object) bool {
	return !g.GetDeletionTimestamp().IsZero() && !controllerutil.ContainsFinalizer(g, storagev1alpha1.FinalizerVolumeProvider) && !controllerutil.ContainsFinalizer(g, runtimev1alpha1.FinalizerNetworkProvider)
}

// isReleased is an error unless the grant g at key is gone, or its provider letGo of it.
func isReleased(ctx context.Context, api client.Client, key client.ObjectKey, g client.Object) error {
	if err := api.Get(ctx, key, g); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !letGo(g) {
		return fmt.Errorf("the provider did not let go of %s", line(g))
	}
	return nil
}

func isGone(ctx context.Context, api client.Client, key client.ObjectKey, o client.Object) error {
	switch err := api.Get(ctx, key, o); {
	case apierrors.IsNotFound(err):
		return nil
	case err != nil:
		return err
	}
	return fmt.Errorf("%s %s is there", kindOf(o), key.Name)
}
