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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/sim/wire"
	"github.com/ectobase/ectobase/pkg/sim"
)

var change = scenario("change",
	"A running Machine gets another volume, imported from an image, and another interface, and gives them back. The VM runs on and has both, the volume grown meanwhile, from its next start on. The volume that the Machine gives back leaves the VM first, then the host, then the provider, and only then its grant goes; the interface leaves the host and the provider, and the VM is left with one that leads nowhere.",
	func(ctx context.Context, w *world) error {
		const more, second = "more", "eth1"
		c := w.cells[0]
		if err := w.volume(ctx, "disk"); err != nil {
			return err
		}
		if err := w.imported(ctx, "image"); err != nil {
			return err
		}
		m := w.machine("changes", []*cell{c}, withVolume("disk"))
		if err := w.create(ctx, m); err != nil {
			return err
		}
		_, h, err := w.cellOf(ctx, m)
		if err != nil {
			return err
		}
		runsOn, err := w.watchRunning(ctx, c, w.run(m, 1))
		if err != nil {
			return err
		}

		// It gets both. Nothing is plugged into a guest that runs.
		if err := w.edit(ctx, m, func(s *computev1alpha1.MachineSpec) {
			s.Volumes = append(s.Volumes, computev1alpha1.MachineVolume{Name: more, VolumeRef: &computev1alpha1.LocalObjectReference{Name: "image"}})
			s.Interfaces = append(s.Interfaces, computev1alpha1.MachineInterface{Name: second, Attachment: *w.network.DeepCopy()})
		}); err != nil {
			return err
		}
		// Central shows what the cell says of the execution.
		if err := w.await(ctx, "central says of the Machine's epoch 1 that it runs without the volume "+more+" (Ready is VolumeNotPlugged)", func() error {
			inst := &runtimev1alpha1.MachineInstance{}
			if err := w.central.Get(ctx, w.key(copyName(m.Name, 1)), inst); err != nil {
				return err
			}
			ready := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionReady)
			if !running(inst) || ready == nil || ready.Status != metav1.ConditionTrue || ready.Reason != runtimev1alpha1.ReasonVolumeNotPlugged || !strings.Contains(ready.Message, more) {
				return errors.New(line(inst))
			}
			return nil
		}, w.inCentral("get machineinstance "+copyName(m.Name, 1)+" -o yaml")); err != nil {
			return err
		}
		if err := w.devices(ctx, m, h, []string{volumeName, interfaceName}, []string{more, second}); err != nil {
			return err
		}

		if err := w.grow(ctx, "image", "2Gi"); err != nil {
			return err
		}
		if err := runsOn(); err != nil {
			return err
		}

		// The next start brings both, here on another host, as this one is drained. The VM
		// cannot move live, as it lacks a disk that it would have there.
		w.atTheEnd(func(ctx context.Context) error { return w.setDrain(ctx, c, h, false) })
		from := h
		if err := w.setDrain(ctx, c, from, true); err != nil {
			return err
		}
		if err := w.runsAt(ctx, m, 2); err != nil {
			return fmt.Errorf("the host %s is drained:\n%w", from.Name(), err)
		}
		if x, err := w.execution(ctx, c, m); err != nil {
			return err
		} else if x.Spec.Migration != nil && x.Spec.Migration.ReceiveAttemptID != "" {
			return w.unexpected("the VM does not come live, as its guest lacks a disk", errors.New(line(x)), 0, w.in(c, "get machineinstances -o yaml"))
		}
		if err := w.undrain(ctx, c, from); err != nil {
			return err
		}
		if _, h, err = w.cellOf(ctx, m); err != nil {
			return err
		}
		if err := w.devices(ctx, m, h, []string{volumeName, more, interfaceName, second}, nil); err != nil {
			return err
		}

		// It gives both back, one after the other.
		if runsOn, err = w.watchRunning(ctx, c, w.run(m, 2)); err != nil {
			return err
		}
		if err := w.givesBack(ctx, m, h, more, true, &runtimev1alpha1.VolumeAttachment{}, func(s *computev1alpha1.MachineSpec) { s.Volumes = s.Volumes[:1] }); err != nil {
			return err
		}
		if err := w.givesBack(ctx, m, h, second, false, &runtimev1alpha1.NetworkAttachment{}, func(s *computev1alpha1.MachineSpec) { s.Interfaces = s.Interfaces[:1] }); err != nil {
			return err
		}
		if err := w.devices(ctx, m, h, []string{volumeName, interfaceName}, nil); err != nil {
			return err
		}

		// Another Machine starts with the volume.
		next := w.machine("next", []*cell{c}, withVolume("image"))
		if err := w.create(ctx, next); err != nil {
			return fmt.Errorf("the Machine %s gave the Volume image back:\n%w", m.Name, err)
		}
		if err := w.holds(ctx, next, "image", 3); err != nil {
			return err
		}
		if err := w.runsAt(ctx, m, 2); err != nil {
			return err
		}
		if m.Status.Host != h.Name() {
			return w.unexpected("the Machine is still on "+h.Name(), errors.New(machineLine(m)), 0)
		}
		return runsOn()
	}, TwoHosts)

// imported makes a Volume from an image that needs a pull Secret, and waits until it is there.
func (w *world) imported(ctx context.Context, name string) error {
	if w.fixture.Volume != nil {
		leaveOut(ctx, "the import from an image, as the fixture's storage would need a real one")
		return w.volume(ctx, name)
	}
	const registry = "registry.example.com"
	if err := w.central.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: "pull"}, Type: corev1.SecretTypeDockerConfigJson,
		Data: map[string][]byte{corev1.DockerConfigJsonKey: []byte(`{"auths":{"` + registry + `":{"username":"scenario","password":"scenario"}}}`)}}); err != nil {
		return err
	}
	if err := w.central.Create(ctx, &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: name}, Spec: storagev1alpha1.VolumeSpec{
		VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: w.volumeClass}, Size: resource.MustParse("1Gi"),
		Source: &storagev1alpha1.VolumeSource{Image: &storagev1alpha1.OCIImageSource{Reference: registry + "/disks/scenario:1", PullSecretRef: &storagev1alpha1.LocalObjectReference{Name: "pull"}}},
	}}); err != nil {
		return err
	}
	return w.volumeIs(ctx, name, "1Gi")
}

// grow makes a Volume larger, and waits until it is.
func (w *world) grow(ctx context.Context, name, size string) error {
	if err := w.central.Patch(ctx, &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: name}},
		client.RawPatch(mergePatch, fmt.Appendf(nil, `{"spec":{"size":%q}}`, size))); err != nil {
		return err
	}
	return w.volumeIs(ctx, name, size)
}

func (w *world) volumeIs(ctx context.Context, name, size string) error {
	least := resource.MustParse(size)
	return w.await(ctx, "the Volume "+name+" is Available with "+size, func() error {
		vol := &storagev1alpha1.Volume{}
		if err := w.central.Get(ctx, w.key(name), vol); err != nil {
			return err
		}
		if c := vol.Status.Capacity; vol.Status.Phase != storagev1alpha1.VolumePhaseAvailable || c == nil || c.Cmp(least) < 0 {
			return fmt.Errorf("%s; its capacity is %v", line(vol), c)
		}
		return nil
	}, w.inCentral("get volume "+name+" -o yaml"))
}

// edit changes the spec of m.
func (w *world) edit(ctx context.Context, m *computev1alpha1.Machine, change func(*computev1alpha1.MachineSpec)) error {
	base := m.DeepCopy()
	change(&m.Spec)
	return w.central.Patch(ctx, m, client.MergeFrom(base))
}

// watchRunning watches the copy name in c from now on. runsOn says whether it was Running
// all the while.
func (w *world) watchRunning(ctx context.Context, c *cell, name string) (runsOn func() error, err error) {
	var mu sync.Mutex
	var not []string
	ctx, cancel := context.WithCancel(ctx)
	w.atTheEnd(func(context.Context) error { cancel(); return nil })
	events, err := c.api.Watch(ctx, &runtimev1alpha1.MachineInstanceList{}, client.InNamespace(w.ns))
	if err != nil {
		return nil, err
	}
	go func() {
		defer events.Stop()
		for e := range events.ResultChan() {
			if i, ok := e.Object.(*runtimev1alpha1.MachineInstance); ok && i.Name == name && !running(i) {
				mu.Lock()
				not = append(not, line(i))
				mu.Unlock()
			}
		}
	}()
	return func() error {
		mu.Lock()
		defer mu.Unlock()
		if len(not) > 0 {
			return w.unexpected("the VM of "+name+" runs on while its Machine changes", errors.New(strings.Join(not, "; ")), 0, w.in(c, "get machineinstance "+name+" -o yaml"))
		}
		return nil
	}, nil
}

// attachment is a grant's at its provider.
type attachment struct {
	// id is the name it has there.
	id string
	// provider is the VolumePool or the NetworkPlugin.
	provider string
}

func volumeAttached(va *runtimev1alpha1.VolumeAttachment) attachment {
	a := attachment{id: va.BackendAttachmentID()}
	if ref := va.Spec.StorageProviderRef; ref != nil {
		a.provider = ref.Name
	}
	return a
}

func networkAttached(na *runtimev1alpha1.NetworkAttachment) attachment {
	a := attachment{id: na.BackendAttachmentID()}
	if ref := na.Spec.PluginRef; ref != nil {
		a.provider = ref.Name
	}
	return a
}

// attachment is that of the grant of m's present run for a volume or an interface, once the
// grant is ready.
func (w *world) attachment(ctx context.Context, m *computev1alpha1.Machine, name string) (attachment, error) {
	c, run, err := w.executionOf(ctx, m)
	if err != nil {
		return attachment{}, err
	}
	key := w.key(run + "." + name)
	va, na := &runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.NetworkAttachment{}
	if err := c.api.Get(ctx, key, va); err == nil {
		if va.Status.Phase != runtimev1alpha1.GrantPhaseReady {
			return attachment{}, errors.New(line(va))
		}
		return volumeAttached(va), nil
	}
	if err := c.api.Get(ctx, key, na); err != nil {
		return attachment{}, err
	}
	if na.Status.Phase != runtimev1alpha1.GrantPhaseReady {
		return attachment{}, errors.New(line(na))
	}
	return networkAttached(na), nil
}

// devices waits until the VM of m on h has the volumes and interfaces plugged, and until the
// provider and the host have those of unplugged as well, which the VM lacks.
func (w *world) devices(ctx context.Context, m *computev1alpha1.Machine, h *sim.Host, plugged, unplugged []string) error {
	return w.await(ctx, fmt.Sprintf("the VM of %s on %s has %v; the host has %v ready for it, and the VM does not", m.Name, h.Name(), plugged, unplugged), func() error {
		have, err := h.Devices(ctx)
		if err != nil {
			return err
		}
		for _, name := range slices.Concat(plugged, unplugged) {
			a, err := w.attachment(ctx, m, name)
			if err != nil {
				return err
			}
			if want := slices.Contains(plugged, name); slices.Contains(have, a.id) != want {
				return fmt.Errorf("the VM has %s: %t", name, !want)
			}
			at, err := w.whereIs(ctx, h, a)
			if err != nil {
				return err
			}
			if err := at.missing(); err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			at.leaveOut(ctx, a)
		}
		return nil
	}, w.inCentral("get machineinstances,volumeattachments,networkattachments -o yaml"))
}

// place is who has an attachment.
type place struct {
	backend, host, vm bool
	// answers says who can be asked at all. Of the others it is not known.
	answers halves
}

// halves are the two of a provider: its backend, and its plugin on a host.
type halves struct{ backend, host bool }

// missing is an error if a half that answers does not have the attachment.
func (p place) missing() error {
	if p.answers.backend && !p.backend || p.answers.host && !p.host {
		return fmt.Errorf("its backend has it: %s; the plugin of the host has it: %s", known(p.answers.backend, p.backend), known(p.answers.host, p.host))
	}
	return nil
}

func known(answers, has bool) string {
	if !answers {
		return "nobody says"
	}
	return strconv.FormatBool(has)
}

// outOfOrder: a half that answers let go of the attachment before one that comes first.
func (p place) outOfOrder() bool {
	return p.answers.backend && !p.backend && (p.host || p.vm) || p.answers.host && !p.host && p.vm
}

// leaveOut names each half that nobody answers for.
func (p place) leaveOut(ctx context.Context, a attachment) {
	for half, answers := range map[string]bool{"the backend": p.answers.backend, "the plugin on the host": p.answers.host} {
		if !answers {
			leaveOut(ctx, "not checked: when %s of %s has an attachment, as it does not say so (Fixture.Holdings)", half, a.provider)
		}
	}
}

// whoAnswers says which halves of provider can be asked for an attachment on h. Those of
// the simulated ones always can, so what they do not have is missing.
func (w *world) whoAnswers(all []sim.Holdings, h *sim.Host, provider string) halves {
	if slices.Contains([]string{wire.NetworkPlugin, wire.FlatNetworkPlugin, wire.VolumePool, wire.LocalEphemeralVolumePool}, provider) || w.fixture.Holdings != nil {
		return halves{backend: true, host: true}
	}
	// A caller's provider can have a simulated plugin on the hosts.
	part := "the plugin of " + provider + " on " + h.Name()
	return halves{host: slices.ContainsFunc(all, func(h sim.Holdings) bool { return h.Part == part })}
}

// whereIs asks from the backend to the VM. An attachment goes the other way: whoever has it
// no more when asked first, had it no more when those behind were asked.
func (w *world) whereIs(ctx context.Context, h *sim.Host, a attachment) (place, error) {
	all, err := w.holdings(ctx)
	if err != nil {
		return place{}, err
	}
	have, err := h.Devices(ctx)
	if err != nil {
		return place{}, err
	}
	backends, plugins := holders(all, a.id)
	return place{vm: slices.Contains(have, a.id), backend: len(backends) > 0, host: len(plugins) > 0, answers: w.whoAnswers(all, h, a.provider)}, nil
}

// givesBack takes a volume or an interface from m, whose VM runs on h, and checks the order
// in which it goes. unplugged: it is taken from the running VM as well, before anything else.
func (w *world) givesBack(ctx context.Context, m *computev1alpha1.Machine, h *sim.Host, name string, unplugged bool, grant client.Object, change func(*computev1alpha1.MachineSpec)) error {
	a, err := w.attachment(ctx, m, name)
	if err != nil {
		return err
	}
	c, run, err := w.executionOf(ctx, m)
	if err != nil {
		return err
	}
	if err := w.edit(ctx, m, change); err != nil {
		return err
	}
	key := w.key(run + "." + name)
	var early error
	err = w.await(ctx, "the grant "+key.Name+" is gone", func() error {
		granted := isGone(ctx, c.api, key, grant)
		now, err := w.whereIs(ctx, h, a)
		if err != nil {
			return err
		}
		now.vm = now.vm && unplugged
		if granted == nil && (now.backend || now.host || now.vm) || now.outOfOrder() {
			early = fmt.Errorf("the grant is there: %t; the backend has it: %s; the host has it: %s; the VM has it: %t", granted != nil,
				known(now.answers.backend, now.backend), known(now.answers.host, now.host), now.vm)
			return nil
		}
		return granted
	}, w.inCentral("get machineinstances,volumeattachments,networkattachments -o yaml"))
	if early != nil {
		return w.unexpected(fmt.Sprintf("the Machine %s gives %s back: it leaves the VM (if it can), then the host, then the backend, and its grant goes last", m.Name, name), early, 0,
			w.inCentral("get machineinstances,volumeattachments,networkattachments -o yaml"), "the computelet of "+h.Name())
	}
	return err
}
