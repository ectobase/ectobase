// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/socket"
	"github.com/ectobase/ectobase/internal/sim/logs"
	"github.com/ectobase/ectobase/internal/sim/wire"
	"github.com/ectobase/ectobase/pkg/sim"
)

// TestBooks: what the check makes of the providers' answers, one thing at a time.
func TestBooks(t *testing.T) {
	const backend, plugin = "the backend of storage", "the volume plugin of host"
	before := []sim.Holdings{{Part: backend, Attachments: []string{"old"}, Blocks: []string{"earlier"}, Blocked: 2}, {Part: plugin}}
	for name, c := range map[string]struct {
		now     []sim.Holdings
		fences  map[types.UID]string
		decided map[types.UID]bool
		held    string // of the error about attachments
		cutOff  string // of the error about Fences and blocks
	}{
		"nothing": {now: before},
		"less than before": {
			now: []sim.Holdings{{Part: backend, Blocked: 2}, {Part: plugin}}},
		"a holder at the backend": {
			now:  []sim.Holdings{{Part: backend, Attachments: []string{"new", "old"}, Blocks: []string{"earlier"}, Blocked: 2}},
			held: "the backend of storage holds [new]"},
		"a disk on a host": {
			now:  []sim.Holdings{{Part: backend, Blocked: 2}, {Part: plugin, Attachments: []string{"new"}}},
			held: "the volume plugin of host holds [new]"},
		"a part that was not there before": {
			now:  []sim.Holdings{{Part: "another", Attachments: []string{"new"}}},
			held: "another holds [new]"},
		"a cell's range at the backend": {
			now:  []sim.Holdings{{Part: backend, Attachments: []string{"old"}, Blocks: []string{"earlier"}, Blocked: 2, Delegations: []string{"vm for cell one"}}},
			held: `the backend of storage still delegates ["vm for cell one"]`},
		"a block": {
			now:    []sim.Holdings{{Part: backend, Blocks: []string{"earlier", "now"}, Blocked: 3}},
			cutOff: `made 1 blocks, and keep ["the backend of storage: now"]`},
		"a block that came and went": {
			now:    []sim.Holdings{{Part: backend, Blocks: []string{"earlier"}, Blocked: 3}},
			cutOff: `made 1 blocks, and keep []`},
		"a Fence that came and went": {
			now: before, fences: map[types.UID]string{"1": "central: Fence vm.e1"},
			cutOff: "1 Fences: central: Fence vm.e1"},
		"a Fence that decided, and its block came and went": {
			now:    []sim.Holdings{{Part: backend, Blocks: []string{"earlier"}, Blocked: 3}},
			fences: map[types.UID]string{"1": "central: Fence vm.e1"}, decided: map[types.UID]bool{"1": true}},
		"a Fence that decided, and its block stays": {
			now:    []sim.Holdings{{Part: backend, Blocks: []string{"earlier", "now"}, Blocked: 3}},
			fences: map[types.UID]string{"1": "central: Fence vm.e1"}, decided: map[types.UID]bool{"1": true},
			cutOff: `made 1 blocks, and keep ["the backend of storage: now"]`},
		"another Fence than the one that decided": {
			now: before, fences: map[types.UID]string{"1": "central: Fence vm.e1", "2": "cell: Fence vm.e2"}, decided: map[types.UID]bool{"1": true},
			cutOff: "1 Fences: cell: Fence vm.e2"},
	} {
		t.Run(name, func(t *testing.T) {
			b := &books{before: map[string]sim.Holdings{}, fences: c.fences, decided: c.decided}
			for _, h := range before {
				b.before[h.Part] = h
			}
			says(t, "held", b.held(c.now), c.held)
			kept, made := b.blocks(c.now)
			says(t, "nobodyCutOff", b.nobodyCutOff(kept, made, &world{env: &sim.Env{}}), c.cutOff)
		})
	}
}

// says fails t unless err contains want; an empty want is for no error.
func says(t *testing.T, what string, err error, want string) {
	t.Helper()
	switch {
	case want == "" && err != nil:
		t.Errorf("%s: %v", what, err)
	case want != "" && (err == nil || !strings.Contains(err.Error(), want)):
		t.Errorf("%s: %v; want %q", what, err, want)
	}
}

// TestLeaks: the check after a scenario fails for what is left on purpose.
func TestLeaks(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "ectobase-sim")
	if out, err := exec.Command("go", "build", "-o", binary, "github.com/ectobase/ectobase/cmd/ectobase-sim").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	// The scenarios' clients complain without one.
	log.SetLogger(logr.Discard())
	env, err := sim.Start(t.Context(), sim.Options{Cells: 1, Binary: binary})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	logs.KeepOfFailed(t, env.Dir())
	fails := func(t *testing.T, want []string, steps func(context.Context, *world) error) {
		t.Helper()
		t.Setenv(logs.Dir, t.TempDir())
		r := scenario("leaks", "", steps).Check(t.Context(), env, Fixture{})
		if r.Outcome != Fail {
			t.Fatalf("it is a %s", r.Outcome)
		}
		for file, want := range map[string]string{"sim.log": "", "central.yaml": "kind: ComputeCell\n", "cell-1.yaml": "kind: Host\n"} {
			if b, err := os.ReadFile(filepath.Join(r.Kept, file)); err != nil || !strings.Contains(string(b), want) {
				t.Errorf("what is kept in %q: %d bytes of %s, without %q: %v", r.Kept, len(b), file, want, err)
			}
		}
		for _, s := range want {
			if !strings.Contains(r.Reason, s) {
				t.Errorf("it says %s\nwithout %q", r.Reason, s)
			}
		}
	}

	t.Run("nothing", func(t *testing.T) {
		r := scenario("leaks nothing", "", func(ctx context.Context, w *world) error {
			return w.create(ctx, w.machine("vm", w.cells))
		}).Check(t.Context(), env, Fixture{})
		if r.Outcome != Pass || len(r.LeftOut)+len(r.Blocks) > 0 || r.Kept != "" {
			t.Fatalf("%+v", r)
		}
	})
	t.Run("the objects of the moment", func(t *testing.T) {
		t.Setenv(logs.Dir, t.TempDir())
		var credential []byte
		r := scenario("fails", "", func(ctx context.Context, w *world) error {
			if err := w.volume(ctx, "disk"); err != nil {
				return err
			}
			vm := w.machine("vm", w.cells, withVolume("disk"))
			if err := w.create(ctx, vm); err != nil {
				return err
			}
			if err := w.holds(ctx, vm, "disk", 1); err != nil {
				return err
			}
			c, run, err := w.executionOf(ctx, vm)
			if err != nil {
				return err
			}
			grant := &runtimev1alpha1.VolumeAttachment{}
			if err := c.api.Get(ctx, w.key(run+"."+volumeName), grant); err != nil {
				return err
			}
			if a := grant.Status.Authorization; a != nil {
				credential = a.Credential
			}
			return errors.New("on purpose")
		}).Check(t.Context(), env, Fixture{})
		if r.Outcome != Fail || !strings.HasPrefix(r.Reason, "on purpose") || len(credential) == 0 {
			t.Fatalf("%+v; a credential of %d bytes", r, len(credential))
		}
		kept := map[string]string{}
		files, err := os.ReadDir(r.Kept)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range files {
			b, err := os.ReadFile(filepath.Join(r.Kept, f.Name()))
			if err != nil {
				t.Fatal(err)
			}
			kept[f.Name()] = string(b)
			if strings.Contains(string(b), string(credential)) || strings.Contains(string(b), base64.StdEncoding.EncodeToString(credential)) {
				t.Errorf("%s has the credential of the disk", f.Name())
			}
		}
		// The Machine is deleted when Check returns. The credential is on the grant of its run,
		// which is in the cell alone.
		for file, want := range map[string][]string{
			"central.yaml": {"kind: Machine\n", "kind: VolumeAttachment\n", "kind: Lease\n"},
			"cell-1.yaml":  {"kind: VolumeAttachment\n", "credential: left out\n"},
		} {
			for _, s := range want {
				if !strings.Contains(kept[file], s) {
					t.Errorf("%s is without %q", file, s)
				}
			}
		}
		if strings.Contains(kept["central.yaml"], "credential:") {
			t.Error("central.yaml has a credential")
		}
	})
	t.Run("a Fence that came and went", func(t *testing.T) {
		fails(t, []string{"cleaning up after the scenario", "1 Fences: central: Fence vm.e1: Manual"}, func(ctx context.Context, w *world) error {
			f := &runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: "vm.e1"},
				Spec: runtimev1alpha1.FenceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "vm", UID: "vm"}, Epoch: 1, Reason: runtimev1alpha1.FenceReasonManual}}
			if err := w.central.Create(ctx, f); err != nil {
				return err
			}
			return w.central.Delete(ctx, f)
		})
	})
	t.Run("a Fence after central was away", func(t *testing.T) {
		fails(t, []string{"cleaning up after the scenario", "1 Fences: central: Fence vm.e1: Manual"}, func(ctx context.Context, w *world) error {
			sees := func(expected string, sees bool) error {
				return w.await(ctx, expected, func() error {
					w.books.mu.Lock()
					defer w.books.mu.Unlock()
					if err := w.books.blind["central"]; (err == nil) != sees {
						return fmt.Errorf("the watch says: %v", err)
					}
					return nil
				})
			}
			for _, step := range []func() error{
				func() error { return w.env.Central().Stop(ctx) }, func() error { return sees("the watch ended with central", false) },
				func() error { return w.env.Central().Start(ctx) }, func() error { return sees("the watch goes on", true) },
			} {
				if err := step(); err != nil {
					return err
				}
			}
			f := &runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: "vm.e1"},
				Spec: runtimev1alpha1.FenceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "vm", UID: "vm"}, Epoch: 1, Reason: runtimev1alpha1.FenceReasonManual}}
			if err := w.central.Create(ctx, f); err != nil {
				return err
			}
			return w.central.Delete(ctx, f)
		})
	})
	t.Run("an interface on a host", func(t *testing.T) {
		host := env.Cells()[0].Hosts()[0].Name()
		conn, err := socket.Dial("unix://" + filepath.Join(wire.PluginDir(socketDir(t, env), host), wire.NetworkSocket))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		plugin, subject := networkpluginv1alpha1.NewNetworkPluginClient(conn), &corev1alpha1.NetworkSubject{MachineId: "leaked", Interface: "eth0"}
		fails(t, []string{"the network plugin of " + host + " holds [leaked]"}, func(ctx context.Context, w *world) error {
			w.patience = 10 * time.Second
			_, err := plugin.Attach(ctx, &networkpluginv1alpha1.AttachRequest{AttachmentId: "leaked", Subject: subject, Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
				AcceptedDeviceKinds: []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP},
				Host:                &corev1alpha1.HostIncarnation{Name: host, Uid: "leaked"}})
			return err
		})
		if _, err := plugin.Detach(t.Context(), &networkpluginv1alpha1.DetachRequest{AttachmentId: "leaked", Subject: subject, Epoch: 1}); err != nil {
			t.Fatal(err)
		}
	})
	// unheard is a scenario that deletes a VM while the provider of its network is away. The
	// provider's finalizer goes off its grants in the APIs of in, which says that the backend
	// holds nothing. Nobody asks the provider for these again, so the backend is never told.
	// (Without all of its finalizers central makes the grant anew, to have the range ended.)
	unheard := func(in func(w *world) []client.Client) func(context.Context, *world) error {
		return func(ctx context.Context, w *world) error {
			w.patience = 20 * time.Second
			m := w.machine("vm", w.cells)
			if err := w.create(ctx, m); err != nil {
				return err
			}
			// The VM may run before the backend has its interface, and would then leave nothing there.
			_, h, err := w.cellOf(ctx, m)
			if err != nil {
				return err
			}
			if _, err := w.holdingsWith(ctx, h); err != nil {
				return err
			}
			class := &networkingv1alpha1.NetworkAttachmentClass{}
			if err := w.central.Get(ctx, client.ObjectKey{Name: w.network.ClassName}, class); err != nil {
				return err
			}
			provider := env.Provider(class.Spec.Plugin)
			w.atTheEnd(provider.Start)
			if err := provider.Stop(ctx); err != nil {
				return err
			}
			if err := w.central.Delete(ctx, m); err != nil {
				return err
			}
			return w.await(ctx, "the grants are gone", func() error {
				var left []error
				for _, api := range in(w) {
					grants := &runtimev1alpha1.NetworkAttachmentList{}
					if err := api.List(ctx, grants, client.InNamespace(w.ns)); err != nil {
						return err
					}
					for i := range grants.Items {
						g := &grants.Items[i]
						left = append(left, errors.New(line(g)))
						was := g.DeepCopy()
						if !g.DeletionTimestamp.IsZero() && controllerutil.RemoveFinalizer(g, runtimev1alpha1.FinalizerNetworkProvider) {
							if err := api.Patch(ctx, g, client.MergeFromWithOptions(was, client.MergeFromWithOptimisticLock{})); client.IgnoreNotFound(err) != nil {
								return err
							}
						}
					}
				}
				return errors.Join(left...)
			})
		}
	}
	const network = "the backend of fake.network.ectobase.dev "
	t.Run("a grant at a backend", func(t *testing.T) {
		// Of the run, and of the assignment: its end would take the run's along.
		fails(t, []string{network + "holds [", network + "still delegates ["}, unheard(func(w *world) []client.Client { return []client.Client{w.central, w.cells[0].api} }))
	})
	t.Run("a cell's range at a backend", func(t *testing.T) {
		// The provider is told of the run's end once it is back.
		fails(t, []string{network + "still delegates ["}, unheard(func(w *world) []client.Client { return []client.Client{w.central} }))
	})
	t.Run("a provider under test", func(t *testing.T) {
		// Its class is the simulated one's: only what it says of itself counts here.
		f := Fixture{Volume: func(context.Context, *sim.Env, string) (string, error) { return sim.VolumeClass, nil }}
		idle := scenario("idle", "", func(context.Context, *world) error { return nil })
		if r := idle.Check(t.Context(), env, f); r.Outcome != Pass || len(r.LeftOut) != 1 || !strings.HasPrefix(r.LeftOut[0], "not checked: ") {
			t.Errorf("without holdings: %+v", r)
		}
		asked := 0
		t.Setenv(logs.Dir, t.TempDir())
		f.Holdings = func(context.Context, *sim.Env) ([]sim.Holdings, error) {
			asked++
			return []sim.Holdings{{Part: "its backend", Blocked: asked}}, nil
		}
		if r := idle.Check(t.Context(), env, f); r.Outcome != Fail || len(r.LeftOut) > 0 || !strings.Contains(r.Reason, "the providers made 1 blocks") {
			t.Errorf("with a block between two answers: %+v", r)
		}
	})
	t.Run("a lost host, with its Fence and its block", func(t *testing.T) {
		fails(t, []string{"cleaning up after the scenario", "1 Fences: cell-1: Fence vm.e2: HostLost", "the providers made 2 blocks", "the backend of simulated: address", "the backend of simulated: client"},
			func(ctx context.Context, w *world) error {
				m := w.machine("vm", w.cells)
				if err := w.create(ctx, m); err != nil {
					return err
				}
				c, h, err := w.cellOf(ctx, m)
				if err != nil {
					return err
				}
				w.atTheEnd(func(ctx context.Context) error { return w.returnHost(ctx, c, h) })
				if err := h.Kill(ctx); err != nil {
					return err
				}
				return w.recovered(ctx, m, m.Name, w.hostLost(c, m))
			})
	})
}

// socketDir is where the sockets of the hosts are: beside the control socket if
// that is a link, as their paths were too long for the environment's directory.
func socketDir(t *testing.T, env *sim.Env) string {
	t.Helper()
	if target, err := os.Readlink(wire.ControlSocket(env.Dir())); err == nil {
		return filepath.Dir(target)
	}
	return filepath.Join(env.Dir(), wire.Hosts)
}
