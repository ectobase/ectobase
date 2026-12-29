// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/sim/logs"
	"github.com/ectobase/ectobase/pkg/sim"
)

// TestFaults: the faults that take effect, through an environment that is
// attached to. What the control plane makes of them is for the scenarios.
func TestFaults(t *testing.T) {
	// The path is too long for a socket.
	dir := filepath.Join(t.TempDir(), strings.Repeat("long/", 30))
	owner, err := sim.Start(context.Background(), sim.Options{Cells: 1, HostsPerCell: 1, Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = owner.Stop() }()
	logs.KeepOfFailed(t, dir)
	env, err := sim.Attach(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx, central, cell := t.Context(), env.Central(), env.Cells()[0]
	host := cell.Hosts()[0]
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	refused := func(err error, why string) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), why) {
			t.Errorf("got %v, want an error with %q", err, why)
		}
	}

	t.Run("the socket is the owner's", func(t *testing.T) {
		path, err := os.Readlink(filepath.Join(dir, "control.sock"))
		must(err)
		info, err := os.Stat(path)
		must(err)
		if info.Mode().Perm() != 0o600 || info.Mode().Type() != fs.ModeSocket {
			t.Errorf("its mode is %s", info.Mode())
		}
	})

	t.Run("what does not exist", func(t *testing.T) {
		refused(env.Provider("missing").Stop(ctx), `no provider "missing"`)
		refused(host.LoseAnswers(ctx, "GetMachine", 1), "only those of CreateMachine")
		refused(host.LoseAnswers(ctx, "CreateMachine", -1), "-1 answers")
		refused(host.DelaysCalls(ctx, "GetMachine", true), "only those of CreateMachine")
		refused(host.Transfers(ctx, "backwards"), `cannot go "backwards"`)
		refused(host.CrashAt(ctx, "later"), `no crash point "later"`)
		refused(host.TakesInterfaces(ctx, -1), "cannot take -1 interfaces")
	})

	leases := kube(t, central.Config()).CoordinationV1().Leases(computev1alpha1.CellNamespace)
	hostLeases := kube(t, cell.Config()).CoordinationV1().Leases(runtimev1alpha1.DefaultHostLeaseNamespace)
	renewed := func(leases interface {
		Get(context.Context, string, metav1.GetOptions) (*coordinationv1.Lease, error)
	}, name string) time.Time {
		t.Helper()
		l, err := leases.Get(ctx, name, metav1.GetOptions{})
		must(err)
		return l.Spec.RenewTime.Time
	}
	hostRenewed := func() time.Time { t.Helper(); return renewed(hostLeases, host.Name()) }
	cellRenewed := func() time.Time { t.Helper(); return renewed(leases, computev1alpha1.CellLeaseName(cell.Name())) }
	// silent checks that nothing renews for longer than a renewal's interval.
	silent := func(renewed func() time.Time, interval time.Duration) {
		t.Helper()
		before := renewed()
		time.Sleep(interval)
		if after := renewed(); !after.Equal(before) {
			t.Error("the Lease is still renewed")
		}
	}
	renews := func(renewed func() time.Time) {
		t.Helper()
		before := renewed()
		eventually(t, func() string {
			if renewed().Equal(before) {
				return "the Lease is not renewed again"
			}
			return ""
		})
	}

	t.Run("a host", func(t *testing.T) {
		for name, fault := range map[string]struct{ do, undo func(context.Context) error }{
			"killed": {host.Kill, host.Start}, "paused": {host.Pause, host.Resume}} {
			t.Run(name, func(t *testing.T) {
				must(fault.do(ctx))
				must(fault.do(ctx))
				silent(hostRenewed, 3*time.Second)
				must(fault.undo(ctx))
				must(fault.undo(ctx))
				renews(hostRenewed)
			})
		}
		must(host.Kill(ctx))
		refused(host.Pause(ctx), "does not run")
		refused(host.EndMachine(ctx, "missing"), `the Machine "missing" does not run on`)
		must(host.Reboot(ctx))
		renews(hostRenewed)
	})

	t.Run("the migration group the host reports, also after a reboot", func(t *testing.T) {
		api := newClient(t, cell.Config())
		reports := func(want string) {
			t.Helper()
			eventually(t, func() string {
				h := &runtimev1alpha1.Host{}
				if err := api.Get(ctx, client.ObjectKey{Name: host.Name()}, h); err != nil {
					return err.Error()
				}
				got, present := h.Labels[runtimev1alpha1.LabelMigrationGroup]
				if got != want || present != (want != "") {
					return fmt.Sprintf("migration group %q (present %t), want %q", got, present, want)
				}
				return ""
			})
		}
		reports("fake")
		// The runtime's group may have to be shortened to fit a label.
		const raw = "CPU rev. 2 / version 3"
		label, err := host.SetMigrationGroup(ctx, raw)
		must(err)
		if !strings.HasPrefix(label, "h-") {
			t.Fatalf("the group %q gives label %q", raw, label)
		}
		reports(label)
		group, err := host.MigrationGroup(ctx)
		must(err)
		if group != raw {
			t.Errorf("the runtime gives %q, want %q", group, raw)
		}
		_, err = host.SetMigrationGroup(ctx, "")
		must(err)
		reports("")
		must(host.PowerOff(ctx))
		_, err = host.SetMigrationGroup(ctx, "new")
		must(err)
		must(host.Start(ctx))
		reports("new")
		_, err = host.SetMigrationGroup(ctx, "fake")
		must(err)
		reports("fake")
	})

	t.Run("a crash at a point, and a start that waits for it", func(t *testing.T) {
		must(host.CrashAt(ctx, sim.CrashAfterCall))
		short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		if err := host.Start(short); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Start before the crash: %v", err)
		}
		runAndDeleteStarted := make(chan error, 1)
		go func() { runAndDeleteStarted <- host.Start(ctx) }()
		runAndDelete(t, env, cell)
		must(<-runAndDeleteStarted)
	})

	t.Run("a cell cut off", func(t *testing.T) {
		must(cell.Disconnect(ctx))
		silent(cellRenewed, 4*time.Second)
		must(cell.Connect(ctx))
		renews(cellRenewed)
	})

	t.Run("central", func(t *testing.T) {
		before, err := kube(t, central.Config()).CoreV1().Namespaces().Get(ctx, "default", metav1.GetOptions{})
		must(err)
		must(central.Stop(ctx))
		must(central.Stop(ctx))
		if _, err := kube(t, central.Config()).CoreV1().Namespaces().Get(ctx, "default", metav1.GetOptions{}); err == nil {
			t.Error("central's API answers")
		}
		must(env.Provider("fake.network.ectobase.dev").Stop(ctx))
		must(env.Provider("fake.network.ectobase.dev").Start(ctx))
		must(central.Start(ctx))
		must(central.Start(ctx))
		var after *corev1.Namespace
		after, err = kube(t, central.Config()).CoreV1().Namespaces().Get(ctx, "default", metav1.GetOptions{})
		must(err)
		if after.UID != before.UID {
			t.Error("central lost what it stored")
		}
		renews(cellRenewed)
		runAndDelete(t, env, cell)
	})

	t.Run("letting go, and the end", func(t *testing.T) {
		other, err := sim.Attach(dir)
		must(err)
		must(other.Stop())
		must(other.Wait())
		if len(processes(t, dir)) == 0 {
			t.Fatal("Stop of an attached environment stopped it")
		}
		must(owner.Stop())
		// The hosts were started again, and stopped now: that is no failure.
		log, err := os.ReadFile(filepath.Join(dir, "sim.log"))
		must(err)
		if strings.Contains(string(log), "a component failed") {
			t.Error("the log of an environment that was stopped tells a failure")
		}
		if err := env.Wait(); err == nil || !strings.Contains(err.Error(), "ended") {
			t.Errorf("Wait returned %v", err)
		}
		must(env.Stop())
		refused(host.Kill(ctx), "no environment runs there")
		_, err = sim.Attach(dir)
		refused(err, "no environment runs there")
	})
}

func kube(t *testing.T, cfg *rest.Config) *kubernetes.Clientset {
	t.Helper()
	c, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return c
}
