// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/sim/logs"
	"github.com/ectobase/ectobase/pkg/sim"
)

const (
	envBinary = "ECTOBASE_SIM_BINARY"
	// envCaller makes the test executable a program that starts an
	// environment and waits to be killed.
	envCaller = "TEST_SIM_CALLER"
)

func TestMain(m *testing.M) {
	if os.Getenv(envCaller) != "" {
		env, err := sim.Start(context.Background(), small)
		if err != nil {
			panic(err)
		}
		fmt.Println(env.Dir())
		_ = env.Wait()
		return
	}
	os.Exit(testMain(m))
}

func testMain(m *testing.M) int {
	dir, err := os.MkdirTemp("", "ectobase-sim-binary-")
	if err != nil {
		panic(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	binary := filepath.Join(dir, "ectobase-sim")
	if out, err := exec.Command("go", "build", "-o", binary, "github.com/ectobase/ectobase/cmd/ectobase-sim").CombinedOutput(); err != nil {
		panic(fmt.Sprintf("%v: %s", err, out))
	}
	if err := os.Setenv(envBinary, binary); err != nil {
		panic(err)
	}
	return m.Run()
}

var small = sim.Options{Cells: 1, HostsPerCell: 1}

// eventually waits until check returns "", which otherwise says what is
// still missing.
func eventually(t *testing.T, check func() string) {
	t.Helper()
	missing := ""
	for end := time.Now().Add(time.Minute); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if missing = check(); missing == "" {
			return
		}
	}
	t.Fatal(missing)
}

// processes are those of the environment in dir, by id: the simulator and
// its children work in it, or have it in their arguments.
func processes(t *testing.T, dir string) map[int]string {
	t.Helper()
	found := map[int]string{}
	entries, err := os.ReadDir("/proc")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid == os.Getpid() {
			continue
		}
		cwd, _ := os.Readlink(filepath.Join("/proc", e.Name(), "cwd"))
		args, _ := os.ReadFile(filepath.Join("/proc", e.Name(), "cmdline"))
		if strings.HasPrefix(cwd, dir) || strings.Contains(string(args), dir) {
			found[pid] = strings.ReplaceAll(string(args), "\x00", " ")
		}
	}
	return found
}

func noProcesses(t *testing.T, dir string) {
	t.Helper()
	eventually(t, func() string {
		if left := processes(t, dir); len(left) > 0 {
			return fmt.Sprintf("processes left behind: %v", left)
		}
		return ""
	})
}

func gone(t *testing.T, dir string) {
	t.Helper()
	eventually(t, func() string {
		if _, err := os.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
			return fmt.Sprintf("%s was not removed: %v", dir, err)
		}
		return ""
	})
}

func newClient(t *testing.T, cfg *rest.Config) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{computev1alpha1.AddToScheme, runtimev1alpha1.AddToScheme, storagev1alpha1.AddToScheme,
		networkingv1alpha1.AddToScheme, rbacv1.AddToScheme, coordinationv1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// run creates a Machine of class with a network and a volume on cell, and waits
// until it runs.
func run(t *testing.T, central client.Client, cell *sim.Cell, name, class string) (*computev1alpha1.Machine, *storagev1alpha1.Volume) {
	t.Helper()
	machine, volume := create(t, central, cell, name, class, sim.NetworkClass)
	becomes(t, central, machine, "run", func() bool { return machine.Status.State == computev1alpha1.MachineStateRunning })
	return machine, volume
}

func create(t *testing.T, central client.Client, cell *sim.Cell, name, class, network string) (*computev1alpha1.Machine, *storagev1alpha1.Volume) {
	t.Helper()
	meta := metav1.ObjectMeta{Namespace: "default", Name: name}
	volume := &storagev1alpha1.Volume{ObjectMeta: meta, Spec: storagev1alpha1.VolumeSpec{
		VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: sim.VolumeClass}, Size: resource.MustParse("1Gi")}}
	machine := &computev1alpha1.Machine{ObjectMeta: meta, Spec: computev1alpha1.MachineSpec{
		Power:           computev1alpha1.PowerOn,
		MachineClassRef: computev1alpha1.LocalObjectReference{Name: class},
		CellSelector:    &metav1.LabelSelector{MatchLabels: map[string]string{"cell": cell.Name()}},
		Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: network}}},
		Volumes:         []computev1alpha1.MachineVolume{{Name: "root", VolumeRef: &computev1alpha1.LocalObjectReference{Name: meta.Name}}},
	}}
	for _, o := range []client.Object{volume, machine} {
		if err := central.Create(t.Context(), o); err != nil {
			t.Fatal(err)
		}
	}
	return machine, volume
}

// becomes waits until is, of machine as it is read again and again.
func becomes(t *testing.T, central client.Client, machine *computev1alpha1.Machine, what string, is func() bool) {
	t.Helper()
	eventually(t, func() string {
		if err := central.Get(t.Context(), client.ObjectKeyFromObject(machine), machine); err != nil {
			return err.Error()
		}
		if !is() {
			return fmt.Sprintf("the Machine %s does not %s: %+v", machine.Name, what, machine.Status)
		}
		return ""
	})
}

// delegating creates a MachineClass whose Machines their cell recovers, and returns its name.
func delegating(t *testing.T, central client.Client) string {
	t.Helper()
	class := &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: "delegated"}, Spec: computev1alpha1.MachineClassSpec{
		Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
		Recovery:  &computev1alpha1.MachineClassRecovery{Delegated: true}}}
	if err := central.Create(t.Context(), class); err != nil {
		t.Fatal(err)
	}
	return class.Name
}

// TestMoves: what every environment can do for a Machine that moves. One moves live, and
// a cell may recover and move a delegated one by itself.
func TestMoves(t *testing.T) {
	env, err := sim.Start(t.Context(), sim.Options{Cells: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	logs.KeepOfFailed(t, env.Dir())
	central, cell := newClient(t, env.Central().Config()), env.Cells()[0]

	t.Run("live", func(t *testing.T) {
		m, _ := run(t, central, cell, "live", sim.MachineClass)
		from := m.Status.Host
		m.Annotations = map[string]string{computev1alpha1.AnnotationMigrate: "1", computev1alpha1.AnnotationMigrateMode: string(computev1alpha1.MigrationModeLive)}
		if err := central.Update(t.Context(), m); err != nil {
			t.Fatal(err)
		}
		becomes(t, central, m, "move live", func() bool {
			c := apimeta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionMigration)
			return m.Status.Epoch == 2 && m.Status.Host != from && c != nil && c.Reason == computev1alpha1.ReasonSucceeded && strings.HasPrefix(c.Message, "live:")
		})
	})
	t.Run("delegated", func(t *testing.T) {
		m, _ := run(t, central, cell, "delegated", delegating(t, central))
		if m.Status.DelegatedUpToEpoch <= m.Status.Epoch {
			t.Errorf("its cell has no epochs of its own: %+v", m.Status)
		}
	})
}

// runAndDelete runs a Machine with a network and a volume on cell, deletes
// it, and expects nothing of it to stay in central or the cell.
func runAndDelete(t *testing.T, env *sim.Env, cell *sim.Cell) {
	t.Helper()
	ctx, central, inCell := t.Context(), newClient(t, env.Central().Config()), newClient(t, cell.Config())
	machine, volume := run(t, central, cell, "vm-"+cell.Name(), sim.MachineClass)
	if !slices.ContainsFunc(cell.Hosts(), func(h *sim.Host) bool { return h.Name() == machine.Status.Host }) {
		t.Errorf("the Machine runs on %q, no host of %s", machine.Status.Host, cell.Name())
	}

	for _, o := range []client.Object{machine, volume} {
		if err := central.Delete(ctx, o); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, func() string {
		for _, c := range []client.Client{central, inCell} {
			lists := []client.ObjectList{&runtimev1alpha1.MachineInstanceList{}, &runtimev1alpha1.NetworkAttachmentList{}, &runtimev1alpha1.VolumeAttachmentList{}}
			if c == central {
				lists = append(lists, &computev1alpha1.MachineList{}, &storagev1alpha1.VolumeList{})
			}
			for _, l := range lists {
				if err := c.List(ctx, l); err != nil {
					return err.Error()
				}
				if n := metaLen(l); n > 0 {
					return fmt.Sprintf("%d of %T left", n, l)
				}
			}
		}
		return ""
	})
}

func metaLen(l client.ObjectList) int {
	switch l := l.(type) {
	case *runtimev1alpha1.MachineInstanceList:
		return len(l.Items)
	case *runtimev1alpha1.NetworkAttachmentList:
		return len(l.Items)
	case *runtimev1alpha1.VolumeAttachmentList:
		return len(l.Items)
	case *computev1alpha1.MachineList:
		return len(l.Items)
	case *storagev1alpha1.VolumeList:
		return len(l.Items)
	}
	panic(fmt.Sprintf("%T", l))
}

// TestTwoEnvironments: two run at the same time and do not meet. One of
// them, in a directory whose path is too long for sockets, is then stopped;
// the other one's simulator is killed.
func TestTwoEnvironments(t *testing.T) {
	long := filepath.Join(t.TempDir(), strings.Repeat("long/", 30))
	options := []sim.Options{{}, {Cells: 1, HostsPerCell: 1, Dir: long}}
	envs := make([]*sim.Env, len(options))
	ctx := make([]context.Context, len(options))
	cancel := make([]context.CancelFunc, len(options))
	started := make(chan error)
	for i, o := range options {
		ctx[i], cancel[i] = context.WithCancel(context.Background())
		defer cancel[i]()
		go func() {
			var err error
			envs[i], err = sim.Start(ctx[i], o)
			started <- err
		}()
	}
	for range options {
		if err := <-started; err != nil {
			t.Error(err)
		}
	}
	if t.Failed() {
		t.FailNow()
	}
	for i, want := range [][]string{{"cell-1-host-1", "cell-1-host-2", "cell-2-host-1", "cell-2-host-2"}, {"cell-1-host-1"}} {
		var got []string
		for _, c := range envs[i].Cells() {
			for _, h := range c.Hosts() {
				got = append(got, h.Name())
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("the hosts are %v, want %v", got, want)
		}
	}
	before := processes(t, envs[0].Dir())

	t.Run("a Machine runs, and its deletion leaves nothing", func(t *testing.T) {
		for _, env := range envs {
			logs.KeepOfFailed(t, env.Dir())
			for _, cell := range env.Cells() {
				runAndDelete(t, env, cell)
			}
		}
	})

	t.Run("the cells reach central with their certificates", func(t *testing.T) {
		for _, env := range envs {
			logs.KeepOfFailed(t, env.Dir())
			central := newClient(t, env.Central().Config())
			for _, cell := range env.Cells() {
				principal, err := cell.Principal()
				if err != nil {
					t.Fatal(err)
				}
				if principal.BearerToken != "" || principal.BearerTokenFile != "" || (len(principal.CertData) == 0 && principal.CertFile == "") {
					t.Errorf("%s has no certificate for central, or a token too", cell.Name())
				}
				eventually(t, func() string {
					c := &computev1alpha1.ComputeCell{}
					if err := central.Get(t.Context(), client.ObjectKey{Name: cell.Name()}, c); err != nil {
						return err.Error()
					}
					if apimeta.IsStatusConditionTrue(c.Status.Conditions, computev1alpha1.ConditionCredentialRenewal) {
						return ""
					}
					return fmt.Sprintf("the broker of %s reports no certificate: %+v", cell.Name(), c.Status.Conditions)
				})
			}
		}
	})

	t.Run("the files are the owner's only", func(t *testing.T) {
		for _, env := range envs {
			err := filepath.WalkDir(env.Dir(), func(path string, d fs.DirEntry, err error) error {
				if err != nil || d.Type()&fs.ModeSymlink != 0 {
					// The API servers' files come and go.
					if errors.Is(err, fs.ErrNotExist) {
						return nil
					}
					return err
				}
				info, err := d.Info()
				if errors.Is(err, fs.ErrNotExist) {
					return nil
				}
				if err == nil && info.Mode().Perm()&0o077 != 0 {
					t.Errorf("%s has mode %s", path, info.Mode())
				}
				return err
			})
			if err != nil {
				t.Error(err)
			}
		}
	})

	t.Run("a directory is one environment's", func(t *testing.T) {
		if _, err := sim.Start(t.Context(), sim.Options{Dir: long}); err == nil || !strings.Contains(err.Error(), "another environment runs in") {
			t.Errorf("a second environment in the same directory: %v", err)
		}
	})

	t.Run("the end of the context stops everything", func(t *testing.T) {
		cancel[1]()
		if err := envs[1].Wait(); err != nil {
			t.Error(err)
		}
		if left := processes(t, long); len(left) > 0 {
			t.Errorf("processes left behind: %v", left)
		}
		if err := envs[1].Stop(); err != nil {
			t.Error(err)
		}
		if _, err := os.Stat(filepath.Join(long, "sim.log")); err != nil {
			t.Error(err)
		}
		if _, err := os.Stat(filepath.Join(long, "tmp")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the temporary files stay: %v", err)
		}
	})

	t.Run("a killed simulator leaves no process", func(t *testing.T) {
		keep := t.TempDir()
		t.Setenv(logs.Dir, keep)
		// None was lost and started again since the start.
		after := processes(t, envs[0].Dir())
		simulator := 0
		for pid, args := range before {
			if after[pid] != args {
				t.Errorf("the process %q is gone", args)
			}
			if strings.HasSuffix(strings.TrimSpace(args), " serve") {
				simulator = pid
			}
		}
		// etcd and an API server per cell; for central kube-apiserver and
		// kube-controller-manager as well; and the simulator.
		if len(after) != 9 || simulator == 0 {
			t.Fatalf("the environment's processes are %v", after)
		}
		if err := syscall.Kill(simulator, syscall.SIGKILL); err != nil {
			t.Fatal(err)
		}
		err := envs[0].Wait()
		if err == nil || !strings.Contains(err.Error(), "signal: killed") {
			t.Errorf("Wait does not say what happened: %v", err)
		}
		if kept, _ := filepath.Glob(filepath.Join(keep, "*", "sim.log")); len(kept) != 1 || !strings.HasSuffix(err.Error(), filepath.Dir(kept[0])) {
			t.Errorf("it kept %v, and said %v", kept, err)
		}
		noProcesses(t, envs[0].Dir())
		gone(t, envs[0].Dir())
	})
}

// TestTheCallerIsKilled: a killed test, or one that Go's timeout ends, runs
// no cleanup.
func TestTheCallerIsKilled(t *testing.T) {
	caller := exec.Command(os.Args[0])
	caller.Env = append(os.Environ(), envCaller+"=1")
	caller.Stderr = os.Stderr
	out, err := caller.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := caller.Start(); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 4096)
	n, err := out.Read(b)
	if err != nil {
		t.Fatal(err)
	}
	dir := strings.TrimSpace(string(b[:n]))
	if len(processes(t, dir)) == 0 {
		t.Fatalf("no process of %q", dir)
	}
	if err := caller.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = caller.Wait()
	noProcesses(t, dir)
	gone(t, dir)
}

// temporary makes t's own directory the one for temporary directories, so
// that t can see what stays in it.
func temporary(t *testing.T) string {
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	return dir
}

func nothingLeft(t *testing.T, tmp string) {
	t.Helper()
	if left := processes(t, tmp); len(left) > 0 {
		t.Errorf("processes left behind: %v", left)
	}
	if entries, err := os.ReadDir(tmp); err != nil || len(entries) > 0 {
		t.Errorf("files left behind: %v %v", entries, err)
	}
}

// keeps sets the directory for the logs. The function checks that err names the one log there.
func keeps(t *testing.T) (check func(err error)) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("ECTOBASE_SIM_LOGS", dir)
	return func(err error) {
		t.Helper()
		kept, _ := filepath.Glob(filepath.Join(dir, "*", "sim.log"))
		if len(kept) != 1 || err == nil || !strings.Contains(err.Error(), "all of it is kept in "+filepath.Dir(kept[0])) {
			t.Errorf("it kept %v, and said %v", kept, err)
		}
	}
}

func TestAFailedStartLeavesItsLog(t *testing.T) {
	tmp, o, logKept := temporary(t), small, keeps(t)
	// etcd runs when kube-apiserver fails.
	real := os.Getenv("ECTOBASE_SIM_KUBERNETES_BINARIES")
	o.KubernetesBinaries = t.TempDir()
	for _, name := range []string{"etcd", "kube-controller-manager"} {
		if err := os.Symlink(filepath.Join(real, name), filepath.Join(o.KubernetesBinaries, name)); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(o.KubernetesBinaries, "kube-apiserver"), []byte("#!/bin/sh\necho no apiserver today >&2\nexit 3\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	_, err := sim.Start(t.Context(), o)
	if err == nil || !strings.Contains(err.Error(), "central: ") {
		t.Errorf("the error does not name the part that failed: %v", err)
	}
	if !errors.Is(err, sim.ErrStart) {
		t.Errorf("it is no ErrStart: %v", err)
	}
	logKept(err)
	nothingLeft(t, tmp)
}

func TestAStartThatIsCancelledLeavesNothing(t *testing.T) {
	tmp := temporary(t)
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		// The simulator has children: cancel in the middle.
		for len(processes(t, tmp)) < 3 && ctx.Err() == nil {
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
	}()
	if _, err := sim.Start(ctx, small); !errors.Is(err, context.Canceled) {
		t.Errorf("Start returned %v", err)
	}
	nothingLeft(t, tmp)
}

func TestTheStartHasALimit(t *testing.T) {
	tmp, o, logKept := temporary(t), small, keeps(t)
	o.StartTimeout = time.Second
	_, err := sim.Start(t.Context(), o)
	if err == nil || !strings.Contains(err.Error(), "not ready after 1s") {
		t.Errorf("Start returned %v", err)
	}
	logKept(err)
	nothingLeft(t, tmp)
}

func TestOptions(t *testing.T) {
	foreign := t.TempDir()
	if err := os.WriteFile(filepath.Join(foreign, "thesis.tex"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		o    sim.Options
		want string
	}{
		"cells":           {sim.Options{Cells: -1}, "must not be negative"},
		"hosts":           {sim.Options{HostsPerCell: 501}, "more than 1000 hosts"},
		"timings":         {sim.Options{Timings: "slow"}, `unknown timings "slow"`},
		"a plugin":        {sim.Options{Networks: []sim.Network{{Plugin: "a/b"}}}, `the network provider "a/b"`},
		"a second plugin": {sim.Options{Networks: []sim.Network{{Plugin: "a.example"}, {Plugin: "a.example"}}}, `two network providers "a.example"`},
		"an identity":     {sim.Options{Networks: []sim.Network{{Plugin: "a.example", ServiceAccount: sim.FlatNetworkPlugin}}}, "is a simulated provider's"},
		"kubernetes":      {sim.Options{KubernetesBinaries: foreign}, "the Kubernetes binaries"},
		"directory":       {sim.Options{Dir: foreign}, "is neither empty nor an environment's directory"},
		"binary":          {sim.Options{Binary: filepath.Join(foreign, "missing")}, "no such file"},
	} {
		t.Run(name, func(t *testing.T) {
			tmp := temporary(t)
			if _, err := sim.Start(t.Context(), tc.o); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Start returned %v, want %q", err, tc.want)
			}
			nothingLeft(t, tmp)
		})
	}
	if _, err := os.Stat(filepath.Join(foreign, "thesis.tex")); err != nil {
		t.Error(err)
	}
}

// TestImports: a consumer's test must not get Ginkgo's flags or Gomega's
// fail handler with this package.
func TestImports(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", "github.com/ectobase/ectobase/pkg/simtest").Output()
	if err != nil {
		t.Fatal(err)
	}
	const internal = "github.com/ectobase/ectobase/internal/"
	// The protocol with the environment, its kept logs, and what the API types need: to
	// validate, and to print themselves for kubectl. Neither has a dependency beyond apimachinery.
	allowed := []string{internal + "sim/wire", internal + "sim/logs", internal + "hostrange", internal + "cabundle", internal + "table"}
	for _, dep := range strings.Fields(string(out)) {
		if strings.HasPrefix(dep, "github.com/onsi/") || strings.HasPrefix(dep, internal) && !slices.Contains(allowed, dep) {
			t.Errorf("it imports %s", dep)
		}
	}
}
