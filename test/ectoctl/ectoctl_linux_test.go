// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package ectoctl_test runs the commands of ectoctl against a simulated environment.
package ectoctl_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/ectoctl"
	"github.com/ectobase/ectobase/internal/sim/wire"
	"github.com/ectobase/ectobase/pkg/sim"
	"github.com/ectobase/ectobase/pkg/simtest"
)

const (
	ns = "shop"
	// tenant is a user with what docs/operate/rbac.md gives to one, in ns.
	tenant = "tenant"
)

var binaries string

func TestMain(m *testing.M) {
	os.Exit(func() int {
		dir, err := os.MkdirTemp("", "ectoctl-test-")
		if err != nil {
			panic(err)
		}
		defer func() { _ = os.RemoveAll(dir) }()
		binaries = dir
		out, err := exec.Command("go", "build", "-o", dir, "github.com/ectobase/ectobase/cmd/ectoctl", "github.com/ectobase/ectobase/cmd/ectoctl-sim").CombinedOutput()
		if err != nil {
			panic(fmt.Sprintf("%v: %s", err, out))
		}
		logf.SetLogger(logr.Discard())
		// Nothing here may find the kubeconfig of whoever runs the tests.
		for k, v := range map[string]string{"HOME": dir, "KUBECONFIG": filepath.Join(dir, "none"), "ECTOBASE_SIM_BINARY": filepath.Join(dir, "ectoctl-sim")} {
			if err := os.Setenv(k, v); err != nil {
				panic(err)
			}
		}
		return m.Run()
	}())
}

// world is an environment, and a kubeconfig with the contexts central, tenant and one for
// each cell.
type world struct {
	*sim.Env
	t          *testing.T
	kubeconfig string
	central    client.Client
}

func start(t *testing.T, o sim.Options) *world {
	t.Helper()
	w := &world{Env: simtest.Start(t, o), t: t, kubeconfig: filepath.Join(t.TempDir(), "config")}
	all := clientcmdapi.NewConfig()
	add := func(name, file, as, namespace string) {
		c, err := clientcmd.LoadFromFile(file)
		if err != nil {
			t.Fatal(err)
		}
		from := c.Contexts[c.CurrentContext]
		user := c.AuthInfos[from.AuthInfo].DeepCopy()
		user.Impersonate = as
		all.Clusters[name], all.AuthInfos[name] = c.Clusters[from.Cluster], user
		all.Contexts[name] = &clientcmdapi.Context{Cluster: name, AuthInfo: name, Namespace: namespace}
	}
	central := wire.CentralKubeconfig(w.Dir())
	add("central", central, "", ns)
	add("tenant", central, tenant, ns)
	for _, c := range w.Cells() {
		add(c.Name(), wire.CellKubeconfig(w.Dir(), c.Name()), "", ns)
	}
	all.CurrentContext = "central"
	if err := clientcmd.WriteToFile(*all, w.kubeconfig); err != nil {
		t.Fatal(err)
	}

	scheme := runtime.NewScheme()
	for _, f := range []func(*runtime.Scheme) error{corev1.AddToScheme, rbacv1.AddToScheme, computev1alpha1.AddToScheme, runtimev1alpha1.AddToScheme, storagev1alpha1.AddToScheme} {
		if err := f(scheme); err != nil {
			t.Fatal(err)
		}
	}
	var err error
	if w.central, err = client.New(w.Central().Config(), client.Options{Scheme: scheme}); err != nil {
		t.Fatal(err)
	}
	w.create(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})
	role := metav1.ObjectMeta{Namespace: ns, Name: tenant}
	verbs := []string{"get", "list", "watch", "create", "update", "patch", "delete"}
	w.create(&rbacv1.Role{ObjectMeta: role, Rules: []rbacv1.PolicyRule{
		{APIGroups: []string{computev1alpha1.GroupName}, Resources: []string{"machines"}, Verbs: verbs},
		{APIGroups: []string{storagev1alpha1.GroupName}, Resources: []string{"volumes"}, Verbs: verbs}}})
	w.create(&rbacv1.RoleBinding{ObjectMeta: role, RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: tenant},
		Subjects: []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: tenant}}})
	return w
}

func (w *world) create(o client.Object) {
	w.t.Helper()
	if err := w.central.Create(w.t.Context(), o); err != nil {
		w.t.Fatal(err)
	}
}

// machine creates a VM with a disk and an interface.
func (w *world) machine(name string, change func(*computev1alpha1.Machine)) {
	w.t.Helper()
	at := metav1.ObjectMeta{Namespace: ns, Name: name}
	w.create(&storagev1alpha1.Volume{ObjectMeta: at, Spec: storagev1alpha1.VolumeSpec{
		VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: sim.VolumeClass}, Size: resource.MustParse("1Gi")}})
	m := &computev1alpha1.Machine{ObjectMeta: at, Spec: computev1alpha1.MachineSpec{
		Power:           computev1alpha1.PowerOn,
		MachineClassRef: computev1alpha1.LocalObjectReference{Name: sim.MachineClass},
		Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: sim.NetworkClass}}},
		Volumes:         []computev1alpha1.MachineVolume{{Name: "root", VolumeRef: computev1alpha1.LocalObjectReference{Name: name}}},
	}}
	if change != nil {
		change(m)
	}
	w.create(m)
}

func in(cell string) *metav1.LabelSelector {
	return &metav1.LabelSelector{MatchLabels: map[string]string{"cell": cell}}
}

func (w *world) get(name string) *computev1alpha1.Machine {
	w.t.Helper()
	m := &computev1alpha1.Machine{}
	if err := w.central.Get(context.WithoutCancel(w.t.Context()), client.ObjectKey{Namespace: ns, Name: name}, m); err != nil {
		w.t.Fatal(err)
	}
	return m
}

func (w *world) eventually(what string, is func() bool) {
	w.t.Helper()
	for end := time.Now().Add(2 * time.Minute); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
		if is() {
			return
		}
	}
	w.t.Fatalf("it did not happen: %s", what)
}

// said is what a call of ectoctl ended with.
type said struct {
	code     int
	out, err string
}

// ectoctl runs it in the context name.
func (w *world) ectoctl(name string, args ...string) said {
	return w.answering("", name, args...)
}

// answering is ectoctl at a terminal where somebody types answer; "" is no terminal.
func (w *world) answering(answer, name string, args ...string) said {
	w.t.Helper()
	var out, errs bytes.Buffer
	args = append(args, "--kubeconfig", w.kubeconfig, "--context", name)
	code := ectoctl.Main(w.t.Context(), ectoctl.IO{In: strings.NewReader(answer), Out: &out, Err: &errs, Terminal: answer != ""}, args)
	w.t.Logf("ectoctl %s: %d\n%s%s", strings.Join(args, " "), code, out.String(), errs.String())
	return said{code: code, out: out.String(), err: errs.String()}
}

// want checks how a call ended, and that it said each of text.
func (s said) want(t *testing.T, code int, text ...string) said {
	t.Helper()
	if s.code != code {
		t.Fatalf("it returned %d, want %d:\n%s%s", s.code, code, s.out, s.err)
	}
	for _, x := range text {
		if !strings.Contains(strings.Join(strings.Fields(s.out+s.err), " "), x) {
			t.Errorf("it does not say %q:\n%s%s", x, s.out, s.err)
		}
	}
	return s
}

// shell runs commands that ectoctl printed.
func (w *world) shell(commands string) {
	w.t.Helper()
	if _, err := exec.LookPath("kubectl"); err != nil {
		w.t.Fatal("the tests run the kubectl commands that ectoctl prints: ", err)
	}
	if out, err := exec.CommandContext(w.t.Context(), "sh", "-ec", commands).CombinedOutput(); err != nil {
		w.t.Fatalf("%s: %v\n%s", commands, err, out)
	}
}

func (w *world) narrow(m *computev1alpha1.Machine) bool {
	_, asked := m.Annotations[computev1alpha1.AnnotationMigrate]
	_, mode := m.Annotations[computev1alpha1.AnnotationMigrateMode]
	return asked || mode
}

// TestUsers does what the user of a namespace does, with the rights of one.
func TestUsers(t *testing.T) {
	w := start(t, sim.Options{Cells: 2, HostsPerCell: 2})
	ctx := t.Context()
	// The user's own selector takes both cells, in a form that a merge patch does not replace.
	own := &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "cell", Operator: metav1.LabelSelectorOpIn, Values: []string{"cell-1", "cell-2"}}}}
	w.machine("web", func(m *computev1alpha1.Machine) { m.Spec.CellSelector = own })
	w.ectoctl("tenant", "start", "web").want(t, 0, "web runs on host")

	w.ectoctl("tenant", "status", "web").want(t, 0, "web: Running", "It waits for nothing.", "volume web, Available 1Gi", "eth0: class standard",
		"You may not read:", "machineinstance web.e1", "whether central still hears from")
	if s := w.ectoctl("central", "status", "web").want(t, 0, "It waits for nothing."); strings.Contains(s.out, "may not read") {
		t.Errorf("an administrator may read all:\n%s", s.out)
	}
	report := map[string]any{}
	if err := json.Unmarshal([]byte(w.ectoctl("tenant", "status", "web", "-o", "json").want(t, 0).out), &report); err != nil {
		t.Fatal(err)
	}
	if report["state"] != "Running" || len(report["waitsFor"].([]any)) != 0 || len(report["notReadable"].([]any)) != 2 {
		t.Errorf("the report is %v", report)
	}
	w.ectoctl("tenant", "status", "nobody").want(t, 1, "there is no Machine nobody in the namespace shop")
	w.ectoctl("tenant", "status", "web", "-n", "default").want(t, 1, "forbidden")
	w.ectoctl("cell-1", "status", "web").want(t, 1, "this API server has no Machines", "--context")

	// The power switch.
	dry := w.ectoctl("tenant", "stop", "web", "--dry-run").want(t, 0)
	if m := w.get("web"); m.Spec.Power != computev1alpha1.PowerOn {
		t.Error("--dry-run changed something")
	}
	w.shell(dry.out)
	w.ectoctl("tenant", "stop", "web").want(t, 0, "web is off")
	w.ectoctl("tenant", "status", "web").want(t, 0, "web: Stopped", "It waits for nothing.")
	w.ectoctl("tenant", "restart", "web").want(t, 0, "web is off", "web runs on")
	w.shell(w.ectoctl("tenant", "restart", "web", "--dry-run").want(t, 0).out)
	w.ectoctl("tenant", "start", "web").want(t, 0, "web runs on")
	w.ectoctl("tenant", "stop", "nobody").want(t, 1, "there is no Machine nobody")

	// What a VM waits for.
	w.machine("far", func(m *computev1alpha1.Machine) { m.Spec.CellSelector = in("cell-9") })
	w.ectoctl("tenant", "start", "far", "--timeout=5s").want(t, 3, "after 5s far does not run", "HostScheduled=False/Unschedulable")
	w.ectoctl("tenant", "status", "far").want(t, 0, "far: Pending", "It waits:", "no cell takes it", "HostScheduled=False/Unschedulable", "What to do:")
	w.ectoctl("tenant", "move", "far", "--to", "cell-1", "--cell-selector", "cell=cell-1").want(t, 1, "runs nowhere")
	w.ectoctl("tenant", "stop", "far").want(t, 0, "has no place yet")
	w.machine("diskless", func(m *computev1alpha1.Machine) { m.Spec.Volumes[0].VolumeRef.Name = "missing" })
	w.ectoctl("tenant", "start", "diskless", "--timeout=3s").want(t, 3, "Volume missing does not exist")
	w.ectoctl("tenant", "status", "diskless").want(t, 0, "volume missing, does not exist", "there is no Volume missing for its disk root", "create it")

	const otherUID = "0f7e6a52-3c1d-4b8e-9a60-5d2c8b1e4f73"
	w.machine("picky", func(m *computev1alpha1.Machine) { m.Spec.Volumes[0].VolumeUID = otherUID })
	w.ectoctl("tenant", "start", "picky", "--timeout=3s").want(t, 3, "the Machine expects "+otherUID)
	w.ectoctl("tenant", "status", "picky").want(t, 0, "volume picky, Available, not the one that is expected 1Gi", "DelegationReady=False/VolumeUIDMismatch",
		"the Machine expects "+otherUID, "make the Machine anew")

	// A disk that is deleted while its VM runs.
	w.machine("keeps", nil)
	w.ectoctl("tenant", "start", "keeps").want(t, 0, "keeps runs on host")
	disk := &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "keeps"}}
	if err := w.central.Delete(ctx, disk); err != nil {
		t.Fatal(err)
	}
	w.eventually("the deleted Volume says that its VM has it", func() bool {
		err := w.central.Get(ctx, client.ObjectKeyFromObject(disk), disk)
		c := meta.FindStatusCondition(disk.Status.Conditions, storagev1alpha1.ConditionReady)
		return err == nil && c != nil && c.Reason == storagev1alpha1.ReasonInUse
	})
	w.ectoctl("tenant", "status", "keeps").want(t, 0, "keeps: Running", "It waits for nothing.", "volume keeps, Deleting 1Gi", "its data goes with the VM", "A deletion cannot be taken back.")
	if err := w.central.Delete(ctx, w.get("keeps")); err != nil {
		t.Fatal(err)
	}
	w.eventually("the deleted Volume goes with its VM", func() bool {
		return apierrors.IsNotFound(w.central.Get(ctx, client.ObjectKeyFromObject(disk), disk))
	})

	// The user may not order a recovery, whatever they say.
	w.ectoctl("tenant", "recover", "web", "--last-writes-may-be-lost").want(t, 1, "forbidden")

	// Moves.
	same := func(what string) {
		t.Helper()
		if m := w.get("web"); w.narrow(m) || !equality.Semantic.DeepEqual(m.Spec.CellSelector, own) {
			t.Errorf("after %s the Machine has %v and %v", what, m.Annotations, m.Spec.CellSelector)
		}
	}
	cellOf := func() string { return w.get("web").Status.Responsible.Name }
	here, there := cellOf(), "cell-1"
	if here == there {
		there = "cell-2"
	}
	w.ectoctl("tenant", "move", "web").want(t, 2, "--to CELL is missing")
	w.ectoctl("tenant", "move", "web", "--to", there).want(t, 1, "may not read the ComputeCell", "--cell-selector")
	w.ectoctl("tenant", "move", "web", "--to", there, "--cell-selector", "cell="+there).want(t, 0, "web moved from", "in the cell "+there)
	same("a move")
	w.ectoctl("central", "move", "web", "--to", here, "--live").want(t, 0, "in the cell "+here)
	same("a live move")
	was := w.get("web").Status.Host
	w.ectoctl("central", "move", "web", "--to", here).want(t, 0, "in the cell "+here)
	if now := w.get("web").Status.Host; now == was {
		t.Errorf("it is on %s still", now)
	}
	same("a move inside the cell")
	w.ectoctl("central", "move", "web", "--to", "cell-9").want(t, 1, "there is no ComputeCell cell-9")

	// The printed commands do the same.
	lines := strings.SplitN(w.ectoctl("central", "move", "web", "--to", there, "--dry-run").want(t, 0, "kubectl").out, "\n#", 2)
	same("a dry run")
	w.shell(lines[0])
	w.eventually("the move by kubectl", func() bool {
		return cellOf() == there && w.get("web").Status.State == computev1alpha1.MachineStateRunning
	})
	w.shell("#" + lines[1])
	same("the move by kubectl")

	// Refused: the VM is off, so it cannot move live. It is taken back.
	w.ectoctl("tenant", "stop", "web").want(t, 0)
	w.ectoctl("central", "move", "web", "--to", here, "--live").want(t, 1, "did not move: Blocked", "taken back")
	same("a refused move")
	w.ectoctl("central", "move", "web", "--to", here).want(t, 0, "in the cell "+here)
	w.ectoctl("tenant", "start", "web").want(t, 0)

	// A guest that does not shut down keeps the move open.
	host := func() *sim.Host {
		for _, c := range w.Cells() {
			for _, h := range c.Hosts() {
				if h.Name() == w.get("web").Status.Host {
					return h
				}
			}
		}
		t.Fatal("web has no host")
		return nil
	}()
	if err := host.IgnoreStops(ctx, true); err != nil {
		t.Fatal(err)
	}
	stopping := func() bool {
		c := meta.FindStatusCondition(w.get("web").Status.Conditions, computev1alpha1.ConditionMigration)
		return c != nil && c.Reason == computev1alpha1.ReasonStopping
	}
	for _, signal := range []syscall.Signal{syscall.SIGINT, syscall.SIGKILL} {
		cmd := exec.Command(filepath.Join(binaries, "ectoctl"), "--kubeconfig", w.kubeconfig, "move", "web", "--to", there)
		errs := &buffer{}
		cmd.Stderr = errs
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if t.Failed() {
				t.Logf("the move that is to get %s said:\n%s", signal, errs)
			}
		})
		w.eventually("the move waits for the guest", stopping)
		w.ectoctl("central", "status", "web").want(t, 0, "its guest shuts down at the old place")
		w.ectoctl("central", "move", "web", "--to", there).want(t, 1, "moves already")
		if err := cmd.Process.Signal(signal); err != nil {
			t.Fatal(err)
		}
		_ = cmd.Wait()
		t.Logf("%s:\n%s", signal, errs)
		if signal == syscall.SIGINT {
			if code := cmd.ProcessState.ExitCode(); code != 130 || !strings.Contains(errs.String(), "The move is taken back") {
				t.Errorf("an interrupted move returned %d:\n%s", code, errs)
			}
			same("an interrupted move")
		} else {
			if m := w.get("web"); !w.narrow(m) || !equality.Semantic.DeepEqual(m.Spec.CellSelector, in(there)) {
				t.Errorf("a killed move left %v and %v", m.Annotations, m.Spec.CellSelector)
			}
			// What it printed before puts that right.
			for line := range strings.Lines(errs.String()) {
				if line = strings.TrimSpace(line); strings.HasPrefix(line, "kubectl ") {
					w.shell(line)
				}
			}
			same("the command that it printed")
		}
		w.eventually("the move is given up", func() bool {
			m := w.get("web")
			return !computev1alpha1.MigrationActive(m.Status.Migration) && m.Status.State == computev1alpha1.MachineStateRunning
		})
		if cellOf() != here {
			t.Errorf("web is in %s", cellOf())
		}
	}
	// Not over in time is taken back too.
	w.ectoctl("central", "move", "web", "--to", there, "--timeout=5s").want(t, 1, "after 5s", "The move is taken back")
	same("a move that took too long")
	if err := host.IgnoreStops(ctx, false); err != nil {
		t.Fatal(err)
	}
}

// buffer is written to by a process while the test reads it.
type buffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *buffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *buffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

// TestOperators does an operator's work: cells, hosts, and the orders that take a word.
func TestOperators(t *testing.T) {
	w := start(t, sim.Options{Cells: 2, HostsPerCell: 2, BlockByAddress: true})
	ctx := t.Context()

	// Cells.
	w.ectoctl("central", "cell", "list").want(t, 0, "cell-1 Active yes yes 2/2 -")
	w.ectoctl("tenant", "cell", "list").want(t, 1, "forbidden")
	w.ectoctl("cell-1", "cell", "list").want(t, 1, "this API server has no ComputeCells")
	lifecycle := func(want computev1alpha1.CellLifecycle) {
		t.Helper()
		c := &computev1alpha1.ComputeCell{}
		if err := w.central.Get(ctx, client.ObjectKey{Name: "cell-1"}, c); err != nil {
			t.Fatal(err)
		}
		if c.Spec.Lifecycle != want {
			t.Errorf("the cell is %s, want %s", c.Spec.Lifecycle, want)
		}
	}
	w.ectoctl("central", "cell", "drain", "cell-1").want(t, 2, "no terminal", "--yes")
	w.answering("no\n", "central", "cell", "drain", "cell-1").want(t, 1, "Its VMs are not moved by that", "nothing was changed")
	lifecycle(computev1alpha1.CellActive)
	dry := w.ectoctl("central", "cell", "drain", "cell-1", "--dry-run").want(t, 0)
	lifecycle(computev1alpha1.CellActive)
	w.shell(dry.out)
	lifecycle(computev1alpha1.CellDraining)
	w.ectoctl("central", "cell", "drain", "cell-1").want(t, 0, "already")
	w.ectoctl("central", "cell", "list").want(t, 0, "cell-1 Draining yes no: Draining")
	w.answering("yes\n", "central", "cell", "activate", "cell-1").want(t, 0, "cell-1 is Active")
	lifecycle(computev1alpha1.CellActive)
	w.ectoctl("central", "cell", "drain", "cell-1", "--yes").want(t, 0)
	w.ectoctl("central", "cell", "cordon", "cell-1", "--yes").want(t, 0)
	lifecycle(computev1alpha1.CellCordoned)
	w.ectoctl("central", "cell", "cordon", "cell-9", "--yes").want(t, 1, "there is no ComputeCell cell-9")
	w.ectoctl("central", "cell", "activate", "cell-1", "--yes").want(t, 0)

	// Hosts.
	w.machine("web", func(m *computev1alpha1.Machine) { m.Spec.CellSelector = in("cell-1") })
	w.ectoctl("central", "start", "web").want(t, 0)
	host := w.get("web").Status.Host
	w.ectoctl("central", "host", "list").want(t, 1, "this API server has no Hosts", "--context")
	w.ectoctl("cell-1", "host", "list").want(t, 0, host+" yes no -")
	w.ectoctl("cell-1", "host", "drain", host).want(t, 2, "--yes")
	w.ectoctl("cell-1", "host", "drain", host, "--yes").want(t, 0, host+" is empty", "switch it off first")
	w.ectoctl("cell-1", "host", "list").want(t, 0, host+" yes no empty")
	if now := w.get("web").Status.Host; now == host {
		t.Errorf("web is on %s still", now)
	}
	w.ectoctl("cell-1", "host", "undrain", host, "--yes").want(t, 0, "takes VMs again")
	w.ectoctl("cell-1", "host", "undrain", host, "--yes").want(t, 0, "is not drained")
	w.ectoctl("cell-1", "host", "drain", "nobody", "--yes").want(t, 1, "there is no Host nobody")

	// A Machine whose own controller replaces it keeps its host.
	w.machine("node", func(m *computev1alpha1.Machine) {
		m.Spec.CellSelector, m.Spec.EvictionStrategy = in("cell-1"), computev1alpha1.EvictionStrategyExternal
	})
	w.ectoctl("central", "start", "node").want(t, 0)
	held := w.get("node").Status.Host
	w.ectoctl("cell-1", "host", "drain", held, "--yes", "--timeout=10s").want(t, 3, "after 10s "+held+" is not empty", "The drain goes on", "evictionStrategy External")
	if s := w.ectoctl("central", "status", "node").want(t, 0, "EvictionRequested=True/HostDrain"); strings.Contains(s.out, "delete it") {
		t.Errorf("a reported drain alone must not advise deletion:\n%s", s.out)
	}
	w.shell(w.ectoctl("cell-1", "host", "undrain", held, "--dry-run").want(t, 0).out)

	// The recovery of an epoch.
	epoch := w.get("web").Status.Epoch
	w.ectoctl("central", "recover", "web").want(t, 2, "may be missing", "--last-writes-may-be-lost")
	w.answering("y\n", "central", "recover", "web").want(t, 1, "nothing was changed")
	w.ectoctl("central", "recover", "web", "--dry-run").want(t, 0, fmt.Sprintf("%s=%d", computev1alpha1.AnnotationRecover, epoch))
	w.answering("yes\n", "central", "recover", "web").want(t, 0, "web runs on")
	if now := w.get("web").Status.Epoch; now <= epoch {
		t.Errorf("web is at epoch %d still", now)
	}

	// A Fence that still blocks a host which is off.
	f := w.lostHost("cell-1")
	cell1 := w.at("cell-1")
	w.ectoctl("cell-1", "confirm-off", f.Name).want(t, 2, "--evidence TEXT is missing")
	w.ectoctl("cell-1", "confirm-off", f.Name, "--evidence", " ").want(t, 2, "--evidence TEXT is missing")
	w.ectoctl("cell-1", "confirm-off", f.Name, "--evidence", "saw it").want(t, 2, "switched off, or it was restarted since it was lost", "destroys the data", f.Labels[runtimev1alpha1.LabelHost], "--host-is-off")
	w.ectoctl("central", "confirm-off", f.Name, "--evidence", "saw it").want(t, 1, "there is no Fence")
	w.ectoctl("cell-1", "confirm-off", f.Name, "--evidence", "it's off, ticket 4711", "--dry-run").want(t, 0, `'\''s off, ticket 4711`)
	w.answering("yes\n", "cell-1", "confirm-off", f.Name, "--evidence", "it's off, ticket 4711").want(t, 0, "it is confirmed", "delete fence "+f.Name)
	if err := cell1.Get(ctx, client.ObjectKeyFromObject(f), f); err != nil {
		t.Fatal(err)
	}
	if got := f.Annotations[runtimev1alpha1.AnnotationHostExclusionConfirmed]; got != "it's off, ticket 4711" {
		t.Errorf("the evidence is %q", got)
	}
}

func (w *world) at(cell string) client.Client {
	w.t.Helper()
	for _, c := range w.Cells() {
		if c.Name() == cell {
			cl, err := client.New(c.Config(), client.Options{Scheme: w.central.Scheme()})
			if err != nil {
				w.t.Fatal(err)
			}
			return cl
		}
	}
	w.t.Fatalf("no cell %s", cell)
	return nil
}

// lostHost cuts the power of web's host, and returns the Fence that still blocks it.
func (w *world) lostHost(cell string) *runtimev1alpha1.Fence {
	w.t.Helper()
	name := w.get("web").Status.Host
	for _, c := range w.Cells() {
		for _, h := range c.Hosts() {
			if h.Name() == name {
				if err := h.PowerOff(w.t.Context()); err != nil {
					w.t.Fatal(err)
				}
			}
		}
	}
	api, found := w.at(cell), &runtimev1alpha1.Fence{}
	w.eventually("a Fence of "+name+" is Complete", func() bool {
		list := &runtimev1alpha1.FenceList{}
		if err := api.List(w.t.Context(), list, client.MatchingLabels{runtimev1alpha1.LabelHost: name}); err != nil {
			w.t.Fatal(err)
		}
		for i := range list.Items {
			if f := &list.Items[i]; f.Spec.MachineRef.Name == "web" && meta.IsStatusConditionTrue(f.Status.Conditions, runtimev1alpha1.ConditionComplete) {
				found = f
				return true
			}
		}
		return false
	})
	return found
}

// TestALostCell: what is seen of its VMs is old, nothing recovers them, and the cell can be
// taken back once it is connected.
func TestALostCell(t *testing.T) {
	w := start(t, sim.Options{Cells: 2, HostsPerCell: 1})
	ctx := t.Context()
	w.machine("web", func(m *computev1alpha1.Machine) { m.Spec.CellSelector = in("cell-1") })
	w.ectoctl("tenant", "start", "web").want(t, 0)
	cell := w.Cells()[0]
	w.ectoctl("central", "readmit", "cell-1", "--yes").want(t, 0, "cell-1 is not lost")

	if err := cell.Disconnect(ctx); err != nil {
		t.Fatal(err)
	}
	is := func(name string, status metav1.ConditionStatus) func() bool {
		return func() bool {
			c := &computev1alpha1.ComputeCell{}
			if err := w.central.Get(ctx, client.ObjectKey{Name: "cell-1"}, c); err != nil {
				t.Fatal(err)
			}
			return meta.IsStatusConditionPresentAndEqual(c.Status.Conditions, name, status)
		}
	}
	w.eventually("the cell is Lost", is(computev1alpha1.ConditionLost, metav1.ConditionTrue))
	w.eventually("the Machine says so", func() bool {
		c := meta.FindStatusCondition(w.get("web").Status.Conditions, computev1alpha1.ConditionRecovery)
		return c != nil && c.Reason == computev1alpha1.ReasonAwaitingExclusion
	})
	w.ectoctl("central", "status", "web").want(t, 0, "This is old: central has not heard from the cell cell-1 for", "Recovery=False/AwaitingExclusion")
	w.ectoctl("tenant", "status", "web").want(t, 0, "What you see of it is old", "Recovery=False/AwaitingExclusion", "You may not read:")
	w.ectoctl("central", "cell", "list").want(t, 0, "cell-1 Active no no: Connected=False")
	w.ectoctl("central", "recover", "web", "--last-writes-may-be-lost").want(t, 1, "the cell of web is lost")
	w.ectoctl("central", "readmit", "cell-1", "--yes").want(t, 1, "does not hear from cell-1")
	w.ectoctl("central", "stop", "web", "--timeout=3s").want(t, 3, "after 3s web is not off")
	w.ectoctl("central", "start", "web", "--wait=false").want(t, 0, "is asked for")

	if err := cell.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	w.eventually("the cell is Connected", is(computev1alpha1.ConditionConnected, metav1.ConditionTrue))
	w.ectoctl("central", "readmit", "cell-1").want(t, 2, "none of them was started elsewhere", "--yes")
	w.ectoctl("central", "readmit", "cell-1", "--dry-run").want(t, 0, computev1alpha1.AnnotationReadmit+"=")
	w.ectoctl("central", "readmit", "cell-1", "--yes").want(t, 0, "cell-1 is taken back")
	w.ectoctl("central", "start", "web").want(t, 0, "web runs on")

	// Once more, and this time nothing of it runs: the VMs were started elsewhere, and
	// --yes no longer says enough.
	if err := cell.Disconnect(ctx); err != nil {
		t.Fatal(err)
	}
	w.eventually("the cell is Lost again", is(computev1alpha1.ConditionLost, metav1.ConditionTrue))
	c := &computev1alpha1.ComputeCell{}
	if err := w.central.Get(ctx, client.ObjectKey{Name: "cell-1"}, c); err != nil {
		t.Fatal(err)
	}
	from := client.MergeFrom(c.DeepCopy())
	metav1.SetMetaDataAnnotation(&c.ObjectMeta, computev1alpha1.AnnotationExclusionConfirmed, computev1alpha1.LossID(c))
	if err := w.central.Patch(ctx, c, from); err != nil {
		t.Fatal(err)
	}
	if err := cell.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	w.eventually("the cell is Connected again", is(computev1alpha1.ConditionConnected, metav1.ConditionTrue))
	w.ectoctl("central", "readmit", "cell-1", "--yes").want(t, 2, "none of the recovered epochs is left there", "--old-runs-are-gone")
}
