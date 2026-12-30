// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package ectoctl_test

import (
	"io"
	"strings"
	"testing"
	"time"

	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/ectoctl"
	"github.com/ectobase/ectobase/pkg/sim"
)

// terminal is a call of ectoctl console at a terminal.
type terminal struct {
	w         *world
	keys      *io.PipeWriter
	out, errs *buffer
	exit      chan int
}

func (w *world) console(context, vm string) *terminal {
	in, keys := io.Pipe()
	c := &terminal{w: w, keys: keys, out: &buffer{}, errs: &buffer{}, exit: make(chan int, 1)}
	streams := ectoctl.IO{In: in, Out: c.out, Err: c.errs, Terminal: true, Raw: func() (func(), error) { return func() {}, nil }}
	go func() {
		c.exit <- ectoctl.Main(w.t.Context(), streams, []string{"console", vm, "--kubeconfig", w.kubeconfig, "--context", context})
	}()
	return c
}

func (c *terminal) types(keys string) {
	c.w.t.Helper()
	if _, err := c.keys.Write([]byte(keys)); err != nil {
		c.w.t.Fatal(err)
	}
}

// shows types text until the guest sends it back: what is typed without a session is lost.
func (c *terminal) shows(text string) {
	c.w.t.Helper()
	c.w.eventually("the guest answers "+text, func() bool {
		c.types(text)
		time.Sleep(200 * time.Millisecond)
		return contains(c.out, text)
	})
}

func (c *terminal) ends(code int, text string) {
	c.w.t.Helper()
	select {
	case got := <-c.exit:
		if got != code || !contains(c.errs, text) {
			c.w.t.Errorf("it returned %d, want %d and %q:\n%s", got, code, text, c.errs)
		}
	case <-time.After(time.Minute):
		c.w.t.Fatalf("it goes on:\n%s", c.errs)
	}
}

// TestConsole follows a VM with one call of ectoctl console, and has another one take over.
func TestConsole(t *testing.T) {
	w := start(t, sim.Options{})
	w.machine("web", func(m *computev1alpha1.Machine) { m.Spec.CellSelector = in("cell-1") })
	w.eventually("web runs", func() bool { return w.get("web").Status.State == computev1alpha1.MachineStateRunning })

	w.console("tenant", "web").ends(1, "machines/console")
	role := metav1.ObjectMeta{Namespace: ns, Name: "vm-console"}
	w.create(&rbacv1.Role{ObjectMeta: role, Rules: []rbacv1.PolicyRule{{APIGroups: []string{computev1alpha1.GroupName}, Resources: []string{"machines/console"}, Verbs: []string{"get", "create"}}}})
	w.create(&rbacv1.RoleBinding{ObjectMeta: role, RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: role.Name},
		Subjects: []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: tenant}}})
	time.Sleep(time.Second) // kube-apiserver has to see the role

	c := w.console("tenant", "web")
	c.shows("one")
	w.ectoctl("central", "move", "web", "--to", "cell-2", "--live").want(t, 0)
	c.shows("two")
	w.eventually("it says that the session moved", func() bool { return contains(c.errs, "web: the console is open again") })

	atTheCell := w.console("cell-2", "web")
	atTheCell.shows("three")
	c.ends(1, "the console of web is closed")
	atTheCell.shows("\x04") // ctrl-D reaches the guest
	atTheCell.types("\x1d")
	atTheCell.ends(0, "left the console of web")

	again := w.console("cell-2", "web")
	again.shows("four")
	again.types("\x1d")
	again.ends(0, "left the console of web")
	w.console("cell-1", "web").ends(1, "this cell has no VM web")
	w.console("tenant", "nothing").ends(1, "there is no Machine nothing")
}

func contains(b *buffer, text string) bool { return strings.Contains(b.String(), text) }
