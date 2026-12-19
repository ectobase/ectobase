// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/ectobase/ectobase/internal/charttest"
)

// cellProcesses are the cell's two controller processes besides the broker
// (cell-controllers spec §5.1): Deployment and container name, and the
// Secret holding the process's certificate by default.
var cellProcesses = []struct{ name, secret string }{
	{"cell-scheduler", "ectobase-cell-scheduler"},
	{"cell-controller-manager", "ectobase-cell-controller-manager"},
}

// A cell renders the cell scheduler and the cell controller manager: each
// reaches only the cell-apiserver, with the shared cell kubeconfig whose
// certificate files come from its own Secret (mounted, so client-go reads
// a renewed certificate from the files), elects in ectobase-election, and
// is probed on /readyz. Neither takes --pool, and neither can turn
// election off.
func TestCellProcesses(t *testing.T) {
	objs := charttest.Render(t, chart, "-f", cellValues, "--set", "cellScheduler.replicas=2")
	for _, p := range cellProcesses {
		d := charttest.Find(t, objs, "Deployment", charttest.Release+"-"+p.name)
		args := charttest.ContainerArgs(t, d, p.name)
		for _, want := range []string{"--cell-kubeconfig=/etc/ectobase/cell-kubeconfig/kubeconfig", "--leader-election-namespace=ectobase-election"} {
			if !slices.Contains(args, want) {
				t.Errorf("%s args %q lack %s", p.name, args, want)
			}
		}
		for _, a := range args {
			if strings.HasPrefix(a, "--pool") || a == "--leader-elect=false" {
				t.Errorf("%s args carry %s", p.name, a)
			}
		}
		if auto, _, _ := unstructured.NestedBool(d.Object, "spec", "template", "spec", "automountServiceAccountToken"); auto {
			t.Errorf("%s mounts a ServiceAccount token", p.name)
		}
		grace := number(t, d, "spec", "template", "spec", "terminationGracePeriodSeconds")
		if grace < 25 {
			t.Errorf("%s: terminationGracePeriodSeconds %d, want at least 25 (15 s graceful shutdown plus the lead's release)", p.name, grace)
		}
		replicas := number(t, d, "spec", "replicas")
		want := int64(1)
		if p.name == "cell-scheduler" {
			want = 2
		}
		if replicas != want {
			t.Errorf("%s: %d replicas, want %d (a value)", p.name, replicas, want)
		}

		vols, _, _ := unstructured.NestedSlice(d.Object, "spec", "template", "spec", "volumes")
		var secret, configMap string
		for _, v := range vols {
			v := v.(map[string]any)
			switch v["name"] {
			case "cell":
				secret, _, _ = unstructured.NestedString(v, "secret", "secretName")
			case "cell-kubeconfig":
				configMap, _, _ = unstructured.NestedString(v, "configMap", "name")
			}
		}
		if secret != p.secret || configMap != charttest.Release+"-cell-kubeconfig" {
			t.Errorf("%s: volume cell from Secret %q, cell-kubeconfig from ConfigMap %q", p.name, secret, configMap)
		}
		ctr := charttest.Container(t, d, p.name)
		mounts, _, _ := unstructured.NestedSlice(ctr, "volumeMounts")
		paths := map[string]string{}
		for _, m := range mounts {
			m := m.(map[string]any)
			paths[fmt.Sprint(m["name"])] = fmt.Sprint(m["mountPath"])
		}
		if paths["cell"] != "/etc/ectobase/cell" || paths["cell-kubeconfig"] != "/etc/ectobase/cell-kubeconfig" || len(paths) != 2 {
			t.Errorf("%s mounts %v, want only its certificate and the cell kubeconfig", p.name, paths)
		}
		if path, _, _ := unstructured.NestedString(ctr, "readinessProbe", "httpGet", "path"); path != "/readyz" {
			t.Errorf("%s: readiness on %q", p.name, path)
		}
	}
	// The cell kubeconfig names the mounted files, not inlined data.
	cm := charttest.Find(t, objs, "ConfigMap", charttest.Release+"-cell-kubeconfig")
	kc, _, _ := unstructured.NestedString(cm.Object, "data", "kubeconfig")
	for _, want := range []string{"client-certificate: /etc/ectobase/cell/tls.crt", "client-key: /etc/ectobase/cell/tls.key"} {
		if !strings.Contains(kc, want) {
			t.Errorf("the cell kubeconfig lacks %q:\n%s", want, kc)
		}
	}
	// No PodDisruptionBudget: with one replica, minAvailable 1 would block
	// every drain of its node.
	for _, o := range objs {
		if o.GetKind() == "PodDisruptionBudget" {
			t.Errorf("the chart renders the PodDisruptionBudget %s", o.GetName())
		}
	}
}

// number is the number at path in obj, 0 if there is none.
func number(t *testing.T, obj *unstructured.Unstructured, path ...string) int64 {
	t.Helper()
	v, ok, _ := unstructured.NestedFieldNoCopy(obj.Object, path...)
	if !ok {
		return 0
	}
	n, err := strconv.ParseInt(fmt.Sprint(v), 10, 64)
	if err != nil {
		t.Fatalf("%s %v: %v", obj.GetName(), path, err)
	}
	return n
}

// Central renders neither process.
func TestCentralHasNoCellProcesses(t *testing.T) {
	for _, o := range charttest.Render(t, chart) {
		for _, p := range cellProcesses {
			if strings.Contains(o.GetName(), p.name) {
				t.Errorf("central renders %s %s", o.GetKind(), o.GetName())
			}
		}
	}
}

// The cell requires leader election and admits the controllers' Leases
// only in ectobase-election: values that say otherwise fail the render.
func TestCellProcessesRefuse(t *testing.T) {
	cell := func(set ...string) []string { return append([]string{"-f", cellValues}, set...) }
	for name, tt := range map[string]struct {
		args []string
		want string
	}{
		"scheduler without election":          {cell("--set", "cellScheduler.flags.leader-elect=false"), "cellScheduler.flags.leader-elect must stay true"},
		"controller manager without election": {cell("--set", "cellControllerManager.flags.leader-elect=false"), "cellControllerManager.flags.leader-elect must stay true"},
		"another election namespace":          {cell("--set", "cellScheduler.flags.leader-election-namespace=kube-system"), "must be ectobase-election"},
		"a pool for the scheduler":            {cell("--set", "cellScheduler.flags.pool=pool-a"), "cellScheduler.flags.pool"},
		"the broker elsewhere":                {cell("--set", "broker.flags.leader-election-namespace=kube-system"), "must be ectobase-election"},
		"the broker's host grace":             {cell("--set", "broker.flags.host-grace=2m"), "broker.flags.host-grace moved to CellConfiguration"},
		"the broker's quarantine":             {cell("--set", "broker.flags.lost-host-quarantine=3h"), "broker.flags.lost-host-quarantine moved to CellConfiguration"},
	} {
		if msg := charttest.RenderError(t, chart, tt.args...); !strings.Contains(msg, tt.want) {
			t.Errorf("%s: render error %q lacks %q", name, msg, tt.want)
		}
	}
}
