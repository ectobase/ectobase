// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/ectobase/ectobase/internal/charttest"
)

const chart = "../../deploy/helm/ectobase"

// everything turns on every component of central: a broker running in
// central, reaching its cell through a kubeconfig Secret, and access for
// another.
var everything = []string{
	"--set-json", `brokers=[{"name":"pool-a","pool":"pool-a","cellKubeconfigSecret":"pool-a-cell"}]`,
	"--set-json", `brokerAccess=["pool-b"]`,
}

// cellValues is a cell with every component: ci/pool-values.yaml.
const cellValues = chart + "/ci/pool-values.yaml"

// renders are the chart's renders the tests check: its defaults, every
// component, and each ci/*-values.yaml.
func renders(t *testing.T) map[string][]*unstructured.Unstructured {
	t.Helper()
	r := map[string][]*unstructured.Unstructured{
		"defaults":   charttest.Render(t, chart),
		"everything": charttest.Render(t, chart, everything...),
	}
	files, err := filepath.Glob(chart + "/ci/*-values.yaml")
	if err != nil || len(files) == 0 {
		t.Fatalf("no ci values files: %v", err)
	}
	for _, f := range files {
		r[filepath.Base(f)] = charttest.Render(t, chart, "-f", f)
	}
	return r
}

// rules returns the rules of every Role and ClusterRole, by
// "<kind> <name>".
func rules(t *testing.T, objs []*unstructured.Unstructured) map[string][]map[string]any {
	t.Helper()
	out := map[string][]map[string]any{}
	for _, o := range objs {
		if o.GetKind() != "Role" && o.GetKind() != "ClusterRole" {
			continue
		}
		rs, _, err := unstructured.NestedSlice(o.Object, "rules")
		if err != nil {
			t.Fatalf("%s %s: %v", o.GetKind(), o.GetName(), err)
		}
		for _, r := range rs {
			out[o.GetKind()+" "+o.GetName()] = append(out[o.GetKind()+" "+o.GetName()], r.(map[string]any))
		}
	}
	return out
}

func strs(v any) []string {
	var s []string
	for _, x := range v.([]any) {
		s = append(s, x.(string))
	}
	return s
}

// grants reports whether a rule grants verb on resource of the core group.
func grants(rule map[string]any, resource, verb string) bool {
	groups, resources, verbs := strs(rule["apiGroups"]), strs(rule["resources"]), strs(rule["verbs"])
	return (slices.Contains(groups, "") || slices.Contains(groups, "*")) &&
		(slices.Contains(resources, resource) || slices.Contains(resources, "*")) &&
		(slices.Contains(verbs, verb) || slices.Contains(verbs, "*"))
}

// No core component reads Secrets: no role of the chart grants any access
// to them.
func TestNoRoleGrantsSecrets(t *testing.T) {
	for render, objs := range renders(t) {
		for role, rs := range rules(t, objs) {
			for _, r := range rs {
				for _, verb := range []string{"get", "list", "watch", "create", "update", "patch", "delete"} {
					if grants(r, "secrets", verb) {
						t.Errorf("%s: %s grants %s on secrets: %v", render, role, verb, r)
					}
				}
			}
		}
	}
}

// brokerAccess makes no non-expiring legacy ServiceAccount token: the
// broker's token is requested (TokenRequest, docs/deployment.md).
func TestBrokerAccessMakesNoLegacyToken(t *testing.T) {
	for render, objs := range renders(t) {
		for _, o := range objs {
			if o.GetKind() == "Secret" && o.Object["type"] == "kubernetes.io/service-account-token" {
				t.Errorf("%s: Secret %s is a legacy ServiceAccount token", render, o.GetName())
			}
		}
	}
	charttest.Find(t, charttest.Render(t, chart, everything...), "ServiceAccount", charttest.Release+"-broker-pool-b")
}

// No role of the chart lets anyone create namespaces: a cell has none
// (cell-apiserver spec §3.4), and nothing creates them in central.
func TestNoRoleCreatesNamespaces(t *testing.T) {
	for render, objs := range renders(t) {
		for role, rs := range rules(t, objs) {
			for _, r := range rs {
				if grants(r, "namespaces", "create") {
					t.Errorf("%s: %s grants create on namespaces", render, role)
				}
			}
		}
	}
}

// TestApiserverMode: apiserver.mode selects what the apiserver serves; the
// removed apiserver.groups and mode pool fail the render instead of being
// ignored (Helm ignores unknown values, which would make a pool central).
func TestApiserverMode(t *testing.T) {
	if msg := charttest.RenderError(t, chart, "--set", "apiserver.groups=runtime"); !strings.Contains(msg, "apiserver.groups was replaced by apiserver.mode") {
		t.Errorf("apiserver.groups: got %q", msg)
	}
	if msg := charttest.RenderError(t, chart, "--set", "apiserver.mode=pool"); !strings.Contains(msg, "apiserver.mode pool was removed") {
		t.Errorf("apiserver.mode=pool: got %q", msg)
	}
	if msg := charttest.RenderError(t, chart, "--set", "apiserver.mode=all"); !strings.Contains(msg, `apiserver.mode must be "central" or "cell"`) {
		t.Errorf("apiserver.mode=all: got %q", msg)
	}
	for values, want := range map[string]string{"": "--mode=central", cellValues: "--mode=cell"} {
		args := []string{}
		if values != "" {
			args = append(args, "-f", values)
		}
		got := charttest.ContainerArgs(t, charttest.Find(t, charttest.Render(t, chart, args...), "Deployment", charttest.Release+"-apiserver"), "apiserver")
		if !slices.Contains(got, want) {
			t.Errorf("%s: apiserver args %q lack %s", values, got, want)
		}
	}
}

// secretVolumes returns the names of the Secrets a workload's pod mounts.
func secretVolumes(w *unstructured.Unstructured) []string {
	vols, _, _ := unstructured.NestedSlice(w.Object, "spec", "template", "spec", "volumes")
	var names []string
	for _, v := range vols {
		if s, ok, _ := unstructured.NestedString(v.(map[string]any), "secret", "secretName"); ok {
			names = append(names, s)
		}
	}
	return names
}

// automount reports a pod's or ServiceAccount's automountServiceAccountToken
// (true when unset, as Kubernetes defaults it).
func automount(obj map[string]any, path ...string) bool {
	v, ok, _ := unstructured.NestedBool(obj, append(path, "automountServiceAccountToken")...)
	return !ok || v
}

// TestCellMode: a cell (cell-apiserver spec §5, §7) is a standalone
// cell-apiserver on a NodePort with installer-issued certificates, a
// computelet Deployment per host with that host's certificate alone, and
// nothing granted in the pool's Kubernetes.
func TestCellMode(t *testing.T) {
	objs := charttest.Render(t, chart, "-f", cellValues)

	api := charttest.Find(t, objs, "Deployment", charttest.Release+"-apiserver")
	args := charttest.ContainerArgs(t, api, "apiserver")
	for _, want := range []string{"--mode=cell", "--client-ca-file=/etc/ectobase/tls/ca.crt", "--pool=pool-a",
		"--host-lease-duration-min=20s", "--host-lease-duration-max=60s"} {
		if !slices.Contains(args, want) {
			t.Errorf("apiserver args %q lack %s", args, want)
		}
	}
	if got := secretVolumes(api); !slices.Contains(got, "ectobase-cell-tls") {
		t.Errorf("the apiserver mounts %v, not ectobase-cell-tls", got)
	}
	svc := charttest.Find(t, objs, "Service", charttest.Release+"-apiserver")
	if typ, _, _ := unstructured.NestedString(svc.Object, "spec", "type"); typ != "NodePort" {
		t.Errorf("the apiserver Service is %q, want NodePort", typ)
	}
	ports, _, _ := unstructured.NestedSlice(svc.Object, "spec", "ports")
	if len(ports) != 1 || fmt.Sprint(ports[0].(map[string]any)["nodePort"]) != "30443" {
		t.Errorf("the apiserver Service's ports %v, want nodePort 30443", ports)
	}

	for _, o := range objs {
		switch o.GetKind() {
		case "APIService", "DaemonSet":
			t.Errorf("a cell renders %s %s", o.GetKind(), o.GetName())
		case "ServiceAccount":
			if automount(o.Object) {
				t.Errorf("ServiceAccount %s mounts its token", o.GetName())
			}
		case "Deployment":
			if automount(o.Object, "spec", "template", "spec") {
				t.Errorf("Deployment %s mounts a ServiceAccount token", o.GetName())
			}
		}
	}

	hosts := map[string]string{"host-1": "kind-worker", "host-2": "kind-worker2"}
	storage := map[string]string{"host-1": "172.18.0.3", "host-2": "172.18.0.4"}
	for host, node := range hosts {
		d := charttest.Find(t, objs, "Deployment", charttest.Release+"-computelet-"+host)
		if s, _, _ := unstructured.NestedString(d.Object, "spec", "strategy", "type"); s != "Recreate" {
			t.Errorf("%s: strategy %q, want Recreate", host, s)
		}
		if r, _, _ := unstructured.NestedFieldNoCopy(d.Object, "spec", "replicas"); fmt.Sprint(r) != "1" {
			t.Errorf("%s: %v replicas, want 1", host, r)
		}
		if n, _, _ := unstructured.NestedString(d.Object, "spec", "template", "spec", "nodeSelector", "kubernetes.io/hostname"); n != node {
			t.Errorf("%s: pinned to %q, want %s", host, n, node)
		}
		args := charttest.ContainerArgs(t, d, "computelet")
		for _, want := range []string{"--host-name=" + host, "--pool=pool-a", "--cell-kubeconfig=/etc/ectobase/cell-kubeconfig/kubeconfig",
			"--storage-address=" + storage[host], "--host-lock-file=/run/ectobase/computelet.lock"} {
			if !slices.Contains(args, want) {
				t.Errorf("%s: args %q lack %s", host, args, want)
			}
		}
		if got := secretVolumes(d); !slices.Equal(got, []string{"ectobase-hypervisor-" + host}) {
			t.Errorf("%s mounts the Secrets %v, want only ectobase-hypervisor-%s", host, got, host)
		}
	}

	broker := charttest.Find(t, objs, "Deployment", charttest.Release+"-broker-pool-a")
	bargs := charttest.ContainerArgs(t, broker, "broker")
	if !slices.Contains(bargs, "--cell-kubeconfig=/etc/ectobase/cell-kubeconfig/kubeconfig") {
		t.Errorf("broker args %q lack --cell-kubeconfig", bargs)
	}
	for _, a := range bargs {
		if strings.HasPrefix(a, "--leader-election-namespace=") && a != "--leader-election-namespace=ectobase-election" {
			t.Errorf("the broker elects elsewhere than in the cell's ectobase-election: %s", a)
		}
	}
	if got := secretVolumes(broker); !slices.Contains(got, "ectobase-cell-broker") {
		t.Errorf("the broker mounts %v, not ectobase-cell-broker", got)
	}
	charttest.Find(t, objs, "ConfigMap", charttest.Release+"-cell-kubeconfig")
}

// A cell's pool Kubernetes grants the cell's components nothing of the
// runtime group, Leases, Events or namespaces (cell-apiserver spec §6, §7).
func TestCellGrantsNothing(t *testing.T) {
	for role, rs := range rules(t, charttest.Render(t, chart, "-f", cellValues)) {
		for _, r := range rs {
			groups, resources := strs(r["apiGroups"]), strs(r["resources"])
			if slices.Contains(groups, "runtime.ectobase.dev") || slices.Contains(groups, "coordination.k8s.io") ||
				slices.Contains(resources, "events") || slices.Contains(resources, "namespaces") || slices.Contains(resources, "*") {
				t.Errorf("%s grants %v", role, r)
			}
		}
	}
}

// What a cell, or a broker of one, refuses to render.
func TestCellRejects(t *testing.T) {
	cell := func(set ...string) []string { return append([]string{"-f", cellValues}, set...) }
	for name, tt := range map[string]struct {
		args []string
		want string
	}{
		"no server":                         {cell("--set", "cell.server="), "cell.server is required in cell mode"},
		"no pool":                           {cell("--set", "cell.pool="), "cell.pool is required in cell mode"},
		"cert-manager":                      {cell("--set", "certManager.enabled=true"), "certManager.enabled needs apiserver.mode central"},
		"a supplied serving secret":         {cell("--set", "apiserver.tls.existingSecret=mine"), "apiserver.tls.existingSecret needs apiserver.mode central"},
		"a host name that is no label":      {cell("--set-json", `cell.hosts=[{"name":"Host_1","node":"n","storageAddresses":["10.0.0.1"]}]`), `"Host_1" is not a host name`},
		"a host without a node":             {cell("--set-json", `cell.hosts=[{"name":"host-1","storageAddresses":["10.0.0.1"]}]`), "cell.hosts[].node is required"},
		"a host without storage":            {cell("--set-json", `cell.hosts=[{"name":"host-1","node":"n"}]`), "cell.hosts[].storageAddresses is required"},
		"a host twice":                      {cell("--set-json", `cell.hosts=[{"name":"h","node":"n","storageAddresses":["10.0.0.1"]},{"name":"h","node":"m","storageAddresses":["10.0.0.2"]}]`), `cell.hosts: "h" twice`},
		"the controller manager":            {cell("--set", "controllerManager.enabled=true"), "controllerManager.enabled needs apiserver.mode central"},
		"broker access":                     {cell("--set-json", `brokerAccess=["pool-b"]`), "brokerAccess needs apiserver.mode central"},
		"a cell broker without central":     {cell("--set-json", `brokers=[{"name":"pool-a","pool":"pool-a"}]`), "brokers[].centralKubeconfigSecret is required in cell mode"},
		"a computelet in central":           {[]string{"--set", "computelet.enabled=true"}, "computelet.enabled needs apiserver.mode cell"},
		"a central broker without its cell": {[]string{"--set-json", `brokers=[{"name":"pool-a","pool":"pool-a"}]`}, "brokers[].cellKubeconfigSecret is required in central mode"},
		"poolKubeconfigSecret":              {[]string{"--set-json", `brokers=[{"name":"pool-a","pool":"pool-a","poolKubeconfigSecret":"x"}]`}, "poolKubeconfigSecret was renamed cellKubeconfigSecret"},
		"several pools":                     {[]string{"--set-json", `brokers=[{"name":"pool-a","pools":["pool-a"],"cellKubeconfigSecret":"x"}]`}, "brokers[].pools was replaced by brokers[].pool"},
		"a broker without a pool":           {[]string{"--set-json", `brokers=[{"name":"pool-a","cellKubeconfigSecret":"x"}]`}, "brokers[].pool is required"},
	} {
		if msg := charttest.RenderError(t, chart, tt.args...); !strings.Contains(msg, tt.want) {
			t.Errorf("%s: render error %q lacks %q", name, msg, tt.want)
		}
	}
}
