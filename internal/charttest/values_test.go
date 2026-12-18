// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/ectobase/ectobase/internal/charttest"
)

// A supplied serving certificate and cert-manager exclude each other.
func TestCertManagerExcludesASuppliedCertificate(t *testing.T) {
	out := charttest.RenderError(t, chart, "--set", "certManager.enabled=true",
		"--set", "apiserver.tls.existingSecret=mine", "--set", "apiserver.tls.caBundle=Y2EK")
	if !strings.Contains(out, "certManager.enabled and apiserver.tls.existingSecret") {
		t.Errorf("render error %q does not name the conflict", out)
	}
}

// A flag value is one arg, whatever YAML would make of it unquoted.
func TestFlagValuesAreQuoted(t *testing.T) {
	objs := charttest.Render(t, chart, "--set-string", "controllerManager.flags.pool-lease-namespace=a: b",
		"--set-string", "controllerManager.flags.leader-election-namespace=#c")
	args := charttest.ContainerArgs(t, charttest.Find(t, objs, "Deployment", charttest.Release+"-controller-manager"), "controller-manager")
	for _, want := range []string{"--pool-lease-namespace=a: b", "--leader-election-namespace=#c"} {
		if !slices.Contains(args, want) {
			t.Errorf("args %q lack %q", args, want)
		}
	}
}

// Broker names are unique across brokers[] and brokerAccess: both make
// the ServiceAccount <release>-broker-<name>.
func TestBrokerNamesAreUnique(t *testing.T) {
	for _, set := range [][]string{
		{"--set-json", `brokers=[{"name":"a","pools":["a"]}]`, "--set-json", `brokerAccess=["a"]`},
		{"--set-json", `brokers=[{"name":"a","pools":["a"]},{"name":"a","pools":["b"]}]`},
		{"--set-json", `brokerAccess=["a","a"]`},
	} {
		if out := charttest.RenderError(t, chart, set...); !strings.Contains(out, `broker name "a" is used twice`) {
			t.Errorf("%v: render error %q does not name the duplicate", set, out)
		}
	}
}

// The computelet's --storage-address defaults to the node's IP.
func TestComputeletStorageAddressDefaultsToTheHostIP(t *testing.T) {
	computelet := []string{"--set", "computelet.enabled=true", "--set", "computelet.flags.pool=p,computelet.flags.cpu=1,computelet.flags.memory=1Gi"}
	args := charttest.ContainerArgs(t, charttest.Find(t, charttest.Render(t, chart, computelet...), "DaemonSet", charttest.Release+"-computelet"), "computelet")
	if !slices.Contains(args, "--storage-address=$(HOST_IP)") {
		t.Errorf("args %q lack --storage-address=$(HOST_IP)", args)
	}
	args = charttest.ContainerArgs(t, charttest.Find(t, charttest.Render(t, chart, append(computelet, "--set", "computelet.flags.storage-address={10.0.0.1,10.0.0.2}")...), "DaemonSet", charttest.Release+"-computelet"), "computelet")
	var got []string
	for _, a := range args {
		if strings.HasPrefix(a, "--storage-address=") {
			got = append(got, a)
		}
	}
	if !slices.Equal(got, []string{"--storage-address=10.0.0.1", "--storage-address=10.0.0.2"}) {
		t.Errorf("storage addresses %q, want the two set", got)
	}
}

// workloads returns the render's Deployments, StatefulSets and DaemonSets.
func workloads(objs []*unstructured.Unstructured) []*unstructured.Unstructured {
	var w []*unstructured.Unstructured
	for _, o := range objs {
		switch o.GetKind() {
		case "Deployment", "StatefulSet", "DaemonSet":
			w = append(w, o)
		}
	}
	return w
}

// Every pod runs with the runtime's default seccomp profile, and every
// container has resource requests and a memory limit.
func TestEveryPodHasSeccompAndResources(t *testing.T) {
	ws := workloads(charttest.Render(t, chart, everything...))
	if len(ws) != 5 {
		t.Errorf("%d workloads, want etcd, apiserver, controller manager, broker, computelet", len(ws))
	}
	for _, w := range ws {
		if p, _, _ := unstructured.NestedString(w.Object, "spec", "template", "spec", "securityContext", "seccompProfile", "type"); p != "RuntimeDefault" {
			t.Errorf("%s %s: seccompProfile %q, want RuntimeDefault", w.GetKind(), w.GetName(), p)
		}
		cs, _, _ := unstructured.NestedSlice(w.Object, "spec", "template", "spec", "containers")
		for _, c := range cs {
			c := c.(map[string]any)
			for _, path := range [][]string{{"requests", "cpu"}, {"requests", "memory"}, {"limits", "memory"}} {
				if _, ok, _ := unstructured.NestedFieldNoCopy(c, append([]string{"resources"}, path...)...); !ok {
					t.Errorf("%s %s container %s has no resources.%s", w.GetKind(), w.GetName(), c["name"], strings.Join(path, "."))
				}
			}
		}
	}
}

// The controller manager and the brokers are probed on their health probe
// port: liveness /healthz, readiness /readyz.
func TestControllersHaveProbes(t *testing.T) {
	objs := charttest.Render(t, chart, everything...)
	for _, c := range []struct{ deployment, container string }{
		{charttest.Release + "-controller-manager", "controller-manager"},
		{charttest.Release + "-broker-pool-a", "broker"},
	} {
		ctr := charttest.Container(t, charttest.Find(t, objs, "Deployment", c.deployment), c.container)
		for probe, path := range map[string]string{"livenessProbe": "/healthz", "readinessProbe": "/readyz"} {
			got, _, _ := unstructured.NestedString(ctr, probe, "httpGet", "path")
			port, _, _ := unstructured.NestedFieldNoCopy(ctr, probe, "httpGet", "port")
			if got != path || port != "probes" {
				t.Errorf("%s: %s on %v %q, want %s on port probes", c.deployment, probe, port, got, path)
			}
		}
		ports, _, _ := unstructured.NestedSlice(ctr, "ports")
		found := false
		for _, p := range ports {
			p := p.(map[string]any)
			found = found || (p["name"] == "probes" && fmt.Sprint(p["containerPort"]) == "8081")
		}
		if !found {
			t.Errorf("%s has no port probes 8081: %v", c.deployment, ports)
		}
	}
}

// The computelet's priority class is a value.
func TestComputeletPriorityClassName(t *testing.T) {
	objs := charttest.Render(t, chart, append(everything, "--set", "computelet.priorityClassName=system-node-critical")...)
	ds := charttest.Find(t, objs, "DaemonSet", charttest.Release+"-computelet")
	if p, _, _ := unstructured.NestedString(ds.Object, "spec", "template", "spec", "priorityClassName"); p != "system-node-critical" {
		t.Errorf("priorityClassName %q", p)
	}
}

// etcd: a quota below its volume (4Gi), and a liveness probe.
func TestEtcdQuotaAndLiveness(t *testing.T) {
	objs := charttest.Render(t, chart)
	sts := charttest.Find(t, objs, "StatefulSet", charttest.Release+"-etcd")
	if v, _ := flagValue(charttest.ContainerArgs(t, sts, "etcd"), "quota-backend-bytes"); v != "2147483648" {
		t.Errorf("--quota-backend-bytes=%q, want 2147483648 (2 GiB)", v)
	}
	vcts, _, _ := unstructured.NestedSlice(sts.Object, "spec", "volumeClaimTemplates")
	if size, _, _ := unstructured.NestedString(vcts[0].(map[string]any), "spec", "resources", "requests", "storage"); size != "4Gi" {
		t.Errorf("etcd's volume is %s, want 4Gi", size)
	}
	if p, _, _ := unstructured.NestedString(charttest.Container(t, sts, "etcd"), "livenessProbe", "httpGet", "path"); p != "/livez" {
		t.Errorf("etcd's liveness probe path %q, want /livez", p)
	}
}
