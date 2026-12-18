// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/ectobase/ectobase/internal/charttest"
)

const chart = "../../deploy/helm/ectobase"

// everything turns on every component of the chart.
var everything = []string{
	"--set-json", `brokers=[{"name":"pool-a","pools":["pool-a"]}]`,
	"--set-json", `brokerAccess=["pool-b"]`,
	"--set", "computelet.enabled=true",
	"--set", "computelet.flags.pool=pool-a,computelet.flags.cpu=4,computelet.flags.memory=8Gi",
}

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

// Only the broker creates namespaces (in the pool cluster, for the
// instances it copies there).
func TestOnlyTheBrokerCreatesNamespaces(t *testing.T) {
	broker := "ClusterRole " + charttest.Release + "-broker"
	found := false
	for role, rs := range rules(t, charttest.Render(t, chart, everything...)) {
		for _, r := range rs {
			if !grants(r, "namespaces", "create") {
				continue
			}
			if role != broker {
				t.Errorf("%s grants create on namespaces", role)
			}
			found = true
		}
	}
	if !found {
		t.Errorf("%s does not grant create on namespaces", broker)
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

// TestApiserverMode: apiserver.mode selects what the apiserver serves; the
// removed apiserver.groups fails the render instead of being ignored (Helm
// ignores unknown values, which would make a pool cluster central).
func TestApiserverMode(t *testing.T) {
	if msg := charttest.RenderError(t, chart, "--set", "apiserver.groups=runtime"); !strings.Contains(msg, "apiserver.groups was replaced by apiserver.mode") {
		t.Errorf("apiserver.groups: got %q", msg)
	}
	if msg := charttest.RenderError(t, chart, "--set", "apiserver.mode=cell"); !strings.Contains(msg, `apiserver.mode must be "central" or "pool"`) {
		t.Errorf("apiserver.mode=cell: got %q", msg)
	}
	for values, want := range map[string]string{"": "--mode=central", chart + "/ci/pool-values.yaml": "--mode=pool"} {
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
