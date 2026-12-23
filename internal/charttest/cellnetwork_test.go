// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"maps"
	"slices"
	"strings"
	"testing"

	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/ectobase/ectobase/internal/charttest"
)

// The cell's policy lets this release's processes, the nodes and the
// providers connect to the cell-apiserver, at its port alone, and opens
// nothing else of the cell: etcd stays the cell-apiserver's.
func TestCellNetworkPolicy(t *testing.T) {
	nodes := []string{"--set", "cell.networkPolicy.nodes={172.18.0.0/24}"}
	providers := []string{"--set", "cell.networkPolicy.providers={172.19.0.4/32,172.19.0.5/32}"}
	policies := func(objs []*unstructured.Unstructured) []string {
		var names []string
		for _, o := range objs {
			if o.GetKind() == "NetworkPolicy" {
				names = append(names, o.GetName())
			}
		}
		return names
	}
	base := []string{"-f", cellValues}
	if got := policies(charttest.Render(t, chart, base...)); !slices.Equal(got, []string{charttest.Release + "-etcd"}) {
		t.Errorf("by default the cell has the policies %v, want etcd's", got)
	}

	objs := charttest.Render(t, chart, slices.Concat(base, nodes, providers)...)
	if got := policies(objs); len(got) != 2 {
		t.Errorf("policies %v, want etcd's and the cell-apiserver's", got)
	}
	var np networkingv1.NetworkPolicy
	decode(t, charttest.Find(t, objs, "NetworkPolicy", charttest.Release+"-apiserver"), &np)
	labels, _, _ := unstructured.NestedStringMap(charttest.Find(t, objs, "Deployment", charttest.Release+"-apiserver").Object, "spec", "selector", "matchLabels")
	if len(labels) == 0 || !maps.Equal(np.Spec.PodSelector.MatchLabels, labels) || !slices.Equal(np.Spec.PolicyTypes, []networkingv1.PolicyType{networkingv1.PolicyTypeIngress}) {
		t.Errorf("the policy selects %v for %v, want the cell-apiserver's pods %v for ingress", np.Spec.PodSelector.MatchLabels, np.Spec.PolicyTypes, labels)
	}
	if len(np.Spec.Ingress) != 1 {
		t.Fatalf("%d ingress rules, want 1", len(np.Spec.Ingress))
	}
	rule := np.Spec.Ingress[0]
	if len(rule.Ports) != 1 || rule.Ports[0].Port == nil || *rule.Ports[0].Port != intstr.FromString("https") {
		t.Errorf("ports %v, want https alone", rule.Ports)
	}
	var from []string
	for _, p := range rule.From {
		switch {
		case p.IPBlock != nil:
			from = append(from, p.IPBlock.CIDR)
		case p.PodSelector != nil:
			// Each of them is a Deployment of the release.
			c := p.PodSelector.MatchLabels["app.kubernetes.io/component"]
			d, _, _ := unstructured.NestedStringMap(charttest.Find(t, objs, "Deployment", charttest.Release+"-"+c).Object, "spec", "template", "metadata", "labels")
			for k, v := range p.PodSelector.MatchLabels {
				if d[k] != v {
					t.Errorf("the policy's %v do not select %s", p.PodSelector.MatchLabels, c)
				}
			}
			from = append(from, c)
		default:
			t.Errorf("a rule for %+v", p)
		}
	}
	if want := []string{"broker", "cell-scheduler", "cell-controller-manager", "172.18.0.0/24", "172.19.0.4/32", "172.19.0.5/32"}; !slices.Equal(from, want) {
		t.Errorf("the policy admits %v, want %v", from, want)
	}

	if out := charttest.RenderError(t, chart, slices.Concat(base, providers)...); !strings.Contains(out, "cell.networkPolicy.nodes is required") {
		t.Errorf("providers without nodes: %s", out)
	}
}

// The client's address, which the policy decides on, survives a NodePort only
// with externalTrafficPolicy Local; a ClusterIP has none.
func TestCellServiceTrafficPolicy(t *testing.T) {
	for _, tc := range []struct{ set, want string }{
		{"cell.service.nodePort=30443", "Cluster"},
		{"cell.service.externalTrafficPolicy=Local", "Local"},
		{"cell.service.type=ClusterIP", ""},
	} {
		svc := charttest.Find(t, charttest.Render(t, chart, "-f", cellValues, "--set", tc.set), "Service", charttest.Release+"-apiserver")
		if got, _, _ := unstructured.NestedString(svc.Object, "spec", "externalTrafficPolicy"); got != tc.want {
			t.Errorf("%s: externalTrafficPolicy %q, want %q", tc.set, got, tc.want)
		}
	}
}
