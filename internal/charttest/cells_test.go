// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/yaml"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/centralcell"
	"github.com/ectobase/ectobase/internal/charttest"
)

// decode converts a rendered object into out.
func decode(t *testing.T, o *unstructured.Unstructured, out any) {
	t.Helper()
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(o.Object, out); err != nil {
		t.Fatalf("%s %s: %v", o.GetKind(), o.GetName(), err)
	}
}

// findIn returns the object of kind, namespace and name, failing the test
// if there is none.
func findIn(t *testing.T, objs []*unstructured.Unstructured, kind, namespace, name string) *unstructured.Unstructured {
	t.Helper()
	for _, o := range objs {
		if o.GetKind() == kind && o.GetNamespace() == namespace && o.GetName() == name {
			return o
		}
	}
	t.Fatalf("the render has no %s %s/%s", kind, namespace, name)
	return nil
}

// Central has the cells' namespaces, the cells' shared ClusterRole (the
// coarse rights kube-apiserver checks before it proxies to central's
// ectobase apiserver, plan A D-A3), bound once to the cells' group, and
// the controller manager's rights to make each cell's objects there.
func TestCentralCells(t *testing.T) {
	objs := charttest.Render(t, chart)
	for _, ns := range []string{computev1alpha1.CellNamespace, computev1alpha1.CellAgentNamespace} {
		charttest.Find(t, objs, "Namespace", ns)
	}

	var role rbacv1.ClusterRole
	decode(t, charttest.Find(t, objs, "ClusterRole", charttest.Release+"-cell"), &role)
	if want := centralcell.ClusterRoleRules(); !reflect.DeepEqual(role.Rules, want) {
		t.Errorf("ClusterRole %s-cell's rules\n%+v\nwant centralcell.ClusterRoleRules()\n%+v", charttest.Release, role.Rules, want)
	}

	// Exactly one binding of the cells' ClusterRole, to the cells' group
	// alone: no per-cell binding (A2–A3 review #4), and no other subject
	// that would make some other identity a member of central's principal
	// rules (A4 review I1).
	var bindings []rbacv1.ClusterRoleBinding
	for _, o := range objs {
		if o.GetKind() != "ClusterRoleBinding" {
			continue
		}
		var b rbacv1.ClusterRoleBinding
		decode(t, o, &b)
		if b.RoleRef.Name == charttest.Release+"-cell" {
			bindings = append(bindings, b)
		}
	}
	want := []rbacv1.Subject{{Kind: rbacv1.GroupKind, APIGroup: rbacv1.GroupName, Name: centralcell.PrincipalGroup}}
	if len(bindings) != 1 || bindings[0].RoleRef.Kind != "ClusterRole" || !reflect.DeepEqual(bindings[0].Subjects, want) {
		t.Errorf("the bindings of %s-cell are %+v, want one ClusterRoleBinding to the group %s", charttest.Release, bindings, centralcell.PrincipalGroup)
	}
	if centralcell.PrincipalGroup != "system:serviceaccounts:ectobase-cells" {
		t.Errorf("the cells' group is %q", centralcell.PrincipalGroup)
	}

	cm := charttest.Release + "-controller-manager"
	rw := func(groups []string, resources []string, verbs ...string) rbacv1.PolicyRule {
		return rbacv1.PolicyRule{APIGroups: groups, Resources: resources, Verbs: verbs}
	}
	core, lease, rbac := []string{""}, []string{"coordination.k8s.io"}, []string{rbacv1.GroupName}
	for ns, wantRules := range map[string][]rbacv1.PolicyRule{
		computev1alpha1.CellNamespace: {
			rw(core, []string{"serviceaccounts"}, "get", "list", "watch", "create", "delete"),
			rw(lease, []string{"leases"}, "get", "list", "watch", "create", "update", "patch", "delete"),
			rw(rbac, []string{"roles", "rolebindings"}, "get", "list", "watch", "create", "update", "delete"),
			rw(core, []string{"serviceaccounts/token"}, "create"),
		},
		computev1alpha1.CellAgentNamespace: {
			rw(core, []string{"serviceaccounts"}, "get", "list", "watch", "create", "delete"),
		},
	} {
		var r rbacv1.Role
		decode(t, findIn(t, objs, "Role", ns, cm), &r)
		if !reflect.DeepEqual(r.Rules, wantRules) {
			t.Errorf("Role %s/%s's rules\n%+v\nwant\n%+v", ns, cm, r.Rules, wantRules)
		}
		var b rbacv1.RoleBinding
		decode(t, findIn(t, objs, "RoleBinding", ns, cm), &b)
		wantSubjects := []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: charttest.Namespace, Name: cm}}
		if b.RoleRef != (rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: cm}) || !reflect.DeepEqual(b.Subjects, wantSubjects) {
			t.Errorf("RoleBinding %s/%s: roleRef %+v, subjects %+v", ns, cm, b.RoleRef, b.Subjects)
		}
	}
}

// The controller manager makes each cell's Roles and RoleBindings by
// holding their rights itself (Kubernetes' escalation prevention), never
// by escalate, bind or rights on ClusterRoleBindings.
func TestControllerManagerCannotEscalate(t *testing.T) {
	for role, rs := range rules(t, charttest.Render(t, chart)) {
		if !strings.HasSuffix(role, "-controller-manager") {
			continue
		}
		for _, r := range rs {
			verbs, resources := strs(r["verbs"]), strs(r["resources"])
			for _, v := range []string{"escalate", "bind", "impersonate"} {
				if slices.Contains(verbs, v) {
					t.Errorf("%s grants %s: %v", role, v, r)
				}
			}
			if slices.Contains(resources, "clusterrolebindings") || slices.Contains(resources, "clusterroles") {
				t.Errorf("%s grants rights on cluster RBAC: %v", role, r)
			}
			groups := strs(r["apiGroups"])
			if slices.Contains(groups, rbacv1.GroupName) && (slices.Contains(verbs, "*") || slices.Contains(resources, "*")) {
				t.Errorf("%s grants a wildcard on RBAC: %v", role, r)
			}
		}
	}
}

// Brokers no longer run in central, nor reach it as a central
// ServiceAccount: a cell's broker is its cell principal.
func TestCentralHasNoBrokers(t *testing.T) {
	for name, tt := range map[string]struct {
		args []string
		want string
	}{
		"brokerAccess":          {[]string{"--set-json", `brokerAccess=["pool-b"]`}, "brokerAccess was removed: a cell's broker is its cell principal (ectobase-cells/<cell>)"},
		"brokerAccess in cells": {[]string{"-f", cellValues, "--set-json", `brokerAccess=["pool-b"]`}, "brokerAccess was removed"},
		"a broker in central":   {[]string{"--set-json", `brokers=[{"name":"pool-a","pool":"pool-a","cellKubeconfigSecret":"x"}]`}, "brokers run in their cell (apiserver.mode cell)"},
	} {
		if msg := charttest.RenderError(t, chart, tt.args...); !strings.Contains(msg, tt.want) {
			t.Errorf("%s: render error %q lacks %q", name, msg, tt.want)
		}
	}
	for _, o := range charttest.Render(t, chart) {
		if strings.Contains(o.GetName(), "broker") {
			t.Errorf("central renders %s %s", o.GetKind(), o.GetName())
		}
	}
}

// mount is a container's volume mount.
type mount struct {
	Name      string `json:"name"`
	MountPath string `json:"mountPath"`
	ReadOnly  bool   `json:"readOnly"`
}

// mounts returns a container's volume mounts, by mount path.
func mounts(t *testing.T, c map[string]any) map[string]mount {
	t.Helper()
	ms, _, _ := unstructured.NestedSlice(c, "volumeMounts")
	out := map[string]mount{}
	for _, m := range ms {
		var v mount
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(m.(map[string]any), &v); err != nil {
			t.Fatal(err)
		}
		out[v.MountPath] = v
	}
	return out
}

// kubeconfigOf decodes the kubeconfig in ConfigMap name.
func kubeconfigOf(t *testing.T, objs []*unstructured.Unstructured, name string) (server, ca, tokenFile string) {
	t.Helper()
	data, _, _ := unstructured.NestedString(charttest.Find(t, objs, "ConfigMap", name).Object, "data", "kubeconfig")
	var kc struct {
		Clusters []struct {
			Cluster struct {
				Server string `json:"server"`
				CA     string `json:"certificate-authority"`
			} `json:"cluster"`
		} `json:"clusters"`
		Users []struct {
			User map[string]any `json:"user"`
		} `json:"users"`
	}
	if err := yaml.Unmarshal([]byte(data), &kc); err != nil {
		t.Fatalf("ConfigMap %s: %v", name, err)
	}
	if len(kc.Clusters) != 1 || len(kc.Users) != 1 || len(kc.Users[0].User) != 1 {
		t.Fatalf("ConfigMap %s: want one cluster and one user with a tokenFile only:\n%s", name, data)
	}
	tf, _ := kc.Users[0].User["tokenFile"].(string)
	return kc.Clusters[0].Cluster.Server, kc.Clusters[0].Cluster.CA, tf
}

// A cell runs one broker, its cell's principal in central, with the
// credential agent that keeps the principal's token fresh beside it
// (cell-controllers plan A D-A10, D-A16): the token lives in memory, only
// the agent writes it, and the agent's bootstrap credential is mounted in
// the agent alone.
func TestCellBroker(t *testing.T) {
	objs := charttest.Render(t, chart, "-f", cellValues)
	d := charttest.Find(t, objs, "Deployment", charttest.Release+"-broker")
	for _, o := range objs {
		if o.GetKind() == "Deployment" && strings.HasPrefix(o.GetName(), charttest.Release+"-broker-") {
			t.Errorf("a cell renders a second broker %s", o.GetName())
		}
	}

	broker := charttest.Container(t, d, "broker")
	bargs := charttest.ContainerArgs(t, d, "broker")
	for _, want := range []string{"--cell=cell-a",
		"--central-kubeconfig=/etc/ectobase/central-kubeconfig/kubeconfig",
		"--cell-kubeconfig=/etc/ectobase/cell-kubeconfig/kubeconfig"} {
		if !slices.Contains(bargs, want) {
			t.Errorf("broker args %q lack %s", bargs, want)
		}
	}
	agent := charttest.Container(t, d, "credential-agent")
	aargs := charttest.ContainerArgs(t, d, "credential-agent")
	for _, want := range []string{"--bootstrap-kubeconfig=/etc/ectobase/bootstrap/kubeconfig", "--service-account=cell-a",
		"--namespace=ectobase-cells", "--token-file=/var/run/ectobase/central/token", "--lifetime=10m"} {
		if !slices.Contains(aargs, want) {
			t.Errorf("credential-agent args %q lack %s", aargs, want)
		}
	}

	// The token: an emptyDir in memory, written by the agent, read-only in
	// the broker.
	var vols []struct {
		Name     string         `json:"name"`
		EmptyDir map[string]any `json:"emptyDir"`
		Secret   *struct {
			SecretName string `json:"secretName"`
		} `json:"secret"`
		ConfigMap *struct {
			Name string `json:"name"`
		} `json:"configMap"`
		Projected *struct {
			Sources []struct {
				Secret *struct {
					Name string `json:"name"`
				} `json:"secret"`
				ConfigMap *struct {
					Name string `json:"name"`
				} `json:"configMap"`
			} `json:"sources"`
		} `json:"projected"`
	}
	raw, _, _ := unstructured.NestedSlice(d.Object, "spec", "template", "spec", "volumes")
	b, _ := yaml.Marshal(raw)
	if err := yaml.Unmarshal(b, &vols); err != nil {
		t.Fatal(err)
	}
	byName := map[string]int{}
	for i, v := range vols {
		byName[v.Name] = i
	}
	vol := func(name string) int {
		i, ok := byName[name]
		if !ok {
			t.Fatalf("the broker's pod has no volume %s: %+v", name, vols)
		}
		return i
	}
	if v := vols[vol("central-token")]; v.EmptyDir["medium"] != "Memory" {
		t.Errorf("central-token is %+v, want an emptyDir in memory", v)
	}
	if v := vols[vol("central-ca")]; v.Secret == nil || v.Secret.SecretName != "ectobase-central-ca" {
		t.Errorf("central-ca is %+v, want the Secret ectobase-central-ca", v)
	}
	if v := vols[vol("central-kubeconfig")]; v.ConfigMap == nil || v.ConfigMap.Name != charttest.Release+"-central-kubeconfig" {
		t.Errorf("central-kubeconfig is %+v", v)
	}
	bootstrap := vols[vol("bootstrap")]
	var bootSecrets, bootMaps []string
	if bootstrap.Projected != nil {
		for _, s := range bootstrap.Projected.Sources {
			if s.Secret != nil {
				bootSecrets = append(bootSecrets, s.Secret.Name)
			}
			if s.ConfigMap != nil {
				bootMaps = append(bootMaps, s.ConfigMap.Name)
			}
		}
	}
	if !slices.Equal(bootSecrets, []string{"ectobase-cell-bootstrap"}) || !slices.Equal(bootMaps, []string{charttest.Release + "-bootstrap-kubeconfig"}) {
		t.Errorf("bootstrap projects the Secrets %v and ConfigMaps %v, want ectobase-cell-bootstrap and %s-bootstrap-kubeconfig", bootSecrets, bootMaps, charttest.Release)
	}

	bm, am := mounts(t, broker), mounts(t, agent)
	if m, ok := bm["/var/run/ectobase/central"]; !ok || m.Name != "central-token" || !m.ReadOnly {
		t.Errorf("the broker mounts %+v at /var/run/ectobase/central, want central-token read-only", m)
	}
	if m, ok := am["/var/run/ectobase/central"]; !ok || m.Name != "central-token" || m.ReadOnly {
		t.Errorf("the agent mounts %+v at /var/run/ectobase/central, want central-token writable", m)
	}
	for _, c := range []map[string]mount{bm, am} {
		if m := c["/etc/ectobase/central-ca"]; m.Name != "central-ca" || !m.ReadOnly {
			t.Errorf("central-ca at /etc/ectobase/central-ca: %+v", m)
		}
	}
	if m := bm["/etc/ectobase/central-kubeconfig"]; m.Name != "central-kubeconfig" {
		t.Errorf("the broker mounts %+v at /etc/ectobase/central-kubeconfig", m)
	}
	if m := am["/etc/ectobase/bootstrap"]; m.Name != "bootstrap" || !m.ReadOnly {
		t.Errorf("the agent mounts %+v at /etc/ectobase/bootstrap", m)
	}
	for path, m := range bm {
		if m.Name == "bootstrap" {
			t.Errorf("the broker mounts the bootstrap credential at %s", path)
		}
	}
	for path, m := range am {
		if m.Name == "cell" || m.Name == "cell-kubeconfig" {
			t.Errorf("the agent mounts the cell's %s at %s", m.Name, path)
		}
	}

	server, ca, tf := kubeconfigOf(t, objs, charttest.Release+"-central-kubeconfig")
	if server != "https://172.18.0.5:6443" || ca != "/etc/ectobase/central-ca/ca.crt" || tf != "/var/run/ectobase/central/token" {
		t.Errorf("central kubeconfig: server %q, CA %q, tokenFile %q", server, ca, tf)
	}
	server, ca, tf = kubeconfigOf(t, objs, charttest.Release+"-bootstrap-kubeconfig")
	if server != "https://172.18.0.5:6443" || ca != "/etc/ectobase/central-ca/ca.crt" || tf != "/etc/ectobase/bootstrap/token" {
		t.Errorf("bootstrap kubeconfig: server %q, CA %q, tokenFile %q", server, ca, tf)
	}

	// The token's lifetime is a value; TokenRequest's minimum is 10m.
	objs = charttest.Render(t, chart, "-f", cellValues, "--set", "cell.central.tokenLifetime=1h")
	if aargs := charttest.ContainerArgs(t, charttest.Find(t, objs, "Deployment", charttest.Release+"-broker"), "credential-agent"); !slices.Contains(aargs, "--lifetime=1h") {
		t.Errorf("credential-agent args %q lack --lifetime=1h", aargs)
	}
}

// The policy on the cells' heartbeat Leases fails closed, denies, and covers the cells'
// namespace and identities by the names that the code has for them. What it admits is
// internal/controllers/cell's test.
func TestCellLeasePolicy(t *testing.T) {
	objs := charttest.Render(t, chart)
	var p admissionregistrationv1.ValidatingAdmissionPolicy
	decode(t, charttest.Find(t, objs, "ValidatingAdmissionPolicy", "ectobase-cell-leases"), &p)
	if p.Spec.FailurePolicy == nil || *p.Spec.FailurePolicy != admissionregistrationv1.Fail {
		t.Errorf("failurePolicy %v, want Fail", p.Spec.FailurePolicy)
	}
	if c := p.Spec.MatchConditions; len(c) != 1 || !strings.Contains(c[0].Expression, "'"+centralcell.PrincipalGroup+"'") {
		t.Errorf("matchConditions %+v, want the cells' group %s", c, centralcell.PrincipalGroup)
	}
	var b admissionregistrationv1.ValidatingAdmissionPolicyBinding
	decode(t, charttest.Find(t, objs, "ValidatingAdmissionPolicyBinding", "ectobase-cell-leases"), &b)
	if got := b.Spec.MatchResources.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"]; got != computev1alpha1.CellNamespace {
		t.Errorf("the policy covers namespace %q, want the cells' %s", got, computev1alpha1.CellNamespace)
	}
	if b.Spec.PolicyName != p.Name || !slices.Equal(b.Spec.ValidationActions, []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny}) {
		t.Errorf("binding %+v, want it to deny by %s", b.Spec, p.Name)
	}
}
