// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"context"
	"crypto/x509"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/charttest"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/internal/trust"
)

const providerIssuer = "ectobase-provider-ca"

func providerCA(signer string, names ...string) []string {
	return []string{"--set", "certManager.enabled=true", "--set-json", `providerCA={"names":["` + strings.Join(names, `","`) + `"],"signer":"` + signer + `"}`}
}

// The providers' CA is an Issuer of the providers' namespace; its certificate
// is made as cert-manager makes it, and a provider's of it verifies.
func TestProviderCA(t *testing.T) {
	objs := charttest.Render(t, chart, providerCA("b", "a", "b")...)
	issuer := findIn(t, objs, "Issuer", runtimev1alpha1.ProviderNamespace, providerIssuer)
	if s, _, _ := unstructured.NestedString(issuer.Object, "spec", "ca", "secretName"); s != cell.ProviderCASecret("b") {
		t.Errorf("the Issuer signs with %s, want the signer b's", s)
	}
	for _, name := range []string{"a", "b"} {
		o := findIn(t, objs, "Certificate", runtimev1alpha1.ProviderNamespace, cell.ProviderCASecret(name))
		spec := certificate{}
		if err := runtime.DefaultUnstructuredConverter.FromUnstructuredWithValidation(o.Object["spec"].(map[string]any), &spec, true); err != nil {
			t.Fatal(err)
		}
		if spec.SecretName != cell.ProviderCASecret(name) || !spec.IsCA || spec.PrivateKey.RotationPolicy != "Never" {
			t.Errorf("CA %s is %+v, want one in the Secret the controller manager reads, that keeps its key", name, spec)
		}
		ca := issue(t, spec, nil)
		leaf := spec
		leaf.IsCA, leaf.CommonName, leaf.Usages, leaf.Duration = false, "system:provider:volumepool/ssd", []string{"digital signature", "client auth"}, "2160h"
		roots := x509.NewCertPool()
		roots.AddCert(ca.cert)
		verify(t, "a provider's certificate of "+name, issue(t, leaf, ca).cert, roots, x509.ExtKeyUsageClientAuth)
	}

	// Without cert-manager there is none of it, but the names count.
	for _, o := range charttest.Render(t, chart, "--set-json", `providerCA.names=["mine"]`) {
		if strings.HasPrefix(o.GetAPIVersion(), "cert-manager.io/") {
			t.Errorf("%s %s without cert-manager", o.GetKind(), o.GetName())
		}
		if o.GetKind() == "Role" && o.GetName() == charttest.Release+"-provider-ca" {
			role := &rbacv1.Role{}
			decode(t, o, role)
			if !slices.Equal(role.Rules[0].ResourceNames, []string{cell.ProviderCASecret("mine")}) {
				t.Errorf("the controller manager reads %v", role.Rules[0].ResourceNames)
			}
		}
	}
	for want, args := range map[string][]string{
		"has a name twice":          providerCA("a", "a", "a"),
		"is not a name":             providerCA("a", "a", "B"),
		`"c" is not in`:             providerCA("c", "a", "b"),
		"providerCA.names: \"a.b\"": {"--set-json", `providerCA.names=["a.b"]`},
	} {
		if got := charttest.RenderError(t, chart, args...); !strings.Contains(got, want) {
			t.Errorf("%v: %s, want %q", args, got, want)
		}
	}
}

// Who may do what with the bundle: a cell reads it by its name, the controller
// manager keeps it.
func TestTrustRoles(t *testing.T) {
	objs := charttest.Render(t, chart)
	role := &rbacv1.Role{}
	decode(t, findIn(t, objs, "Role", computev1alpha1.CellNamespace, charttest.Release+"-trust"), role)
	if len(role.Rules) != 1 || !slices.Equal(role.Rules[0].Verbs, []string{"get"}) || !slices.Equal(role.Rules[0].Resources, []string{"configmaps"}) ||
		!slices.Equal(role.Rules[0].ResourceNames, []string{trust.CentralConfigMap}) {
		t.Errorf("a cell may %+v", role.Rules)
	}
	keeper := &rbacv1.Role{}
	decode(t, findIn(t, objs, "Role", computev1alpha1.CellNamespace, charttest.Release+"-trust-keeper"), keeper)
	for _, r := range keeper.Rules {
		if !slices.Equal(r.Verbs, []string{"create"}) && !slices.Equal(r.ResourceNames, []string{trust.CentralConfigMap}) {
			t.Errorf("the controller manager may %+v", r)
		}
	}
}

// helms marks o as an object of the release: helm takes over no other.
func helms(o client.Object) client.Object {
	o.SetLabels(map[string]string{"app.kubernetes.io/managed-by": "Helm"})
	o.SetAnnotations(map[string]string{"meta.helm.sh/release-name": charttest.Release, "meta.helm.sh/release-namespace": charttest.Namespace})
	return o
}

// central is a cluster with cells and providers' certificates.
type central struct {
	*cluster
	client.Client
}

func (c *central) make(o client.Object) {
	c.t.Helper()
	if err := c.Delete(context.Background(), o); client.IgnoreNotFound(err) != nil {
		c.t.Fatal(err)
	}
	o.SetResourceVersion("")
	o.SetUID("")
	if err := c.Create(context.Background(), o); err != nil {
		c.t.Fatal(err)
	}
}

func (c *central) cell(name string, confirmed int64, spec map[string]any, conditions ...any) {
	c.t.Helper()
	c.make(&unstructured.Unstructured{Object: map[string]any{"apiVersion": "compute.ectobase.dev/v1alpha1", "kind": "ComputeCell",
		"metadata": map[string]any{"name": name}, "spec": spec, "status": map[string]any{"trustConfirmed": confirmed, "conditions": conditions}}})
}

// secret is one of cert-manager, with a certificate that ca issued.
func (c *central) secret(name, issuer string, i, ca *issued) {
	c.t.Helper()
	c.make(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.ProviderNamespace, Name: name, Annotations: map[string]string{"cert-manager.io/issuer-name": issuer}},
		Data: map[string][]byte{"tls.crt": i.certPEM(), "ca.crt": ca.certPEM()}})
}

// issuer applies the Issuer of objs, as helm does.
func (c *central) issuer(objs []*unstructured.Unstructured) {
	c.t.Helper()
	o := findIn(c.t, objs, "Issuer", runtimev1alpha1.ProviderNamespace, providerIssuer).DeepCopy()
	c.make(helms(o))
}

func (c *central) args(signer string, names ...string) []string {
	return append(providerCA(signer, names...), "--dry-run=server", "--kubeconfig", c.kubeconfig)
}

func (c *central) refused(want, signer string, names ...string) {
	c.t.Helper()
	if got := charttest.RenderError(c.t, chart, c.args(signer, names...)...); !strings.Contains(got, want) {
		c.t.Errorf("signer %s of %v: %s, want %q", signer, names, got, want)
	}
}

// A new key for the providers' CA, upgrade by upgrade: it signs once every cell
// has it, and the old one goes once no provider uses it.
func TestProviderCAGetsANewKey(t *testing.T) {
	cluster := startCluster(t, "testdata/computecell.yaml")
	cl, err := client.New(cluster.config, client.Options{})
	if err != nil {
		t.Fatal(err)
	}
	c := &central{cluster: cluster, Client: cl}
	// What the chart makes and is there already has to be helm's.
	for _, name := range []string{runtimev1alpha1.ProviderNamespace, computev1alpha1.CellNamespace} {
		c.make(helms(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}))
	}
	service := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "apiregistration.k8s.io/v1", "kind": "APIService", "metadata": map[string]any{"name": "v1alpha1.compute.ectobase.dev"}}}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(service), service); err != nil {
		t.Fatal(err)
	}
	if err := c.Update(context.Background(), helms(service)); err != nil {
		t.Fatal(err)
	}
	first := charttest.Render(t, chart, c.args("a", "a")...) // nothing is there yet
	cas := map[string]*issued{}
	for _, name := range []string{"a", "b"} {
		spec := certificate{IsCA: true, CommonName: cell.ProviderCASecret(name), Duration: "87600h", Usages: []string{"digital signature", "cert sign"}}
		spec.PrivateKey.Algorithm, spec.PrivateKey.Size = "ECDSA", 256
		cas[name] = issue(t, spec, nil)
	}
	leaf := certificate{CommonName: "system:provider:evpn.example.com", Duration: "2160h", Usages: []string{"digital signature", "client auth"}}
	leaf.PrivateKey.Algorithm, leaf.PrivateKey.Size = "ECDSA", 256
	c.secret(cell.ProviderCASecret("a"), "ectobase-provider-selfsigned", cas["a"], cas["a"])
	c.secret("evpn-cells", providerIssuer, issue(t, leaf, cas["a"]), cas["a"])
	c.issuer(first)
	bundle := func(now int64, names ...string) {
		var of []trust.CA
		for _, name := range names {
			of = append(of, trust.CA{Owner: trust.ProviderOwner(name), Cert: cas[name].cert})
		}
		b := trust.Bundle{}
		if now > 100 {
			b = b.Next(of[:1], nil, time.Unix(100, 0))
		}
		data, err := b.Next(of, nil, time.Unix(now, 0)).Data()
		if err != nil {
			t.Fatal(err)
		}
		c.make(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: computev1alpha1.CellNamespace, Name: trust.CentralConfigMap}, Data: data})
	}

	bundle(100, "a")
	c.refused("does not have CA \"b\" yet", "b", "a", "b")
	charttest.Render(t, chart, c.args("a", "a", "b")...)
	c.secret(cell.ProviderCASecret("b"), "ectobase-provider-selfsigned", cas["b"], cas["b"])
	c.refused("does not have CA \"b\" yet", "b", "a", "b")

	bundle(200, "a", "b")
	active, retired := map[string]any{"lifecycle": "Active"}, map[string]any{"lifecycle": "Retired"}
	c.cell("cell-a", 200, active)
	c.cell("cell-b", 100, active)
	c.cell("cell-c", 0, map[string]any{"lifecycle": "Active", "revoked": true})
	c.cell("cell-d", 100, retired, map[string]any{"type": "Retired", "status": "False"})
	c.refused("cell cell-b has not confirmed CA \"b\" yet: its status.trustConfirmed has to reach 200", "b", "a", "b")
	charttest.Render(t, chart, c.args("a", "a", "b")...) // any other upgrade goes on
	c.cell("cell-b", 200, active)
	c.refused("cell cell-d has not confirmed CA \"b\" yet", "b", "a", "b") // it is not empty: providers still serve it
	c.cell("cell-d", 100, retired, map[string]any{"type": "Retired", "status": "True"})
	c.issuer(charttest.Render(t, chart, c.args("b", "a", "b")...))

	c.cell("cell-b", 100, active) // the signer stays, so nobody is asked
	charttest.Render(t, chart, c.args("b", "a", "b")...)
	c.refused("Secret evpn-cells in ectobase-providers still has a certificate of CA \"a\"", "b", "b")
	c.secret("evpn-cells", providerIssuer, issue(t, leaf, cas["b"]), cas["b"])
	charttest.Render(t, chart, c.args("b", "b")...)
}
