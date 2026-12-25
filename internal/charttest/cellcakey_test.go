// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/ectobase/ectobase/internal/charttest"
	"github.com/ectobase/ectobase/internal/trust"
)

// cluster is a Kubernetes the chart looks things up in, with a stand-in for
// cert-manager.
type cluster struct {
	t          *testing.T
	kubernetes kubernetes.Interface
	config     *rest.Config
	kubeconfig string
	cas        map[string]*issued
}

func startCluster(t *testing.T, crds ...string) *cluster {
	t.Helper()
	env := &envtest.Environment{CRDDirectoryPaths: append(crds, "testdata/cert-manager.yaml"), ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	user, err := env.AddUser(envtest.User{Name: "installer", Groups: []string{"system:masters"}}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	kubeconfig, err := user.KubeConfig()
	if err != nil {
		t.Fatal(err)
	}
	c := &cluster{t: t, kubernetes: kubernetes.NewForConfigOrDie(cfg), config: cfg, kubeconfig: filepath.Join(t.TempDir(), "kubeconfig"), cas: map[string]*issued{}}
	if err := os.WriteFile(c.kubeconfig, kubeconfig, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := c.kubernetes.CoreV1().Namespaces().Create(context.Background(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: charttest.Namespace}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	return c
}

// args are helm's for an upgrade with these CAs that sees the cluster.
func (c *cluster) args(signer string, names ...string) []string {
	return []string{"-f", certManagerValues, "--dry-run=server", "--kubeconfig", c.kubeconfig,
		"--set-json", `cell.ca={"names":["` + strings.Join(names, `","`) + `"],"signer":"` + signer + `"}`}
}

// upgrade applies the chart's bundle, and issues what cert-manager would: a CA
// once, everything else anew. It returns the render.
func (c *cluster) upgrade(signer string, names ...string) []*unstructured.Unstructured {
	c.t.Helper()
	ctx := context.Background()
	objs := charttest.Render(c.t, chart, c.args(signer, names...)...)

	maps := c.kubernetes.CoreV1().ConfigMaps(charttest.Namespace)
	if err := maps.DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{FieldSelector: "metadata.name=ectobase-cell-ca"}); err != nil {
		c.t.Fatal(err)
	}
	if b := bundle(objs); b != "" {
		if _, err := maps.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "ectobase-cell-ca",
			Labels:      map[string]string{"app.kubernetes.io/managed-by": "Helm"},
			Annotations: map[string]string{"meta.helm.sh/release-name": charttest.Release, "meta.helm.sh/release-namespace": charttest.Namespace},
		}, Data: map[string]string{"ca.crt": b}}, metav1.CreateOptions{}); err != nil {
			c.t.Fatal(err)
		}
	}
	for secret, i := range issueAll(c.t, objs) {
		if i.spec.IsCA {
			if c.cas[secret] != nil {
				continue
			}
			c.cas[secret] = i
		}
		c.issued(secret, i.spec.IssuerRef.Name, i)
	}
	return objs
}

// central writes the broker's copy of central's trust bundle: this cell's CAs, the
// last of them new with number.
func (c *cluster) central(t *testing.T, number, everywhere int64, names ...string) {
	t.Helper()
	b := trust.Bundle{Number: number, Everywhere: everywhere}
	for i, name := range names {
		ca := trust.CA{Owner: trust.CellOwner("cell-a", "uid"), Number: 100, Cert: c.cas["ectobase-cell-ca-"+name].cert}
		if i == len(names)-1 {
			ca.Number = number
		}
		b.CAs = append(b.CAs, ca)
	}
	data, err := b.Data()
	if err != nil {
		t.Fatal(err)
	}
	maps := c.kubernetes.CoreV1().ConfigMaps(charttest.Namespace)
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: trust.CellConfigMap,
		Labels:      map[string]string{"app.kubernetes.io/managed-by": "Helm"},
		Annotations: map[string]string{"meta.helm.sh/release-name": charttest.Release, "meta.helm.sh/release-namespace": charttest.Namespace},
	}, Data: data}
	if _, err := maps.Update(context.Background(), cm, metav1.UpdateOptions{}); apierrors.IsNotFound(err) {
		_, err = maps.Create(context.Background(), cm, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
	} else if err != nil {
		t.Fatal(err)
	}
}

// issued writes a Secret as cert-manager does.
func (c *cluster) issued(name, issuer string, i *issued) {
	c.t.Helper()
	secrets := c.kubernetes.CoreV1().Secrets(charttest.Namespace)
	if err := secrets.DeleteCollection(context.Background(), metav1.DeleteOptions{}, metav1.ListOptions{FieldSelector: "metadata.name=" + name}); err != nil {
		c.t.Fatal(err)
	}
	if _, err := secrets.Create(context.Background(), &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: map[string]string{"cert-manager.io/issuer-name": issuer}},
		Data:       map[string][]byte{"tls.crt": i.certPEM(), "tls.key": i.keyPEM(c.t)},
	}, metav1.CreateOptions{}); err != nil {
		c.t.Fatal(err)
	}
}

func bundle(objs []*unstructured.Unstructured) string {
	for _, o := range objs {
		if o.GetKind() == "ConfigMap" && o.GetName() == "ectobase-cell-ca" {
			s, _, _ := unstructured.NestedString(o.Object, "data", "ca.crt")
			return s
		}
	}
	return ""
}

// readsBundle are the workloads that take the cell's CA from the bundle.
func readsBundle(objs []*unstructured.Unstructured) []string {
	var names []string
	for _, w := range workloads(objs) {
		vols, _, _ := unstructured.NestedSlice(w.Object, "spec", "template", "spec", "volumes")
		for _, v := range vols {
			sources, _, _ := unstructured.NestedSlice(v.(map[string]any), "projected", "sources")
			for _, s := range sources {
				if n, _, _ := unstructured.NestedString(s.(map[string]any), "configMap", "name"); n == "ectobase-cell-ca" {
					names = append(names, w.GetName())
				}
			}
		}
	}
	slices.Sort(names)
	return names
}

// A new key for the cell's CA, upgrade by upgrade: every process trusts both
// CAs before the new one signs, and as long as a certificate of the old one is
// in use.
func TestCellCAGetsANewKey(t *testing.T) {
	c := startCluster(t)
	refused := func(want, signer string, names ...string) {
		t.Helper()
		if msg := charttest.RenderError(t, chart, c.args(signer, names...)...); !strings.Contains(msg, want) {
			t.Errorf("names %v, signer %s: render error %q lacks %q", names, signer, msg, want)
		}
	}
	all := []string{"ectobase-apiserver", "ectobase-broker", "ectobase-cell-controller-manager", "ectobase-cell-scheduler", "ectobase-computelet-host-1"}

	for range 2 { // the installation, and any upgrade after it
		if objs := c.upgrade("a", "a"); bundle(objs) != "" || readsBundle(objs) != nil {
			t.Fatal("a cell with one CA has a bundle")
		}
	}
	refused(`do not have CA "b" yet`, "b", "a", "b")

	// The second CA is made; nobody has it yet.
	if objs := c.upgrade("a", "a", "b"); bundle(objs) != "" || readsBundle(objs) != nil {
		t.Fatal("there is a bundle before there is a second CA")
	}
	refused(`do not have CA "b" yet`, "b", "a", "b")

	// Everybody gets both, and a signs on.
	objs := c.upgrade("a", "a", "b")
	both := string(c.cas["ectobase-cell-ca-a"].certPEM()) + string(c.cas["ectobase-cell-ca-b"].certPEM())
	if got := bundle(objs); strings.TrimSpace(got) != strings.TrimSpace(both) {
		t.Fatalf("the bundle is\n%s\nwant both CAs\n%s", got, both)
	}
	if got := readsBundle(objs); !slices.Equal(got, all) {
		t.Fatalf("the bundle is read by %v, want %v", got, all)
	}
	refused(`still has a certificate of CA "a"`, "b", "b")

	// Nor does b sign before every other cell has it, by the broker's copy of
	// central's bundle.
	refused(`not every cell and provider has CA "b" yet`, "b", "a", "b")
	c.central(t, 100, 100, "a")
	refused(`not every cell and provider has CA "b" yet`, "b", "a", "b")
	c.central(t, 200, 100, "a", "b")
	refused(`not every cell and provider has CA "b" yet`, "b", "a", "b")
	c.central(t, 200, 200, "a", "b")

	// b signs, both stay.
	objs = c.upgrade("b", "a", "b")
	if got := readsBundle(objs); !slices.Equal(got, all) || strings.TrimSpace(bundle(objs)) != strings.TrimSpace(both) {
		t.Fatalf("with signer b the bundle is read by %v, want both CAs for %v", got, all)
	}
	// One certificate that is not renewed yet keeps the old CA.
	old := issue(t, certificateOf(t, objs, "ectobase-cell-broker"), c.cas["ectobase-cell-ca-a"])
	c.issued("ectobase-cell-broker", "ectobase-cell-ca-a", old)
	refused(`Secret ectobase-cell-broker still has a certificate of CA "a"`, "b", "b")
	c.upgrade("b", "a", "b")

	for range 2 {
		if objs := c.upgrade("b", "b"); bundle(objs) != "" || readsBundle(objs) != nil {
			t.Fatal("there is a bundle when there is one CA again")
		}
	}
	// For a stolen key: the new CA at once, with an outage.
	c.upgrade("c", "c")
}
