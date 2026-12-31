// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"net/url"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/ectobase/ectobase/internal/charttest"
)

// flagValue returns the value of --name in args, and whether it is there.
func flagValue(args []string, name string) (string, bool) {
	for _, a := range args {
		if v, ok := strings.CutPrefix(a, "--"+name+"="); ok {
			return v, true
		}
		if a == "--"+name {
			return "true", true
		}
	}
	return "", false
}

// mountedFile returns the Secret behind the file path a container mounts,
// and the key of the file in it.
func mountedFile(t *testing.T, workload *unstructured.Unstructured, container, path string) (secret, key string) {
	t.Helper()
	mounts, _, _ := unstructured.NestedSlice(charttest.Container(t, workload, container), "volumeMounts")
	volumes, _, _ := unstructured.NestedSlice(workload.Object, "spec", "template", "spec", "volumes")
	for _, m := range mounts {
		m := m.(map[string]any)
		dir := strings.TrimSuffix(m["mountPath"].(string), "/") + "/"
		k, ok := strings.CutPrefix(path, dir)
		if !ok {
			continue
		}
		for _, v := range volumes {
			v := v.(map[string]any)
			if v["name"] != m["name"] {
				continue
			}
			s, ok := v["secret"].(map[string]any)
			if !ok {
				t.Fatalf("%s is not from a Secret", path)
			}
			return s["secretName"].(string), k
		}
	}
	t.Fatalf("%s %s mounts no %s", workload.GetKind(), workload.GetName(), path)
	return "", ""
}

// secretFile returns a key of a rendered Secret, decoded.
func secretFile(t *testing.T, objs []*unstructured.Unstructured, secret, key string) []byte {
	t.Helper()
	s := charttest.Find(t, objs, "Secret", secret)
	v, ok, _ := unstructured.NestedString(s.Object, "data", key)
	if !ok {
		t.Fatalf("Secret %s has no %s", secret, key)
	}
	b, err := base64.StdEncoding.DecodeString(v)
	if err != nil {
		t.Fatalf("Secret %s %s: %v", secret, key, err)
	}
	return b
}

// The chart's etcd serves TLS only and requires a client certificate the
// CA it trusts signed; the apiserver presents one and checks etcd's
// serving certificate against the same CA, for the name it dials.
func TestEtcdRequiresTLSClientCertificates(t *testing.T) {
	objs := charttest.Render(t, chart)
	etcd := charttest.Find(t, objs, "StatefulSet", charttest.Release+"-etcd")
	api := charttest.Find(t, objs, "Deployment", charttest.Release+"-apiserver")
	etcdArgs := charttest.ContainerArgs(t, etcd, "etcd")
	apiArgs := charttest.ContainerArgs(t, api, "apiserver")

	if v, _ := flagValue(etcdArgs, "client-cert-auth"); v != "true" {
		t.Errorf("etcd args %v lack --client-cert-auth", etcdArgs)
	}
	if v, _ := flagValue(etcdArgs, "listen-client-urls"); !strings.HasPrefix(v, "https://") {
		t.Errorf("etcd listens on %q, want https", v)
	}
	file := func(args []string, workload *unstructured.Unstructured, container, flag string) []byte {
		path, ok := flagValue(args, flag)
		if !ok {
			t.Fatalf("%s args %v lack --%s", container, args, flag)
		}
		secret, key := mountedFile(t, workload, container, path)
		return secretFile(t, objs, secret, key)
	}
	etcdCA := file(etcdArgs, etcd, "etcd", "trusted-ca-file")
	serverCert, err := tls.X509KeyPair(file(etcdArgs, etcd, "etcd", "cert-file"), file(etcdArgs, etcd, "etcd", "key-file"))
	if err != nil {
		t.Fatalf("etcd's serving certificate: %v", err)
	}
	apiCA := file(apiArgs, api, "apiserver", "etcd-cafile")
	clientCert, err := tls.X509KeyPair(file(apiArgs, api, "apiserver", "etcd-certfile"), file(apiArgs, api, "apiserver", "etcd-keyfile"))
	if err != nil {
		t.Fatalf("the apiserver's etcd client certificate: %v", err)
	}

	servers, _ := flagValue(apiArgs, "etcd-servers")
	u, err := url.Parse(servers)
	if err != nil || u.Scheme != "https" {
		t.Fatalf("--etcd-servers=%s, want one https URL", servers)
	}
	verify := func(what string, pair tls.Certificate, roots []byte, opts x509.VerifyOptions) {
		t.Helper()
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(roots) {
			t.Fatalf("%s: no CA certificate", what)
		}
		c, err := x509.ParseCertificate(pair.Certificate[0])
		if err != nil {
			t.Fatal(err)
		}
		opts.Roots = pool
		if _, err := c.Verify(opts); err != nil {
			t.Errorf("%s: %v", what, err)
		}
	}
	verify("etcd's serving certificate, checked by the apiserver", serverCert, apiCA,
		x509.VerifyOptions{DNSName: u.Hostname(), KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}})
	verify("the apiserver's client certificate, checked by etcd", clientCert, etcdCA,
		x509.VerifyOptions{KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
}

// Only the apiserver's pods reach etcd's client port.
func TestEtcdNetworkPolicyAdmitsOnlyTheAPIServer(t *testing.T) {
	objs := charttest.Render(t, chart)
	np := charttest.Find(t, objs, "NetworkPolicy", charttest.Release+"-etcd")
	sel, _, _ := unstructured.NestedStringMap(np.Object, "spec", "podSelector", "matchLabels")
	if sel["app.kubernetes.io/component"] != "etcd" || sel["app.kubernetes.io/instance"] != charttest.Release {
		t.Errorf("the NetworkPolicy selects %v, want the etcd pods", sel)
	}
	types, _, _ := unstructured.NestedStringSlice(np.Object, "spec", "policyTypes")
	if !slices.Contains(types, "Ingress") {
		t.Errorf("policyTypes %v lack Ingress", types)
	}
	ingress, _, _ := unstructured.NestedSlice(np.Object, "spec", "ingress")
	clientPort := false
	for _, r := range ingress {
		r := r.(map[string]any)
		ports, _ := r["ports"].([]any)
		for _, p := range ports {
			if port := p.(map[string]any)["port"]; port != int64(2379) && port != float64(2379) {
				continue
			}
			clientPort = true
			from, _ := r["from"].([]any)
			if len(from) == 0 {
				t.Fatalf("port 2379 is open to everyone: %v", r)
			}
			for _, f := range from {
				l, _, _ := unstructured.NestedStringMap(f.(map[string]any), "podSelector", "matchLabels")
				if l["app.kubernetes.io/component"] != "apiserver" || l["app.kubernetes.io/instance"] != charttest.Release {
					t.Errorf("port 2379 is open to %v, want the apiserver pods only", f)
				}
			}
		}
		if len(ports) == 0 {
			t.Errorf("an ingress rule admits every port: %v", r)
		}
	}
	if !clientPort {
		t.Errorf("no ingress rule for port 2379: %v", ingress)
	}
}

// Supplied etcd certificates replace the generated ones; both or neither.
func TestEtcdSuppliedCertificates(t *testing.T) {
	objs := charttest.Render(t, chart, "--set", "etcd.tls.existingSecret=etcd-server", "--set", "apiserver.etcdTLS.existingSecret=etcd-client")
	for _, o := range objs {
		if o.GetKind() == "Secret" && strings.Contains(o.GetName(), "etcd") {
			t.Errorf("Secret %s rendered with supplied etcd certificates", o.GetName())
		}
	}
	etcd := charttest.Find(t, objs, "StatefulSet", charttest.Release+"-etcd")
	if s, _ := mountedFile(t, etcd, "etcd", "/etc/etcd/tls/tls.crt"); s != "etcd-server" {
		t.Errorf("etcd mounts %s, want etcd-server", s)
	}
	api := charttest.Find(t, objs, "Deployment", charttest.Release+"-apiserver")
	if s, _ := mountedFile(t, api, "apiserver", "/etc/ectobase/etcd/tls.crt"); s != "etcd-client" {
		t.Errorf("the apiserver mounts %s, want etcd-client", s)
	}

	for _, set := range []string{"etcd.tls.existingSecret=etcd-server", "apiserver.etcdTLS.existingSecret=etcd-client"} {
		if out := charttest.RenderError(t, chart, "--set", set); !strings.Contains(out, "etcd.tls.existingSecret and apiserver.etcdTLS.existingSecret") {
			t.Errorf("--set %s: %s", set, out)
		}
	}
}

// Every external etcd endpoint uses verified TLS and a supplied client
// certificate; an insecure or incomplete configuration does not render.
func TestExternalEtcd(t *testing.T) {
	objs := charttest.Render(t, chart, "--set", "etcd.enabled=false", "--set-json", `apiserver.etcdServers=["https://etcd-a.example:2379","https://etcd-b.example:2379"]`,
		"--set", "apiserver.etcdTLS.existingSecret=etcd-client")
	api := charttest.Find(t, objs, "Deployment", charttest.Release+"-apiserver")
	args := charttest.ContainerArgs(t, api, "apiserver")
	if got, ok := flagValue(args, "etcd-servers"); !ok || got != "https://etcd-a.example:2379,https://etcd-b.example:2379" {
		t.Errorf("etcd servers = %q, want both HTTPS endpoints", got)
	}
	for _, f := range []string{"etcd-cafile", "etcd-certfile", "etcd-keyfile"} {
		if _, ok := flagValue(args, f); !ok {
			t.Errorf("args %v lack --%s", args, f)
		}
	}
	if secret, key := mountedFile(t, api, "apiserver", "/etc/ectobase/etcd/ca.crt"); secret != "etcd-client" || key != "ca.crt" {
		t.Errorf("external etcd CA is %s/%s, want etcd-client/ca.crt", secret, key)
	}
	for _, tt := range []struct {
		name, servers, secret, want string
	}{
		{"missing client Secret", `["https://etcd.example:2379"]`, "", "apiserver.etcdTLS.existingSecret is required"},
		{"HTTP", `["http://etcd.example:2379"]`, "etcd-client", "must be an https:// URL"},
		{"mixed protocols", `["https://etcd-a.example:2379","http://etcd-b.example:2379"]`, "etcd-client", "must be an https:// URL"},
		{"URL userinfo", `["https://user@etcd.example:2379"]`, "etcd-client", "must be an https:// URL"},
		{"URL path", `["https://etcd.example:2379/v3"]`, "etcd-client", "must be an https:// URL"},
		{"missing host", `["https://"]`, "etcd-client", "must be an https:// URL"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			args := []string{"--set", "etcd.enabled=false", "--set-json", "apiserver.etcdServers=" + tt.servers}
			if tt.secret != "" {
				args = append(args, "--set", "apiserver.etcdTLS.existingSecret="+tt.secret)
			}
			if out := charttest.RenderError(t, chart, args...); !strings.Contains(out, tt.want) {
				t.Errorf("render error %q does not contain %q", out, tt.want)
			}
		})
	}
}

// extraArgs cannot replace validated etcd endpoints or disable the mounted
// client certificate and CA, including through per-resource overrides.
func TestEtcdConnectionFlagsCannotBeOverridden(t *testing.T) {
	for _, tt := range []struct {
		name string
		args []string
	}{
		{"servers equals", []string{"--etcd-servers=http://other.example:2379"}},
		{"servers split", []string{"--etcd-servers", "http://other.example:2379"}},
		{"servers single dash", []string{"-etcd-servers=http://other.example:2379"}},
		{"servers underscore alias", []string{"--etcd_servers=http://other.example:2379"}},
		{"resource override equals", []string{"--etcd-servers-overrides=/pods#http://other.example:2379"}},
		{"resource override split", []string{"--etcd-servers-overrides", "/pods#http://other.example:2379"}},
		{"CA equals", []string{"--etcd-cafile="}},
		{"CA split", []string{"--etcd-cafile", ""}},
		{"certificate equals", []string{"--etcd-certfile="}},
		{"certificate split", []string{"--etcd-certfile", ""}},
		{"key equals", []string{"--etcd-keyfile="}},
		{"key split", []string{"--etcd-keyfile", ""}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			value, err := json.Marshal(tt.args)
			if err != nil {
				t.Fatal(err)
			}
			out := charttest.RenderError(t, chart, "--set-json", "apiserver.extraArgs="+string(value))
			if !strings.Contains(out, "apiserver.extraArgs:") || !strings.Contains(out, tt.args[0]) {
				t.Errorf("unexpected render error for %v: %s", tt.args, out)
			}
		})
	}

	// Other etcd tuning flags remain available through extraArgs.
	objs := charttest.Render(t, chart, "--set-json", `apiserver.extraArgs=["--etcd-prefix=/ectobase"]`)
	api := charttest.Find(t, objs, "Deployment", charttest.Release+"-apiserver")
	if args := charttest.ContainerArgs(t, api, "apiserver"); !slices.Contains(args, "--etcd-prefix=/ectobase") {
		t.Errorf("apiserver args %v lack the extra etcd-prefix flag", args)
	}
}
