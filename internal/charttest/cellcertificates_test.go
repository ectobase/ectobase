// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/charttest"
)

// certManagerValues is a cell whose certificates cert-manager issues.
const certManagerValues = chart + "/ci/cell-certmanager-values.yaml"

// certificate is what the chart sets of a cert-manager Certificate. Decoding is
// strict: a field that is not here fails the test.
type certificate struct {
	SecretName string `json:"secretName"`
	IsCA       bool   `json:"isCA"`
	CommonName string `json:"commonName"`
	Subject    struct {
		Organizations []string `json:"organizations"`
	} `json:"subject"`
	DNSNames    []string `json:"dnsNames"`
	IPAddresses []string `json:"ipAddresses"`
	Duration    string   `json:"duration"`
	Usages      []string `json:"usages"`
	PrivateKey  struct {
		Algorithm      string `json:"algorithm"`
		Size           int    `json:"size"`
		RotationPolicy string `json:"rotationPolicy"`
	} `json:"privateKey"`
	RevisionHistoryLimit int `json:"revisionHistoryLimit"`
	IssuerRef            struct {
		Kind string `json:"kind"`
		Name string `json:"name"`
	} `json:"issuerRef"`
}

// issued is a certificate made as cert-manager makes it from a Certificate.
type issued struct {
	spec certificate
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

// issue makes the certificate spec asks for, signed by ca, or by itself. It
// refuses what cert-manager refuses, and fails on a usage it does not know.
func issue(t *testing.T, spec certificate, ca *issued) *issued {
	t.Helper()
	if n := len(spec.CommonName); n == 0 || n > 64 {
		t.Fatalf("%s: the CN %q has %d characters, cert-manager takes 1 to 64", spec.SecretName, spec.CommonName, n)
	}
	if spec.PrivateKey.Algorithm != "ECDSA" || spec.PrivateKey.Size != 256 {
		t.Fatalf("%s: the key is %s %d, want ECDSA 256", spec.SecretName, spec.PrivateKey.Algorithm, spec.PrivateKey.Size)
	}
	life, err := time.ParseDuration(spec.Duration)
	if err != nil {
		t.Fatalf("%s: %v", spec.SecretName, err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), DNSNames: spec.DNSNames,
		Subject:   pkix.Name{CommonName: spec.CommonName, Organization: spec.Subject.Organizations},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(life),
		BasicConstraintsValid: true, IsCA: spec.IsCA,
	}
	for _, s := range spec.IPAddresses {
		ip := net.ParseIP(s)
		if ip == nil {
			t.Fatalf("%s: %q is no address", spec.SecretName, s)
		}
		tmpl.IPAddresses = append(tmpl.IPAddresses, ip)
	}
	for _, u := range spec.Usages {
		switch u {
		case "digital signature":
			tmpl.KeyUsage |= x509.KeyUsageDigitalSignature
		case "cert sign":
			tmpl.KeyUsage |= x509.KeyUsageCertSign
		case "client auth":
			tmpl.ExtKeyUsage = append(tmpl.ExtKeyUsage, x509.ExtKeyUsageClientAuth)
		case "server auth":
			tmpl.ExtKeyUsage = append(tmpl.ExtKeyUsage, x509.ExtKeyUsageServerAuth)
		case "code signing":
			tmpl.ExtKeyUsage = append(tmpl.ExtKeyUsage, x509.ExtKeyUsageCodeSigning)
		default:
			t.Fatalf("%s: unknown usage %q", spec.SecretName, u)
		}
	}
	parent, signer := tmpl, key
	if ca != nil {
		parent, signer = ca.cert, ca.key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &key.PublicKey, signer)
	if err != nil {
		t.Fatalf("%s: %v", spec.SecretName, err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &issued{spec: spec, cert: cert, key: key}
}

func (i *issued) certPEM() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: i.cert.Raw})
}

func (i *issued) keyPEM(t *testing.T) []byte {
	t.Helper()
	der, err := x509.MarshalECPrivateKey(i.key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der})
}

// issueAll follows every Certificate of a render to its Issuer, as
// cert-manager does, and returns what it issues, by Secret.
func issueAll(t *testing.T, objs []*unstructured.Unstructured) map[string]*issued {
	t.Helper()
	specs := map[string]certificate{}
	caSecret := map[string]string{} // by Issuer; "" is a self-signed one
	for _, o := range objs {
		switch o.GetKind() {
		case "Certificate":
			c := certificateOf(t, objs, o.GetName())
			if _, twice := specs[c.SecretName]; twice || o.GetName() != c.SecretName {
				t.Fatalf("Certificate %s for Secret %s: want one for each, of the same name", o.GetName(), c.SecretName)
			}
			specs[c.SecretName] = c
		case "Issuer":
			caSecret[o.GetName()], _, _ = unstructured.NestedString(o.Object, "spec", "ca", "secretName")
		case "ClusterIssuer":
			t.Errorf("ClusterIssuer %s: every namespace could have a certificate of the cell", o.GetName())
		}
		if (o.GetKind() == "Certificate" || o.GetKind() == "Issuer") && o.GetNamespace() != charttest.Namespace {
			t.Errorf("%s %s is in namespace %q", o.GetKind(), o.GetName(), o.GetNamespace())
		}
	}
	out := map[string]*issued{}
	var get func(secret string) *issued
	get = func(secret string) *issued {
		if i, ok := out[secret]; ok {
			return i
		}
		spec, ok := specs[secret]
		if !ok {
			t.Fatalf("no Certificate fills Secret %s", secret)
		}
		ca, ok := caSecret[spec.IssuerRef.Name]
		if !ok || spec.IssuerRef.Kind != "Issuer" {
			t.Fatalf("%s: there is no %s %s", secret, spec.IssuerRef.Kind, spec.IssuerRef.Name)
		}
		var signer *issued
		if ca != "" {
			signer = get(ca)
		}
		out[secret] = issue(t, spec, signer)
		return out[secret]
	}
	for secret := range specs {
		get(secret)
	}
	return out
}

// Every Secret that a pod of the cell mounts for the cell's API has a
// Certificate, and what cert-manager makes of it is what the cell admits.
func TestCellCertificates(t *testing.T) {
	long := strings.Repeat("h", 44)
	objs := charttest.Render(t, chart, "-f", certManagerValues, "--set-json",
		`cell.hosts=[{"name":"host-1","node":"n1","storageAddresses":["172.18.0.3","fd00:18::3"]},{"name":"`+long+`","node":"n2","storageAddresses":["172.18.0.4"],"migrationAddresses":["10.9.0.4"]}]`)
	certs := issueAll(t, objs)

	ca := certs["ectobase-cell-ca-a"]
	if ca == nil || !ca.cert.IsCA || ca.spec.PrivateKey.RotationPolicy != "Never" || ca.spec.Duration != "87600h" {
		t.Fatalf("the cell's CA is %+v, want one that keeps its key for ten years", ca)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca.cert)

	client := map[string]string{ // Secret: CN and O
		"ectobase-cell-broker":             "ectobase:cell-broker ectobase:cell-broker",
		"ectobase-cell-scheduler":          "ectobase:cell-scheduler ectobase:cell-scheduler",
		"ectobase-cell-controller-manager": "ectobase:cell-controller-manager ectobase:cell-controller-manager",
		"ectobase-hypervisor-host-1":       "system:hypervisor:host-1 ectobase:hypervisors",
		"ectobase-hypervisor-" + long:      "system:hypervisor:" + long + " ectobase:hypervisors",
	}
	for secret, want := range client {
		c := certs[secret]
		if c == nil {
			t.Errorf("there is no certificate for %s", secret)
			continue
		}
		if got := c.cert.Subject.CommonName + " " + strings.Join(c.cert.Subject.Organization, ","); got != want {
			t.Errorf("%s is for %q, want %q", secret, got, want)
		}
		if err := policy.ValidateIdentity(c.cert.Subject.CommonName, c.cert.Subject.Organization); err != nil {
			t.Errorf("%s: the cell refuses it: %v", secret, err)
		}
		verify(t, secret, c.cert, roots, x509.ExtKeyUsageClientAuth)
	}
	if got := fmt.Sprint(certs["ectobase-hypervisor-host-1"].cert.IPAddresses); got != "[172.18.0.3 fd00:18::3]" {
		t.Errorf("host-1's certificate names %s, want its storage addresses", got)
	}

	serving := certs["ectobase-cell-tls"]
	verify(t, "ectobase-cell-tls", serving.cert, roots, x509.ExtKeyUsageServerAuth)
	for _, name := range []string{"172.18.0.2", "ectobase-apiserver.ectobase-system.svc"} {
		if err := serving.cert.VerifyHostname(name); err != nil {
			t.Error(err)
		}
	}

	// A host's for live migration is for both ends, and not for the cell's API.
	for host, address := range map[string]string{"host-1": "fd00:18::3", long: "10.9.0.4"} {
		name := "ectobase-migration-" + host
		c := certs[name]
		if c == nil {
			t.Fatalf("%s has no certificate for live migration", host)
		}
		verify(t, name, c.cert, roots, x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth)
		if err := c.cert.VerifyHostname(address); err != nil {
			t.Error(err)
		}
		if got := c.cert.Subject.Organization; !slices.Equal(got, []string{policy.GroupMigration}) {
			t.Errorf("%s: groups %v", name, got)
		}
		if policy.ValidateIdentity(c.cert.Subject.CommonName, c.cert.Subject.Organization) == nil {
			t.Errorf("%s: the cell's API takes it", name)
		}
	}

	// A volume plugin's signs statements that a provider takes, and nothing else.
	for _, host := range []string{"host-1", long} {
		plugin := certs["ectobase-volumeplugin-"+host]
		if plugin == nil {
			t.Fatalf("%s has no certificate for its volume plugin", host)
		}
		verify(t, "ectobase-volumeplugin-"+host, plugin.cert, roots, x509.ExtKeyUsageCodeSigning)
		signer, err := statement.NewSigner(plugin.certPEM(), plugin.keyPEM(t))
		if err != nil {
			t.Fatal(err)
		}
		signed, err := signer.Sign(&corev1alpha1.ReleaseStatement{
			VolumeId: "v", AttachmentId: "a", Epoch: 1, BindingRevision: 1,
			Host: &corev1alpha1.HostIncarnation{Name: host, Uid: "u"}, BootId: "b",
			Outcome: corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_FLUSHED, Settled: true, NoClientLeft: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := statement.Verify(signed, roots, time.Now(), statement.Holder{VolumeID: "v", AttachmentID: "a", Epoch: 1, BindingRevision: 1, HostName: host, HostUID: "u"}); err != nil {
			t.Errorf("a provider refuses what %s's volume plugin signs: %v", host, err)
		}
	}

	if want := len(client) + 6; len(certs) != want { // the CA, serving, two plugins, two migrations
		t.Errorf("the chart asks for %d certificates, want %d", len(certs), want)
	}
	for secret, c := range certs {
		if secret != "ectobase-cell-ca-a" && (c.spec.PrivateKey.RotationPolicy != "Always" || c.spec.Duration != "2160h") {
			t.Errorf("%s: %+v, want a new key every time and 90 days", secret, c.spec)
		}
		if c.spec.RevisionHistoryLimit != 2 {
			t.Errorf("%s keeps %d requests, want 2", secret, c.spec.RevisionHistoryLimit)
		}
	}
	for _, w := range workloads(objs) {
		for _, s := range secretVolumes(w) {
			if (strings.HasPrefix(s, "ectobase-cell-") || strings.HasPrefix(s, "ectobase-hypervisor-")) && certs[s] == nil {
				t.Errorf("%s mounts %s, which nobody issues", w.GetName(), s)
			}
		}
	}
}

func verify(t *testing.T, name string, c *x509.Certificate, roots *x509.CertPool, usages ...x509.ExtKeyUsage) {
	t.Helper()
	for _, usage := range usages {
		if _, err := c.Verify(x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{usage}}); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	if !slices.Equal(c.ExtKeyUsage, usages) {
		t.Errorf("%s has the usages %v, want only %v", name, c.ExtKeyUsage, usages)
	}
}

// The serving certificate names the host of cell.server, whatever it is.
func TestCellServingNames(t *testing.T) {
	for server, want := range map[string]string{
		"https://cell-a.example.org:30443":               "cell-a.example.org",
		"https://cell-a.example.org":                     "cell-a.example.org",
		"https://[fd00:18::2]:30443":                     "fd00:18::2",
		"https://ectobase-apiserver.ectobase-system.svc": "ectobase-apiserver.ectobase-system.svc",
	} {
		certs := issueAll(t, charttest.Render(t, chart, "-f", certManagerValues, "--set", "cell.server="+server))
		if err := certs["ectobase-cell-tls"].cert.VerifyHostname(want); err != nil {
			t.Errorf("%s: %v", server, err)
		}
	}
}

// Without cert-manager, and in central, there is none of it.
func TestOnlyACellWithCertManagerHasCellCertificates(t *testing.T) {
	for name, args := range map[string][]string{
		"a cell without cert-manager": {"-f", cellValues},
		"central with cert-manager":   {"--set", "certManager.enabled=true"},
	} {
		for _, o := range charttest.Render(t, chart, args...) {
			if (o.GetKind() == "Certificate" || o.GetKind() == "Issuer") && strings.HasPrefix(o.GetName(), "ectobase-cell") {
				t.Errorf("%s has %s %s", name, o.GetKind(), o.GetName())
			}
		}
	}
}

func TestCellCertificatesRefuse(t *testing.T) {
	for name, tt := range map[string]struct{ set, want string }{
		"a host name too long for a CN": {`cell.hosts=[{"name":"` + strings.Repeat("h", 45) + `","node":"n","storageAddresses":["10.0.0.1"]}]`, "more than 44 characters"},
		"no CA":                         {`cell.ca.names=[]`, "cell.ca.names is required"},
		"a CA twice":                    {`cell.ca.names=["a","a"]`, "a name twice"},
		"a CA name with a dot":          {`cell.ca.names=["a","b.c"]`, `"b.c" is not a name`},
		"a signer that is no CA":        {`cell.ca.signer="b"`, `cell.ca.signer: "b" is not in cell.ca.names`},
	} {
		if msg := charttest.RenderError(t, chart, "-f", certManagerValues, "--set-json", tt.set); !strings.Contains(msg, tt.want) {
			t.Errorf("%s: render error %q lacks %q", name, msg, tt.want)
		}
	}
}

// certificateOf returns the spec of the Certificate for secret.
func certificateOf(t *testing.T, objs []*unstructured.Unstructured, secret string) certificate {
	t.Helper()
	var c certificate
	spec, _, _ := unstructured.NestedMap(charttest.Find(t, objs, "Certificate", secret).Object, "spec")
	if err := runtime.DefaultUnstructuredConverter.FromUnstructuredWithValidation(spec, &c, true); err != nil {
		t.Fatalf("Certificate %s: %v", secret, err)
	}
	return c
}
