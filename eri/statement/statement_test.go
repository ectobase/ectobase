// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package statement_test

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
)

const (
	flushed     = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_FLUSHED
	neverStaged = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_NEVER_STAGED
	unsure      = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE
)

var now = time.Now()

type authority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pool *x509.CertPool
}

func newKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must(t, err)
	return key
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func newAuthority(t *testing.T) *authority {
	t.Helper()
	key := newKey(t)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "cell"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageCertSign, BasicConstraintsValid: true, IsCA: true}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	must(t, err)
	cert, err := x509.ParseCertificate(der)
	must(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &authority{cert, key, pool}
}

// plugin is the template of the certificate of host's plugin.
func plugin(host string) *x509.Certificate {
	return &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: statement.UserPrefix + host, Organization: []string{statement.Group}},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{statement.KeyUsage}}
}

func (a *authority) issue(t *testing.T, tmpl *x509.Certificate, key crypto.Signer) (der, certPEM, keyPEM []byte) {
	t.Helper()
	der, err := x509.CreateCertificate(rand.Reader, tmpl, a.cert, key.Public(), a.key)
	must(t, err)
	k, err := x509.MarshalPKCS8PrivateKey(key)
	must(t, err)
	return der, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: k})
}

func (a *authority) signer(t *testing.T, tmpl *x509.Certificate) *statement.Signer {
	t.Helper()
	_, c, k := a.issue(t, tmpl, newKey(t))
	s, err := statement.NewSigner(c, k)
	must(t, err)
	return s
}

func holder() statement.Holder {
	return statement.Holder{VolumeID: "v", AttachmentID: "a", Epoch: 7, BindingRevision: 2, HostName: "h1", HostUID: "u1", Clients: []string{"c1"}}
}

func said(change func(*corev1alpha1.ReleaseStatement)) *corev1alpha1.ReleaseStatement {
	st := &corev1alpha1.ReleaseStatement{VolumeId: "v", AttachmentId: "a", Epoch: 7, BindingRevision: 2,
		Host: &corev1alpha1.HostIncarnation{Name: "h1", Uid: "u1"}, BootId: "b", Outcome: flushed, Clients: []string{"c0", "c1"}, Settled: true}
	if change != nil {
		change(st)
	}
	return st
}

func sign(t *testing.T, s *statement.Signer, st *corev1alpha1.ReleaseStatement) *corev1alpha1.SignedStatement {
	t.Helper()
	signed, err := s.Sign(st)
	must(t, err)
	return signed
}

func TestSignAndVerify(t *testing.T) {
	ca := newAuthority(t)
	_, edKey, err := ed25519.GenerateKey(rand.Reader)
	must(t, err)
	for name, key := range map[string]crypto.Signer{"ECDSA": newKey(t), "Ed25519": edKey} {
		t.Run(name, func(t *testing.T) {
			_, c, k := ca.issue(t, plugin("h1"), key)
			s, err := statement.NewSigner(c, k)
			must(t, err)
			want := said(nil)
			text, err := statement.Encode(sign(t, s, want))
			must(t, err)
			signed, err := statement.Decode(text)
			must(t, err)
			got, err := statement.Verify(signed, ca.pool, now, holder())
			must(t, err)
			if !proto.Equal(got, want) {
				t.Fatalf("verified %v, want %v", got, want)
			}
		})
	}
}

// TestVerifyRefuses: a statement that is not about the holder on record, or
// that the host's plugin did not sign, ends nothing.
func TestVerifyRefuses(t *testing.T) {
	ca, other := newAuthority(t), newAuthority(t)
	good := ca.signer(t, plugin("h1"))
	about := func(change func(*corev1alpha1.ReleaseStatement)) *corev1alpha1.SignedStatement {
		return sign(t, good, said(change))
	}
	altered := func(change func(*corev1alpha1.SignedStatement)) *corev1alpha1.SignedStatement {
		s := proto.CloneOf(about(nil))
		change(s)
		return s
	}
	// forged is signed as Sign does, by a certificate NewSigner refuses.
	forged := func(change func(*x509.Certificate)) *corev1alpha1.SignedStatement {
		tmpl, key := plugin("h1"), newKey(t)
		change(tmpl)
		der, _, _ := ca.issue(t, tmpl, key)
		return forge(t, key, der, said(nil))
	}
	for name, c := range map[string]struct {
		signed *corev1alpha1.SignedStatement
		want   string
	}{
		"wrong volume":     {about(func(s *corev1alpha1.ReleaseStatement) { s.VolumeId = "w" }), "is about attachment"},
		"wrong attachment": {about(func(s *corev1alpha1.ReleaseStatement) { s.AttachmentId = "b" }), "is about attachment"},
		"wrong epoch":      {about(func(s *corev1alpha1.ReleaseStatement) { s.Epoch = 6 }), "is about attachment"},
		"wrong revision":   {about(func(s *corev1alpha1.ReleaseStatement) { s.BindingRevision = 1 }), "binding revision 1, not 2"},
		"wrong host UID":   {about(func(s *corev1alpha1.ReleaseStatement) { s.Host.Uid = "u0" }), "is of host h1 (u0)"},
		"wrong host":       {sign(t, ca.signer(t, plugin("h2")), said(func(s *corev1alpha1.ReleaseStatement) { s.Host.Name = "h2" })), "is of host h2"},
		"another host's plugin": {sign(t, ca.signer(t, plugin("h2")), said(nil)),
			`"system:volumeplugin:h2" signed it for host "h1"`},
		"missing client": {about(func(s *corev1alpha1.ReleaseStatement) { s.Clients = []string{"c0"} }), `["c1"] are gone`},
		"never staged, but the backend saw a client": {about(func(s *corev1alpha1.ReleaseStatement) { s.Outcome, s.Clients = neverStaged, nil }), "are gone"},
		"another cell's CA":                          {sign(t, other.signer(t, plugin("h1")), said(nil)), "unknown authority"},
		"expired": {sign(t, ca.signer(t, func() *x509.Certificate {
			c := plugin("h1")
			c.NotBefore, c.NotAfter = now.Add(-2*time.Minute), now.Add(-time.Minute)
			return c
		}()), said(nil)), "expired"},
		"altered statement": {altered(func(s *corev1alpha1.SignedStatement) {
			raw, err := proto.Marshal(said(func(s *corev1alpha1.ReleaseStatement) { s.BootId = "x" }))
			must(t, err)
			s.Statement = raw
		}), "signature"},
		"altered signature":  {altered(func(s *corev1alpha1.SignedStatement) { s.Signature[len(s.Signature)-1] ^= 1 }), "signature"},
		"no signature":       {altered(func(s *corev1alpha1.SignedStatement) { s.Signature = nil }), "signature"},
		"no certificate":     {altered(func(s *corev1alpha1.SignedStatement) { s.CertificateChain = nil }), "no certificate"},
		"broken certificate": {altered(func(s *corev1alpha1.SignedStatement) { s.CertificateChain = [][]byte{{1}} }), "certificate"},
		"too large":          {altered(func(s *corev1alpha1.SignedStatement) { s.Signature = bytes.Repeat([]byte{1}, statement.MaxEncoded) }), "at most"},
		"nil":                {nil, "no certificate"},
		"a hypervisor's certificate": {forged(func(c *x509.Certificate) {
			c.Subject = pkix.Name{CommonName: "system:hypervisor:h1", Organization: []string{"ectobase:hypervisors"}}
		}), "not a volume plugin's"},
		"the name without the group":     {forged(func(c *x509.Certificate) { c.Subject.Organization = nil }), "not a volume plugin's"},
		"a group more":                   {forged(func(c *x509.Certificate) { c.Subject.Organization = append(c.Subject.Organization, "system:masters") }), "not a volume plugin's"},
		"a name without a host":          {forged(func(c *x509.Certificate) { c.Subject.CommonName = statement.UserPrefix }), "not a volume plugin's"},
		"a certificate for a client":     {forged(func(c *x509.Certificate) { c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth} }), "key usage"},
		"a certificate for a client too": {forged(func(c *x509.Certificate) { c.ExtKeyUsage = append(c.ExtKeyUsage, x509.ExtKeyUsageClientAuth) }), "statements only"},
		"a certificate for any use":      {forged(func(c *x509.Certificate) { c.ExtKeyUsage = nil }), "statements only"},
		"signed for another purpose": {func() *corev1alpha1.SignedStatement {
			key := newKey(t)
			der, _, _ := ca.issue(t, plugin("h1"), key)
			raw, err := proto.Marshal(said(nil))
			must(t, err)
			return &corev1alpha1.SignedStatement{Statement: raw, Signature: signRaw(t, key, raw), CertificateChain: [][]byte{der}}
		}(), "signature"},
		"unknown field": {func() *corev1alpha1.SignedStatement {
			key, st := newKey(t), said(nil)
			der, _, _ := ca.issue(t, plugin("h1"), key)
			st.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1))
			return forge(t, key, der, st)
		}(), "does not know"},
		"no outcome": {func() *corev1alpha1.SignedStatement {
			key := newKey(t)
			der, _, _ := ca.issue(t, plugin("h1"), key)
			return forge(t, key, der, said(func(s *corev1alpha1.ReleaseStatement) { s.Outcome = 0 }))
		}(), "has outcome"},
		"flushed, not settled": {func() *corev1alpha1.SignedStatement {
			key := newKey(t)
			der, _, _ := ca.issue(t, plugin("h1"), key)
			return forge(t, key, der, said(func(s *corev1alpha1.ReleaseStatement) { s.Settled = false }))
		}(), "not that every request was answered"},
	} {
		t.Run(name, func(t *testing.T) {
			st, err := statement.Verify(c.signed, ca.pool, now, holder())
			if err == nil || !strings.Contains(err.Error(), c.want) || st != nil {
				t.Fatalf("Verify = %v, %v; want an error with %q", st, err, c.want)
			}
		})
	}
	// Without a CA for the cell the system's would count.
	if _, err := statement.Verify(about(nil), nil, now, holder()); err == nil || !strings.Contains(err.Error(), "no CA is known") {
		t.Fatalf("Verify without a CA: %v", err)
	}
}

func signRaw(t *testing.T, key crypto.Signer, msg []byte) []byte {
	t.Helper()
	sum := sha256.Sum256(msg)
	sig, err := key.Sign(rand.Reader, sum[:], crypto.SHA256)
	must(t, err)
	return sig
}

func forge(t *testing.T, key crypto.Signer, der []byte, st *corev1alpha1.ReleaseStatement) *corev1alpha1.SignedStatement {
	t.Helper()
	raw, err := proto.Marshal(st)
	must(t, err)
	return &corev1alpha1.SignedStatement{Statement: raw, Signature: signRaw(t, key, append([]byte("ectobase.dev/eri/release-statement/v1\x00"), raw...)), CertificateChain: [][]byte{der}}
}

func TestJudge(t *testing.T) {
	ca := newAuthority(t)
	s := ca.signer(t, plugin("h1"))
	mine := sign(t, s, said(nil))
	earlier := sign(t, s, said(func(s *corev1alpha1.ReleaseStatement) { s.BindingRevision = 1 }))
	doubt := sign(t, s, said(func(s *corev1alpha1.ReleaseStatement) { s.Outcome = unsure }))
	for name, c := range map[string]struct {
		signed []*corev1alpha1.SignedStatement
		reason string
		text   string
	}{
		"none":                             {nil, eristatus.ReasonReleaseRequired, "no statement"},
		"the one":                          {[]*corev1alpha1.SignedStatement{mine}, "", ""},
		"the one among others":             {[]*corev1alpha1.SignedStatement{earlier, mine, {}}, "", ""},
		"only another revision's":          {[]*corev1alpha1.SignedStatement{earlier}, eristatus.ReasonReleaseRequired, "revision 1"},
		"unsure":                           {[]*corev1alpha1.SignedStatement{doubt}, eristatus.ReasonReleaseUnsure, "h1"},
		"unsure once is unsure, before":    {[]*corev1alpha1.SignedStatement{doubt, mine}, eristatus.ReasonReleaseUnsure, "h1"},
		"unsure once is unsure, afterward": {[]*corev1alpha1.SignedStatement{mine, doubt}, eristatus.ReasonReleaseUnsure, "h1"},
	} {
		t.Run(name, func(t *testing.T) {
			st, err := statement.Judge(c.signed, ca.pool, now, holder())
			if got := eristatus.Reason(err); got != c.reason || (err == nil) != (st != nil) || err != nil && !strings.Contains(err.Error(), c.text) {
				t.Fatalf("Judge = %v, %v; want reason %q with %q", st, err, c.reason, c.text)
			}
		})
	}
}

// TestLate: of a fenced holder, the outcome takes a statement that names every
// client, and the end of an exclusion a settled one.
func TestLate(t *testing.T) {
	ca := newAuthority(t)
	s := ca.signer(t, plugin("h1"))
	say := func(change func(*corev1alpha1.ReleaseStatement)) *corev1alpha1.SignedStatement {
		return sign(t, s, said(change))
	}
	mine := say(nil)
	partial := say(func(s *corev1alpha1.ReleaseStatement) { s.Clients = []string{"c0"} })
	doubt := say(func(s *corev1alpha1.ReleaseStatement) { s.Outcome, s.Settled = unsure, false })
	settled := say(func(s *corev1alpha1.ReleaseStatement) { s.Outcome = unsure })
	earlier := say(func(s *corev1alpha1.ReleaseStatement) { s.BindingRevision = 1 })
	for name, c := range map[string]struct {
		signed  []*corev1alpha1.SignedStatement
		outcome corev1alpha1.ReleaseOutcome
		gone    []string
	}{
		"none":                   {nil, 0, nil},
		"flushed":                {[]*corev1alpha1.SignedStatement{mine, mine}, flushed, []string{"c0", "c1"}},
		"flushed, one left out":  {[]*corev1alpha1.SignedStatement{partial}, 0, []string{"c0"}},
		"another revision's":     {[]*corev1alpha1.SignedStatement{earlier, {}}, 0, nil},
		"unsure":                 {[]*corev1alpha1.SignedStatement{doubt}, unsure, nil},
		"unsure, settled":        {[]*corev1alpha1.SignedStatement{settled}, unsure, []string{"c0", "c1"}},
		"unsure once, before":    {[]*corev1alpha1.SignedStatement{doubt, mine}, unsure, []string{"c0", "c1"}},
		"unsure once, afterward": {[]*corev1alpha1.SignedStatement{mine, doubt}, unsure, []string{"c0", "c1"}},
	} {
		t.Run(name, func(t *testing.T) {
			outcome, gone := statement.Late(c.signed, ca.pool, now, holder())
			if outcome != c.outcome || !slices.Equal(gone, c.gone) {
				t.Fatalf("Late = %v, %q; want %v, %q", outcome, gone, c.outcome, c.gone)
			}
		})
	}
}

// TestNoClientLeft: a settled statement that says that no client is left covers
// one that it does not name, if the backend saw that at the host with the host's
// credential. It covers nothing else, and changes no outcome.
func TestNoClientLeft(t *testing.T) {
	ca := newAuthority(t)
	s := ca.signer(t, plugin("h1"))
	// c1 is what the plugin knows; c2 is a failed Stage's.
	want := holder()
	want.Clients = []string{"c1", "c2"}
	atHost := want
	atHost.HostClients = []string{"c1", "c2"}
	for name, c := range map[string]struct {
		change  func(*corev1alpha1.ReleaseStatement)
		want    statement.Holder
		reason  string // Judge's, "" for released
		outcome corev1alpha1.ReleaseOutcome
		gone    []string
	}{
		"covers one at the host's address": {nil, atHost, "", flushed, []string{"c1", "c2"}},
		"covers it when it names none": {func(s *corev1alpha1.ReleaseStatement) { s.Clients = nil },
			atHost, "", flushed, []string{"c1", "c2"}},
		"covers none that the backend saw elsewhere": {nil, want, eristatus.ReasonReleaseRequired, 0, []string{"c1"}},
		"without it, none is covered": {func(s *corev1alpha1.ReleaseStatement) { s.NoClientLeft = false },
			atHost, eristatus.ReasonReleaseRequired, 0, []string{"c1"}},
		"not settled, it covers none": {func(s *corev1alpha1.ReleaseStatement) { s.Outcome, s.Settled = unsure, false },
			atHost, eristatus.ReasonReleaseRequired, 0, nil},
		"unsure stays unsure": {func(s *corev1alpha1.ReleaseStatement) { s.Outcome = unsure },
			atHost, eristatus.ReasonReleaseUnsure, unsure, []string{"c1", "c2"}},
		"of an earlier binding, it covers none": {func(s *corev1alpha1.ReleaseStatement) { s.BindingRevision = 1 },
			atHost, eristatus.ReasonReleaseRequired, 0, nil},
	} {
		t.Run(name, func(t *testing.T) {
			signed := []*corev1alpha1.SignedStatement{sign(t, s, said(func(s *corev1alpha1.ReleaseStatement) {
				s.Clients, s.NoClientLeft = []string{"c1"}, true
				if c.change != nil {
					c.change(s)
				}
			}))}
			st, err := statement.Judge(signed, ca.pool, now, c.want)
			if got := eristatus.Reason(err); got != c.reason || (err == nil) != (st != nil) {
				t.Errorf("Judge = %v, %v; want reason %q", st, err, c.reason)
			}
			if outcome, gone := statement.Late(signed, ca.pool, now, c.want); outcome != c.outcome || !slices.Equal(gone, c.gone) {
				t.Errorf("Late = %v, %q; want %v, %q", outcome, gone, c.outcome, c.gone)
			}
		})
	}
}

func TestSignerRefuses(t *testing.T) {
	ca := newAuthority(t)
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	must(t, err)
	hypervisor := plugin("h1")
	hypervisor.Subject.CommonName = "system:hypervisor:h1"
	for name, c := range map[string]struct {
		tmpl *x509.Certificate
		key  crypto.Signer
	}{"a hypervisor's certificate": {hypervisor, newKey(t)}, "an RSA key": {plugin("h1"), rsaKey}} {
		_, cert, key := ca.issue(t, c.tmpl, c.key)
		if _, err := statement.NewSigner(cert, key); err == nil {
			t.Errorf("NewSigner took %s", name)
		}
	}
	s := ca.signer(t, plugin("h1"))
	for name, change := range map[string]func(*corev1alpha1.ReleaseStatement){
		"no volume":                  func(s *corev1alpha1.ReleaseStatement) { s.VolumeId = "" },
		"no attachment":              func(s *corev1alpha1.ReleaseStatement) { s.AttachmentId = "" },
		"no epoch":                   func(s *corev1alpha1.ReleaseStatement) { s.Epoch = 0 },
		"no revision":                func(s *corev1alpha1.ReleaseStatement) { s.BindingRevision = 0 },
		"no host":                    func(s *corev1alpha1.ReleaseStatement) { s.Host = nil },
		"no outcome":                 func(s *corev1alpha1.ReleaseStatement) { s.Outcome = 0 },
		"flushed, not settled":       func(s *corev1alpha1.ReleaseStatement) { s.Settled = false },
		"never staged, not settled":  func(s *corev1alpha1.ReleaseStatement) { s.Outcome, s.Clients, s.Settled = neverStaged, nil, false },
		"an outcome nobody knows":    func(s *corev1alpha1.ReleaseStatement) { s.Outcome = 9 },
		"never staged, with clients": func(s *corev1alpha1.ReleaseStatement) { s.Outcome = neverStaged },
		"never staged, and no client left": func(s *corev1alpha1.ReleaseStatement) {
			s.Outcome, s.Clients, s.NoClientLeft = neverStaged, nil, true
		},
		"a client without a name": func(s *corev1alpha1.ReleaseStatement) { s.Clients = []string{""} },
		"too many clients": func(s *corev1alpha1.ReleaseStatement) {
			for i := range 1000 {
				s.Clients = append(s.Clients, fmt.Sprintf("10.0.0.1:0/%d", i))
			}
		},
	} {
		if _, err := s.Sign(said(change)); err == nil {
			t.Errorf("signed a statement with %s", name)
		}
	}
}

func TestDecodeRefuses(t *testing.T) {
	for name, text := range map[string]string{"no base64": "%", "no message": "AAAA", "too long": strings.Repeat("A", statement.MaxEncoded+4)} {
		if _, err := statement.Decode(text); err == nil {
			t.Errorf("decoded %s", name)
		}
	}
}

// TestReason: what a backend goes by. One that does not end generations takes the word
// that the host restarted, and no other reason.
func TestReason(t *testing.T) {
	const (
		none = corev1alpha1.UnsureReason_UNSURE_REASON_UNSPECIFIED
		over = corev1alpha1.UnsureReason_UNSURE_REASON_GENERATION_OVER
		cut  = corev1alpha1.UnsureReason_UNSURE_REASON_CUT_OFF
	)
	ca := newAuthority(t)
	s := ca.signer(t, plugin("h1"))
	say := func(generation string, why corev1alpha1.UnsureReason, change func(*corev1alpha1.ReleaseStatement)) *corev1alpha1.SignedStatement {
		return sign(t, s, said(func(st *corev1alpha1.ReleaseStatement) {
			st.Host.Generation, st.Outcome, st.Settled, st.UnsureReason = generation, unsure, false, why
			if change != nil {
				change(st)
			}
		}))
	}
	noClients := func(st *corev1alpha1.ReleaseStatement) { st.Clients = nil }
	flushedToo := sign(t, s, said(func(st *corev1alpha1.ReleaseStatement) { st.Host.Generation = "x" }))
	for name, c := range map[string]struct {
		generation string
		signed     []*corev1alpha1.SignedStatement
		judged     string
		want       corev1alpha1.UnsureReason
	}{
		"generation over":                    {"x", []*corev1alpha1.SignedStatement{say("x", over, nil)}, eristatus.ReasonReleaseUnsure, over},
		"cut off":                            {"x", []*corev1alpha1.SignedStatement{say("x", cut, nil)}, eristatus.ReasonReleaseUnsure, cut},
		"it need not name the clients":       {"x", []*corev1alpha1.SignedStatement{say("x", over, noClients)}, eristatus.ReasonReleaseUnsure, over},
		"without a reason it has to":         {"x", []*corev1alpha1.SignedStatement{say("x", none, noClients)}, eristatus.ReasonReleaseRequired, none},
		"no reason":                          {"x", []*corev1alpha1.SignedStatement{say("x", none, nil)}, eristatus.ReasonReleaseUnsure, none},
		"no reason beside one":               {"x", []*corev1alpha1.SignedStatement{say("x", over, nil), say("x", none, nil)}, eristatus.ReasonReleaseUnsure, none},
		"cut off, and restarted since":       {"x", []*corev1alpha1.SignedStatement{say("x", over, nil), say("x", cut, nil)}, eristatus.ReasonReleaseUnsure, over},
		"FLUSHED does not outweigh a reason": {"x", []*corev1alpha1.SignedStatement{flushedToo, say("x", cut, nil)}, eristatus.ReasonReleaseUnsure, cut},
		"settled":                            {"x", []*corev1alpha1.SignedStatement{say("x", over, func(st *corev1alpha1.ReleaseStatement) { st.Settled = true })}, eristatus.ReasonReleaseUnsure, over},
		"another generation's":               {"x", []*corev1alpha1.SignedStatement{say("y", over, nil)}, eristatus.ReasonReleaseRequired, none},
		"without a generation":               {"x", []*corev1alpha1.SignedStatement{say("", over, nil)}, eristatus.ReasonReleaseRequired, none},
		"a backend that ends none":           {"", []*corev1alpha1.SignedStatement{say("y", over, nil)}, eristatus.ReasonReleaseUnsure, over},
		"it wants no clients either":         {"", []*corev1alpha1.SignedStatement{say("y", over, noClients)}, eristatus.ReasonReleaseUnsure, over},
		"it knows nothing of a cut":          {"", []*corev1alpha1.SignedStatement{say("y", cut, nil)}, eristatus.ReasonReleaseUnsure, none},
		"and wants the clients there":        {"", []*corev1alpha1.SignedStatement{say("y", cut, noClients)}, eristatus.ReasonReleaseRequired, none},
	} {
		t.Run(name, func(t *testing.T) {
			want := holder()
			want.Generation = c.generation
			if _, err := statement.Judge(c.signed, ca.pool, now, want); eristatus.Reason(err) != c.judged {
				t.Errorf("Judge: %v, want reason %q", err, c.judged)
			}
			if got := statement.Reason(c.signed, ca.pool, now, want); got != c.want {
				t.Errorf("Reason = %v, want %v", got, c.want)
			}
		})
	}
}

// TestReasonOnlyWithUnsure: no plugin can sign a reason beside another outcome,
// nor one nobody knows.
func TestReasonOnlyWithUnsure(t *testing.T) {
	s := newAuthority(t).signer(t, plugin("h1"))
	for name, change := range map[string]func(*corev1alpha1.ReleaseStatement){
		"FLUSHED": func(st *corev1alpha1.ReleaseStatement) {
			st.UnsureReason = corev1alpha1.UnsureReason_UNSURE_REASON_CUT_OFF
		},
		"NEVER_STAGED": func(st *corev1alpha1.ReleaseStatement) {
			st.Outcome, st.Clients = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_NEVER_STAGED, nil
			st.UnsureReason = corev1alpha1.UnsureReason_UNSURE_REASON_GENERATION_OVER
		},
		"an unknown reason": func(st *corev1alpha1.ReleaseStatement) { st.Outcome, st.UnsureReason = unsure, 9 },
	} {
		if _, err := s.Sign(said(change)); err == nil {
			t.Errorf("signed a reason with %s", name)
		}
	}
}
