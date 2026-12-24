// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/server/dynamiccertificates"
	genericoptions "k8s.io/apiserver/pkg/server/options"
)

// The server reads the aggregator's CA from the cluster only once it listens. While
// the cluster holds that back, a caller that the aggregator vouches for is anonymous,
// and the replica is not ready.
func TestNotReadyWithoutTheAggregatorsCA(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "front-proxy"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	bundle := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	config := corev1.ConfigMap{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceSystem, Name: "extension-apiserver-authentication", ResourceVersion: "1"},
		Data: map[string]string{
			"client-ca-file": bundle, "requestheader-client-ca-file": bundle, "requestheader-allowed-names": `[]`,
			"requestheader-username-headers": `["X-Remote-User"]`, "requestheader-uid-headers": `["X-Remote-Uid"]`,
			"requestheader-group-headers": `["X-Remote-Group"]`, "requestheader-extra-headers-prefix": `["X-Remote-Extra-"]`,
		},
	}

	release := make(chan struct{})
	cluster := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/v1/namespaces/kube-system/configmaps/"+config.Name { // the one read before the server listens
			_ = json.NewEncoder(w).Encode(config)
			return
		}
		select { // the informers
		case <-release:
		case <-r.Context().Done():
			return
		}
		q := r.URL.Query()
		switch {
		case q.Get("sendInitialEvents") != "": // the informer lists instead
			w.WriteHeader(http.StatusBadRequest)
		case q.Get("watch") != "":
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		default:
			_ = json.NewEncoder(w).Encode(corev1.ConfigMapList{
				TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMapList"},
				ListMeta: metav1.ListMeta{ResourceVersion: "1"}, Items: []corev1.ConfigMap{config},
			})
		}
	}))
	t.Cleanup(cluster.Close)
	t.Cleanup(cluster.CloseClientConnections)
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(kubeconfig, []byte(`{"apiVersion":"v1","kind":"Config","current-context":"c",
"clusters":[{"name":"c","cluster":{"server":"`+cluster.URL+`"}}],"contexts":[{"name":"c","context":{"cluster":"c"}}]}`), 0o600); err != nil {
		t.Fatal(err)
	}

	options := genericoptions.NewDelegatingAuthenticationOptions()
	options.RemoteKubeConfigFile = kubeconfig
	authn, serving := &genericapiserver.AuthenticationInfo{}, &genericapiserver.SecureServingInfo{}
	if err := options.ApplyTo(authn, serving, nil); err != nil {
		t.Fatal(err)
	}
	// What SecureServingInfo.Serve does before it listens.
	cas := serving.ClientCA.(dynamiccertificates.ControllerRunner)
	if err := cas.RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	go cas.Run(t.Context(), 1)

	user := func() string {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}}
		r.Header.Set("X-Remote-User", "a-broker")
		resp, ok, err := authn.Authenticator.AuthenticateRequest(r)
		if err != nil || !ok {
			t.Fatalf("authenticating: %v, %v", ok, err)
		}
		return resp.User.GetName()
	}
	ready := aggregatorReadyz(authn.RequestHeaderConfig)
	for range 5 {
		if got := user(); got != "system:anonymous" {
			t.Fatalf("the caller is %s while the CA is held back", got)
		}
		if ready.Check(nil) == nil {
			t.Fatal("ready while the aggregator's callers are anonymous")
		}
		time.Sleep(50 * time.Millisecond)
	}
	close(release)
	for deadline := time.Now().Add(20 * time.Second); ready.Check(nil) != nil; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("never ready")
		}
	}
	if got := user(); got != "a-broker" {
		t.Fatalf("ready, and the caller is %s", got)
	}
}
