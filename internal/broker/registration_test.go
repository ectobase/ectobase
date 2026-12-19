// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	authenticationv1 "k8s.io/api/authentication/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"

	"github.com/ectobase/ectobase/internal/broker"
)

func TestCentralEndpoint(t *testing.T) {
	ca := []byte("-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n")
	cfg := &rest.Config{Host: "https://central:6443", TLSClientConfig: rest.TLSClientConfig{CAData: ca}}
	e, err := broker.CentralEndpointOf(cfg)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(ca)
	if e.Server != "https://central:6443" || e.CASHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("%+v", e)
	}
	if _, err := broker.CentralEndpointOf(&rest.Config{Host: "https://central:6443"}); err == nil {
		t.Fatal("a central without a CA must be refused")
	}
	if _, err := broker.CentralEndpointOf(&rest.Config{Host: "https://central:6443", TLSClientConfig: rest.TLSClientConfig{Insecure: true, CAData: ca}}); err == nil {
		t.Fatal("an insecure central must be refused")
	}
	if _, err := broker.CentralEndpointOf(&rest.Config{Host: "http://central:6443", TLSClientConfig: rest.TLSClientConfig{CAData: ca}}); err == nil {
		t.Fatal("a central without TLS must be refused")
	}

	file := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(file, ca, 0o600); err != nil {
		t.Fatal(err)
	}
	e, err = broker.CentralEndpointOf(&rest.Config{Host: "https://central:6443", TLSClientConfig: rest.TLSClientConfig{CAFile: file}})
	if err != nil || e.CASHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("a CA file is hashed as its bytes: %+v, %v", e, err)
	}
}

func TestPrincipal(t *testing.T) {
	review := func(name string, uid types.UID) *kubefake.Clientset {
		cs := kubefake.NewClientset()
		cs.PrependReactor("create", "selfsubjectreviews", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, &authenticationv1.SelfSubjectReview{Status: authenticationv1.SelfSubjectReviewStatus{
				UserInfo: authenticationv1.UserInfo{Username: name, UID: string(uid)},
			}}, nil
		})
		return cs
	}
	uid, err := broker.Principal(context.Background(), review("system:serviceaccount:ectobase-cells:cell-a", "p1"), "cell-a")
	if err != nil || uid != "p1" {
		t.Fatalf("the cell's principal: %q, %v", uid, err)
	}
	_, err = broker.Principal(context.Background(), review("system:serviceaccount:ectobase-cells:cell-b", "p2"), "cell-a")
	if err == nil || !strings.Contains(err.Error(), "cell-b") {
		t.Fatalf("another cell's principal must be refused, naming the identity found: %v", err)
	}
	if _, err := broker.Principal(context.Background(), review("system:serviceaccount:ectobase-cells:cell-a", ""), "cell-a"); err == nil {
		t.Fatal("a principal without a UID must be refused")
	}
}
