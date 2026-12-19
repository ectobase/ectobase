// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package credagent_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/internal/credagent"
)

// The agent against a real kube-apiserver, with the per-cell objects the
// CellReconciler makes (cell.Objects): the bootstrap credential of
// ectobase-cell-agents/cell-a mints tokens of ectobase-cells/cell-a, which
// authenticate as the cell's principal; another cell's bootstrap
// credential is refused.
func TestAgentAgainstKubeAPIServer(t *testing.T) {
	env := &envtest.Environment{}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	ctx := context.Background()
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	admin, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	for _, ns := range []string{computev1alpha1.CellNamespace, computev1alpha1.CellAgentNamespace} {
		if err := admin.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"cell-a", "cell-b"} {
		cc := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name)}}
		for _, obj := range cell.Objects(cc) {
			if err := admin.Create(ctx, obj); err != nil {
				t.Fatal(err)
			}
		}
	}
	cs := kubernetes.NewForConfigOrDie(cfg)
	bootstrap := func(cell string) *rest.Config {
		tr, err := cs.CoreV1().ServiceAccounts(computev1alpha1.CellAgentNamespace).CreateToken(ctx, cell,
			&authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: ptr.To[int64](3600)}}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		c := rest.AnonymousClientConfig(cfg)
		c.BearerToken = tr.Status.Token
		return c
	}
	run := func(boot *rest.Config, path string) {
		rctx, cancel := context.WithCancel(ctx)
		defer cancel()
		a := &credagent.Agent{
			Bootstrap:      func() (*rest.Config, error) { return boot, nil },
			Namespace:      computev1alpha1.CellNamespace,
			ServiceAccount: "cell-a",
			Lifetime:       10 * time.Minute,
			Path:           path,
			After: func(time.Duration) <-chan time.Time {
				cancel() // one request
				return make(chan time.Time)
			},
		}
		if err := a.Run(rctx); err != nil {
			t.Fatal(err)
		}
	}

	path := filepath.Join(t.TempDir(), "token")
	run(bootstrap("cell-a"), path)
	tok, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	principal := rest.AnonymousClientConfig(cfg)
	principal.BearerToken = string(tok)
	review, err := kubernetes.NewForConfigOrDie(principal).AuthenticationV1().SelfSubjectReviews().Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if u := review.Status.UserInfo.Username; u != "system:serviceaccount:ectobase-cells:cell-a" {
		t.Fatalf("the token authenticates as %q", u)
	}

	other := filepath.Join(t.TempDir(), "token")
	run(bootstrap("cell-b"), other)
	if _, err := os.Stat(other); !os.IsNotExist(err) {
		t.Fatalf("cell-b's agent wrote cell-a's token: %v", err)
	}
	_, err = kubernetes.NewForConfigOrDie(bootstrap("cell-b")).CoreV1().ServiceAccounts(computev1alpha1.CellNamespace).CreateToken(ctx, "cell-a",
		&authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: ptr.To[int64](600)}}, metav1.CreateOptions{})
	if !apierrors.IsForbidden(err) {
		t.Fatalf("cell-b's bootstrap credential requests cell-a's token: %v", err)
	}
}
