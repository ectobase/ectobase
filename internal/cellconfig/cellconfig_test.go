// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellconfig_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconfig"
)

func scheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(runtimev1alpha1.AddToScheme(s))
	return s
}

var spec = runtimev1alpha1.CellConfigurationSpec{
	LostHostQuarantine: metav1.Duration{Duration: 3 * time.Hour}, HostGracePeriod: metav1.Duration{Duration: 2 * time.Minute},
	MaxClockSkew: metav1.Duration{Duration: 2 * time.Second}, ActivationMargin: metav1.Duration{Duration: 10 * time.Second},
}

func TestReader(t *testing.T) {
	ctx := context.Background()
	c := fake.NewClientBuilder().WithScheme(scheme()).Build()
	r := cellconfig.NewReader(c)
	req, _ := http.NewRequest(http.MethodGet, "/readyz", nil)

	if _, err := r.Get(ctx); !errors.Is(err, cellconfig.ErrMissing) {
		t.Fatalf("no configuration: %v, want ErrMissing", err)
	}
	if err := r.Check(req); err == nil {
		t.Fatal("ready without a configuration")
	}

	// Another name is no cell's configuration.
	other := &runtimev1alpha1.CellConfiguration{ObjectMeta: metav1.ObjectMeta{Name: "other"}, Spec: spec}
	if err := c.Create(ctx, other); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Get(ctx); !errors.Is(err, cellconfig.ErrMissing) {
		t.Fatalf("only another name: %v, want ErrMissing", err)
	}

	local := &runtimev1alpha1.CellConfiguration{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellConfigurationName}, Spec: spec}
	if err := c.Create(ctx, local); err != nil {
		t.Fatal(err)
	}
	got, err := r.Get(ctx)
	if err != nil || got != spec {
		t.Fatalf("Get = %+v, %v; want %+v", got, err, spec)
	}
	if err := r.Check(req); err != nil {
		t.Fatalf("not ready with a configuration: %v", err)
	}

	// A configuration the cell admin changes is read anew.
	local.Spec.HostGracePeriod.Duration = 30 * time.Second
	if err := c.Update(ctx, local); err != nil {
		t.Fatal(err)
	}
	if got, _ := r.Get(ctx); got.HostGracePeriod.Duration != 30*time.Second {
		t.Fatalf("a changed configuration reads %v", got.HostGracePeriod)
	}
}

func TestReaderPassesOtherErrorsOn(t *testing.T) {
	boom := errors.New("boom")
	c := fake.NewClientBuilder().WithScheme(scheme()).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return boom
		},
	}).Build()
	if _, err := cellconfig.NewReader(c).Get(context.Background()); !errors.Is(err, boom) || errors.Is(err, cellconfig.ErrMissing) {
		t.Fatalf("Get = %v, want the read's error", err)
	}
}
