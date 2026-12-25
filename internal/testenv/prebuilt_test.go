// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	apiregistrationv1 "k8s.io/kube-aggregator/pkg/apis/apiregistration/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	ginkgo "github.com/ectobase/ectobase/internal/harness"
)

// stopLimit is what a stop of central may take. kube-apiserver gives its watches 2 s. Then
// the ectobase-apiserver waits for its connections, and Go's server counts one on which no
// request came yet as busy for up to 6 s: with such a connection a stop took 7.3 to 8.0 s,
// and without one 2.1 s. The rest is for the two processes to end. A watch that nobody ended
// would take a minute.
const stopLimit = 2*time.Second + 6*time.Second + 2*time.Second

// TestCentral: a central stops at once, though clients watch it, and after a
// restart it has what it had, for the same client.
func TestCentral(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "ectobase-apiserver")
	if out, err := exec.Command("go", "build", "-o", binary, "github.com/ectobase/ectobase/cmd/ectobase-apiserver").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	UseAPIServer(binary)
	defer UseAPIServer("")
	program := ginkgo.Install(t.Output(), func(err error) { t.Error(err) })
	defer func() {
		if err := program.Cleanup(); err != nil {
			t.Error(err)
		}
	}()
	do := func(f func()) {
		t.Helper()
		if err := program.Do(f); err != nil {
			t.Fatal(err)
		}
	}
	scheme := runtime.NewScheme()
	do(func() {
		for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, apiregistrationv1.AddToScheme, computev1alpha1.AddToScheme,
			networkingv1alpha1.AddToScheme, runtimev1alpha1.AddToScheme, storagev1alpha1.AddToScheme} {
			gomega.Expect(add(scheme)).To(gomega.Succeed())
		}
	})
	var c *Central
	do(func() { c = StartCentral(scheme) })
	ctx := t.Context()
	class := &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: "kept"},
		Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}}}
	do(func() { gomega.Expect(c.Client.Create(ctx, class)).To(gomega.Succeed()) })

	w, err := client.NewWithWatch(c.Config, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	watch := func() {
		t.Helper()
		for _, l := range []client.ObjectList{&corev1.NamespaceList{}, &computev1alpha1.MachineClassList{}} {
			events, err := w.Watch(ctx, l)
			if err != nil {
				t.Fatal(err)
			}
			<-events.ResultChan()
			t.Cleanup(events.Stop)
		}
	}
	watch()
	for range 2 {
		start := time.Now()
		do(c.Stop)
		if took := time.Since(start); took > stopLimit {
			t.Errorf("the stop took %s", took)
		}
		if err := c.Client.Get(context.Background(), client.ObjectKeyFromObject(class), &computev1alpha1.MachineClass{}); err == nil {
			t.Error("a stopped central answers")
		}
		do(c.Restart)
		got := &computev1alpha1.MachineClass{}
		if err := c.Client.Get(ctx, client.ObjectKeyFromObject(class), got); err != nil {
			t.Error(err)
		} else if got.UID != class.UID {
			t.Error("it lost what it stored")
		}
	}

	// The restarts ended the first watches.
	watch()
	start := time.Now()
	if err := program.Cleanup(); err != nil {
		t.Error(err)
	}
	if took := time.Since(start); took > stopLimit {
		t.Errorf("the cleanup took %s", took)
	}
}
