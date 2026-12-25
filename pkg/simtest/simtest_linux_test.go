// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package simtest_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
	"github.com/ectobase/ectobase/pkg/simtest"
)

func build(t *testing.T) string {
	t.Helper()
	binary := filepath.Join(t.TempDir(), "ectobase-sim")
	if out, err := exec.Command("go", "build", "-o", binary, "github.com/ectobase/ectobase/cmd/ectobase-sim").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	return binary
}

func TestStart(t *testing.T) {
	binary := build(t)
	var env *sim.Env
	t.Run("a cleanup registered after Start has the environment", func(t *testing.T) {
		env = simtest.Start(t, sim.Options{Cells: 1, HostsPerCell: 1, Binary: binary})
		t.Cleanup(func() {
			// One request would be answered by an environment that is
			// just stopping: this needs all of it, for longer.
			if err := runMachine(env.Central().Config()); err != nil {
				t.Error(err)
			}
		})
	})
	if env == nil {
		t.FailNow()
	}
	if err := env.Wait(); err != nil {
		t.Error(err)
	}
	if _, err := os.Stat(env.Dir()); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("%s stays after the test: %v", env.Dir(), err)
	}
}

// runMachine creates a Machine and waits until it runs.
func runMachine(cfg *rest.Config) error {
	scheme := runtime.NewScheme()
	if err := errors.Join(computev1alpha1.AddToScheme(scheme), storagev1alpha1.AddToScheme(scheme)); err != nil {
		return err
	}
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	boot := &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "vm"},
		Spec: storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: sim.VolumeClass}, Size: resource.MustParse("1Gi")}}
	if err := c.Create(ctx, boot); err != nil {
		return err
	}
	m := &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "vm"}, Spec: computev1alpha1.MachineSpec{
		Power:           computev1alpha1.PowerOn,
		MachineClassRef: computev1alpha1.LocalObjectReference{Name: sim.MachineClass},
		Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: sim.NetworkClass}}},
		Volumes:         []computev1alpha1.MachineVolume{{Name: "boot", VolumeRef: &computev1alpha1.LocalObjectReference{Name: boot.Name}}},
	}}
	if err := c.Create(ctx, m); err != nil {
		return err
	}
	for m.Status.State != computev1alpha1.MachineStateRunning {
		time.Sleep(50 * time.Millisecond)
		if err := c.Get(ctx, client.ObjectKeyFromObject(m), m); err != nil {
			return fmt.Errorf("the Machine does not run (%q): %w", m.Status.State, err)
		}
	}
	return nil
}
