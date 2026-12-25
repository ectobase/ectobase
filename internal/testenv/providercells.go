// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	ginkgo "github.com/ectobase/ectobase/internal/harness"
	"github.com/ectobase/ectobase/pkg/providercell"
)

// ProviderCells is what a provider's chart gives it to find its cells: its certificate for
// all of them, the ConfigMap of the cells it knows, and the volume that is mounted as. Every
// process of the provider (Open) has them.
type ProviderCells struct {
	config  providercell.Config
	central client.Client
	// volume is held from the read of the ConfigMap to its mount: an older content must not
	// replace the one of Know.
	volume sync.Mutex
}

// NewProviderCells makes those of the provider enforcer, whose ConfigMap is in the
// providers' namespace, for the suite or the spec that calls it. central is an
// administrator's.
func NewProviderCells(ctx context.Context, central client.Client, name, enforcer string) *ProviderCells {
	dir, err := os.MkdirTemp("", "provider-cells-")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(func() { _ = os.RemoveAll(dir) })
	return ProviderCellsIn(ctx, central, name, enforcer, dir)
}

// ProviderCellsIn is NewProviderCells with the certificate and the volume in dir, an empty
// directory of the caller's, as certificate and known.
func ProviderCellsIn(ctx context.Context, central client.Client, name, enforcer, dir string) *ProviderCells {
	certificate, known := filepath.Join(dir, "certificate"), filepath.Join(dir, "known")
	crt, private := ProviderCA().ClientCert(policy.ProviderPrefix+enforcer, policy.GroupCellProviders)
	WriteSecret(certificate, map[string][]byte{"tls.crt": crt, "tls.key": private})
	gomega.Expect(os.Mkdir(known, 0o700)).To(gomega.Succeed())
	key := types.NamespacedName{Namespace: runtimev1alpha1.ProviderNamespace, Name: name + "-known-cells"}
	gomega.Expect(central.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name}})).To(gomega.Succeed())
	p := &ProviderCells{central: central, config: providercell.Config{CertificateDir: certificate, KnownCells: known, ConfigMap: key}}

	// The kubelet: it brings the volume up to date while Kubernetes answers.
	run, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for run.Err() == nil {
			p.volume.Lock()
			cm := &corev1.ConfigMap{}
			if err := central.Get(run, key, cm); err == nil {
				p.mount(cm.Data[providercell.KnownCellsKey])
			}
			p.volume.Unlock()
			select {
			case <-run.Done():
			case <-time.After(200 * time.Millisecond):
			}
		}
	}()
	ginkgo.DeferCleanup(func() {
		cancel()
		<-done
	})
	return p
}

// mount writes content in one step, as the kubelet does.
func (p *ProviderCells) mount(content string) {
	path := filepath.Join(p.config.KnownCells, providercell.KnownCellsKey)
	if old, err := os.ReadFile(path); err == nil && string(old) == content {
		return
	}
	if err := os.WriteFile(path+".new", []byte(content), 0o600); err == nil {
		_ = os.Rename(path+".new", path)
	}
}

// Know has the provider know cells before central answers it.
func (p *ProviderCells) Know(ctx context.Context, cells ...providercell.Cell) {
	p.volume.Lock()
	defer p.volume.Unlock()
	content, err := providercell.Encode(cells)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(p.central.Update(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: p.config.ConfigMap.Namespace, Name: p.config.ConfigMap.Name},
		Data: map[string]string{providercell.KnownCellsKey: content}})).To(gomega.Succeed())
	p.mount(content)
}

// Open returns the cells for a new process of the provider.
func (p *ProviderCells) Open() *providercell.Cells { return providercell.New(p.config) }

// Via is Open for a process that reaches the cells by a way of its own.
func (p *ProviderCells) Via(way func(cell string, cfg *rest.Config)) *providercell.Cells {
	c := p.config
	c.Wrap = way
	return providercell.New(c)
}

// PublishEndpoint writes, as the cell's broker does, where the API of cell name is, for a
// suite without one.
func PublishEndpoint(ctx context.Context, central client.Client, name, server string, ca []byte) {
	gomega.Eventually(func() error {
		cc := &computev1alpha1.ComputeCell{}
		if err := central.Get(ctx, client.ObjectKey{Name: name}, cc); err != nil {
			return err
		}
		cc.Status.Endpoint = &computev1alpha1.CellEndpoint{Server: server, CABundle: ca}
		return central.Status().Update(ctx, cc)
	}).WithContext(ctx).Should(gomega.Succeed())
}
