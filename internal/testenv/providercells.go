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
	ginkgo "github.com/ectobase/ectobase/internal/harness"
	"github.com/ectobase/ectobase/pkg/providercell"
)

// ProviderCells is what a provider's chart gives it to find its cells: the ConfigMap of
// the cells it knows, and the volume it is mounted as. Every process of the provider
// (Open) has them.
type ProviderCells struct {
	config   providercell.Config
	enforcer string
	central  client.Client
	// volume is held from the read of the ConfigMap to its mount: an older content must not
	// replace the one of Know.
	volume sync.Mutex

	mu    sync.Mutex
	cells map[string]*Cell
}

// NewProviderCells makes those of the provider enforcer, whose ConfigMap is in the
// providers' namespace, for the suite or the spec that calls it. central is an
// administrator's.
func NewProviderCells(ctx context.Context, central client.Client, name, enforcer string) *ProviderCells {
	dir, err := os.MkdirTemp("", "known-cells-")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	key := types.NamespacedName{Namespace: runtimev1alpha1.ProviderNamespace, Name: name + "-known-cells"}
	gomega.Expect(central.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name}})).To(gomega.Succeed())
	p := &ProviderCells{enforcer: enforcer, central: central, cells: map[string]*Cell{}}
	p.config = providercell.Config{CertificateDir: dir, KnownCells: dir, ConfigMap: key, Wrap: p.connect}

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
		_ = os.RemoveAll(dir)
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

// Reach gives the provider its certificate for cell name, whose API is env. The provider
// tries again and again to connect to a cell without one.
func (p *ProviderCells) Reach(name string, env *Cell) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cells[name] = env
}

func (p *ProviderCells) connect(name string, cfg *rest.Config) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if env := p.cells[name]; env != nil {
		id := env.ProviderConfig(p.enforcer)
		cfg.CertFile, cfg.KeyFile, cfg.CertData, cfg.KeyData = "", "", id.CertData, id.KeyData
	}
}

// Open returns the cells for a new process of the provider.
func (p *ProviderCells) Open() *providercell.Cells { return providercell.New(p.config) }

// Via is Open for a process that reaches the cells by a way of its own.
func (p *ProviderCells) Via(way func(cell string, cfg *rest.Config)) *providercell.Cells {
	c := p.config
	c.Wrap = func(cell string, cfg *rest.Config) {
		p.connect(cell, cfg)
		way(cell, cfg)
	}
	return providercell.New(c)
}

// PublishEndpoint writes, as the cell's broker does, where the API of cell name is.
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
