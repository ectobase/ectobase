// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package alive_test

import (
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"

	"github.com/ectobase/ectobase/pkg/manageroptions"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("the kinds that the controllers have built in", func() {
	It("are those that central and a cell serve", func() {
		known, seen := manageroptions.Static(manageroptions.Core()...), map[schema.GroupVersionKind]bool{}
		for name, cfg := range map[string]*rest.Config{"central": central.Config, "a cell": cell.AdminConfig()} {
			_, served, err := discovery.NewDiscoveryClientForConfigOrDie(cfg).ServerGroupsAndResources()
			Expect(err).NotTo(HaveOccurred(), name)
			for _, l := range served {
				gv, err := schema.ParseGroupVersion(l.GroupVersion)
				Expect(err).NotTo(HaveOccurred())
				for _, r := range l.APIResources {
					if strings.Contains(r.Name, "/") {
						continue
					}
					kind := gv.WithKind(r.Kind)
					m, err := known.RESTMapping(kind.GroupKind(), kind.Version)
					if meta.IsNoMatchError(err) && !strings.HasSuffix(gv.Group, ".ectobase.dev") {
						continue // a kind of Kubernetes that the controllers ask for later, if at all
					}
					Expect(err).NotTo(HaveOccurred(), "%s serves %s", name, kind)
					Expect(m.Resource).To(Equal(gv.WithResource(r.Name)), "%s: %s", name, kind)
					Expect(m.Scope.Name() == meta.RESTScopeNameNamespace).To(Equal(r.Namespaced), "%s: whether %s has a namespace", name, kind)
					seen[kind] = true
				}
			}
		}
		for _, k := range manageroptions.Core() {
			for _, kind := range append(k.Namespaced, k.Cluster...) {
				Expect(seen).To(HaveKey(k.WithKind(kind)), "nobody serves it")
			}
		}
	})
})
