// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell_test

import (
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/metadata"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("a deleted namespace on central", func() {
	// Nothing deletes namespaces in this suite. This is what the namespace
	// controller of kube-controller-manager calls, with its client, which
	// prefers protobuf: one error, and the namespace stays Terminating.
	It("can be emptied of every kind of ours", func(ctx SpecContext) {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "gone-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) { Expect(central.Delete(ctx, ns)).To(Succeed()) })

		lists, err := discovery.NewDiscoveryClientForConfigOrDie(centralCfg).ServerPreferredNamespacedResources()
		Expect(err).NotTo(HaveOccurred())
		content := metadata.NewForConfigOrDie(centralCfg)
		kinds := 0
		for _, list := range lists {
			gv, err := schema.ParseGroupVersion(list.GroupVersion)
			Expect(err).NotTo(HaveOccurred())
			if !strings.HasSuffix(gv.Group, "ectobase.dev") {
				continue
			}
			for _, r := range list.APIResources {
				if strings.Contains(r.Name, "/") || !slices.Contains(r.Verbs, "deletecollection") {
					continue
				}
				kinds++
				of := content.Resource(gv.WithResource(r.Name)).Namespace(ns.Name)
				Expect(of.DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{})).To(Succeed(), r.Name)
				_, err := of.List(ctx, metav1.ListOptions{})
				Expect(err).NotTo(HaveOccurred(), r.Name)
			}
		}
		Expect(kinds).To(BeNumerically(">=", 5), "Machines, Volumes, instances, grants, Fences")
	})
})
