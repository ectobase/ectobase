// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"net/http"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("a cell-apiserver", func() {
	It("answers anonymous probes on the health paths only, and GET only", func() {
		anon := cell.AnonymousConfig()
		for _, p := range []string{"/livez", "/readyz", "/healthz"} {
			Expect(testenv.HTTPStatus(anon, http.MethodGet, p)).To(Equal(http.StatusOK), p)
			Expect(testenv.HTTPStatus(anon, http.MethodPost, p)).To(Equal(http.StatusForbidden), "POST "+p)
		}
		for _, p := range []string{"/apis", "/readyz/etcd", "/apis/runtime.ectobase.dev/v1alpha1/hosts", "/version"} {
			Expect(testenv.HTTPStatus(anon, http.MethodGet, p)).To(Equal(http.StatusUnauthorized), p)
		}
		Expect(testenv.HTTPStatus(anon, http.MethodGet, "/readyz?verbose")).To(Equal(http.StatusOK), "the query is no part of the path")
		Expect(testenv.HTTPStatus(anon, http.MethodHead, "/readyz")).To(Equal(http.StatusForbidden), "HEAD is no GET")
		for _, p := range []string{"/readyz/", "/livez/", "/healthz/"} {
			Expect(testenv.HTTPStatus(anon, http.MethodGet, p)).To(Equal(http.StatusUnauthorized), p)
		}
	})

	It("rejects a certificate of another cell's CA", func() {
		foreign := testenv.NewCA("cell-b")
		crt, key := foreign.ClientCert("cell-admin", "ectobase:cell-admins")
		cfg := cell.AnonymousConfig()
		cfg.CertData, cfg.KeyData = crt, key
		Expect(testenv.HTTPStatus(cfg, http.MethodGet, "/apis")).To(Equal(http.StatusUnauthorized))
	})

	It("serves the runtime group with its CellIdentity, CellConfiguration and Fences, and Leases, and nothing of the core API", func() {
		dc := discovery.NewDiscoveryClientForConfigOrDie(cell.AdminConfig())
		rt, err := dc.ServerResourcesForGroupVersion(runtimev1alpha1.SchemeGroupVersion.String())
		Expect(err).NotTo(HaveOccurred())
		var names []string
		for _, r := range rt.APIResources {
			names = append(names, r.Name)
		}
		Expect(names).To(ContainElements("machineinstances", "networkattachments", "volumeattachments", "hosts", "cellidentities", "cellconfigurations", "hostallocations", "hostproviderstatuses", "fences"))
		co, err := dc.ServerResourcesForGroupVersion(coordinationv1.SchemeGroupVersion.String())
		Expect(err).NotTo(HaveOccurred())
		Expect(co.APIResources).To(ContainElement(HaveField("Name", "leases")))
		// client-go turns a 404 on core v1 into an empty list, so the raw
		// request is checked as well.
		core, err := dc.ServerResourcesForGroupVersion("v1")
		Expect(err).NotTo(HaveOccurred())
		Expect(core.APIResources).To(BeEmpty(), "no Namespaces or Events")
		Expect(testenv.HTTPStatus(cell.AdminConfig(), http.MethodGet, "/api/v1")).To(Equal(http.StatusNotFound))
		for _, g := range []string{"compute.ectobase.dev/v1alpha1", "storage.ectobase.dev/v1alpha1", "networking.ectobase.dev/v1alpha1"} {
			_, err = dc.ServerResourcesForGroupVersion(g)
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%s is central only: got %v", g, err)
		}
	})

	It("takes a namespace as a string: no Namespace object, no NamespaceLifecycle", func(ctx SpecContext) {
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: "ecto-never-created", Name: "web.e1"},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web"}, Epoch: 1,
				Role: runtimev1alpha1.RoleReservation, Reservation: &runtimev1alpha1.InstanceReservation{}, Class: runtimev1alpha1.InstanceClass{Name: "small"}},
		}
		Expect(admin.Create(ctx, inst)).To(Succeed())
		Expect(admin.Delete(ctx, inst)).To(Succeed())
	})

	It("lets cell controllers at runtime objects and Leases, and nobody else", func(ctx SpecContext) {
		broker, err := client.New(cell.BrokerConfig(), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		Expect(broker.List(ctx, &runtimev1alpha1.MachineInstanceList{})).To(Succeed())
		Expect(broker.List(ctx, &coordinationv1.LeaseList{}, client.InNamespace("ectobase-election"))).To(Succeed())

		nobody, err := client.New(cell.Config("nobody", "nowhere"), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsForbidden(nobody.List(ctx, &runtimev1alpha1.HostList{}))).To(BeTrue())
	})
})

var _ = Describe("a cell-apiserver's identities", func() {
	DescribeTable("rejects a cell certificate that claims the loopback identity",
		func(cn, o string) {
			Expect(testenv.HTTPStatus(cell.Config(cn, o), http.MethodGet, "/apis")).To(Equal(http.StatusUnauthorized))
		},
		Entry("O=system:masters", "op", "system:masters"),
		Entry("CN=system:apiserver", "system:apiserver", "ectobase:cell-admins"),
	)

	DescribeTable("rejects controller certificates that mix or misname identities (cell-controllers spec §5.2)",
		func(cn string, o ...string) {
			Expect(testenv.HTTPStatus(cell.Config(cn, o...), http.MethodGet, "/apis")).To(Equal(http.StatusUnauthorized))
		},
		Entry("two controller groups", "ectobase:cell-broker", "ectobase:cell-broker", "ectobase:cell-scheduler"),
		Entry("a controller and the admin group", "ectobase:cell-broker", "ectobase:cell-broker", "ectobase:cell-admins"),
		Entry("the retired group", "ectobase:broker", "ectobase:cell-controllers"),
		Entry("a CN other than its controller group", "ectobase:cell-scheduler", "ectobase:cell-controller-manager"),
		Entry("a controller CN in the admin group alone", "ectobase:cell-broker", "ectobase:cell-admins"),
	)

	It("authenticates the three controller identities", func() {
		for _, cfg := range []*rest.Config{cell.BrokerConfig(), cell.SchedulerConfig(), cell.ControllerManagerConfig()} {
			Expect(testenv.HTTPStatus(cfg, http.MethodGet, "/apis")).To(Equal(http.StatusOK))
		}
	})

	It("gives a hypervisor discovery, its own Host and Lease paths, and 403 elsewhere", func(ctx SpecContext) {
		const authorized = -1 // 200 or 404: let through
		cfg := cell.Config("system:hypervisor:a", "ectobase:hypervisors")
		Expect(testenv.HTTPStatus(cfg, http.MethodGet, "/apis")).To(Equal(http.StatusOK))
		for p, code := range map[string]int{
			"/apis/runtime.ectobase.dev/v1alpha1/hosts/a":                               authorized,           // there may be one: other specs bind to host a
			"/apis/coordination.k8s.io/v1/namespaces/ectobase-system/leases/a":          authorized,           // the fixtures that bind to host a renew its Lease
			"/apis/runtime.ectobase.dev/v1alpha1/hosts":                                 http.StatusForbidden, // unselected
			"/apis/runtime.ectobase.dev/v1alpha1/hosts/b":                               http.StatusForbidden,
			"/apis/coordination.k8s.io/v1/namespaces/ectobase-election/leases/x":        http.StatusForbidden,
			"/apis/coordination.k8s.io/v1/namespaces/ectobase-system/leases/b":          http.StatusForbidden,
			"/apis/runtime.ectobase.dev/v1alpha1/namespaces/n/machineinstances?limit=1": http.StatusForbidden,
		} {
			if code == authorized {
				Expect(testenv.HTTPStatus(cfg, http.MethodGet, p)).To(BeElementOf(http.StatusOK, http.StatusNotFound), p)
				continue
			}
			Expect(testenv.HTTPStatus(cfg, http.MethodGet, p)).To(Equal(code), p)
		}
		host, err := client.New(cfg, client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsForbidden(host.List(ctx, &runtimev1alpha1.HostList{}))).To(BeTrue(), "hosts")
		Expect(apierrors.IsForbidden(host.List(ctx, &coordinationv1.LeaseList{}, client.InNamespace(runtimev1alpha1.DefaultHostLeaseNamespace)))).To(BeTrue(), "leases")
		Expect(host.List(ctx, &runtimev1alpha1.HostList{}, client.MatchingFields{"metadata.name": "a"})).To(Succeed(), "hosts by own name")
	})

	It("denies impersonation, to admins too (§4.3)", func(ctx SpecContext) {
		for _, imp := range []rest.ImpersonationConfig{
			{UserName: "op", Groups: []string{"system:masters"}},
			{UserName: "system:apiserver"},
			{UserName: "ectobase:cell-broker", Groups: []string{"ectobase:cell-broker"}},
		} {
			cfg := cell.AdminConfig()
			cfg.Impersonate = imp
			c, err := client.New(cfg, client.Options{Scheme: testenv.CellScheme()})
			Expect(err).NotTo(HaveOccurred())
			Expect(apierrors.IsForbidden(c.List(ctx, &runtimev1alpha1.HostList{}))).To(BeTrue(), "impersonating %+v", imp)
		}
	})
})

var _ = Describe("a cell-apiserver's client CA", func() {
	It("is reloaded from --client-ca-file without a restart", func() {
		next := testenv.NewCA("cell-ca-next")
		crt, key := next.ClientCert("cell-admin", "ectobase:cell-admins")
		cfg := cell.AnonymousConfig()
		cfg.CertData, cfg.KeyData = crt, key
		Expect(testenv.HTTPStatus(cfg, http.MethodGet, "/apis")).To(Equal(http.StatusUnauthorized))

		cell.WriteClientCA(append(append([]byte{}, cell.CA.PEM...), next.PEM...))
		DeferCleanup(func() {
			cell.WriteClientCA(cell.CA.PEM)
			Eventually(func() (int, error) { return testenv.HTTPStatus(cfg, http.MethodGet, "/apis") }).
				WithTimeout(time.Minute).Should(Equal(http.StatusUnauthorized))
		})
		Eventually(func() (int, error) { return testenv.HTTPStatus(cfg, http.MethodGet, "/apis") }).
			WithTimeout(time.Minute).Should(Equal(http.StatusOK))
		Expect(testenv.HTTPStatus(cell.AdminConfig(), http.MethodGet, "/apis")).To(Equal(http.StatusOK), "the old CA still verifies")
	})
})
