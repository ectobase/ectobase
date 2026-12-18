// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"net/http"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("the Host authorizer on a cell", func() {
	It("refuses a host's list of grant copies without a selector, or with an insufficient one (§8.2)", func(ctx SpecContext) {
		c := hostClient("a")
		for _, sel := range []string{"", "runtime.ectobase.dev/host in (a, b)", "runtime.ectobase.dev/host!=b", "runtime.ectobase.dev/host=b", "runtime.ectobase.dev/host"} {
			_, err := c.RuntimeV1alpha1().NetworkAttachments("").List(ctx, metav1.ListOptions{LabelSelector: sel})
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "selector %q: %v", sel, err)
			_, err = c.RuntimeV1alpha1().VolumeAttachments("").List(ctx, metav1.ListOptions{LabelSelector: sel})
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "volume grants, selector %q: %v", sel, err)
		}
		_, err := c.RuntimeV1alpha1().NetworkAttachments("").List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
	})

	It("rejects a certificate with the hypervisor and the controller groups (§8.2)", func() {
		code, err := testenv.HTTPStatus(cell.Config("system:hypervisor:a", "ectobase:hypervisors", "ectobase:cell-controllers"), http.MethodGet, "/apis")
		Expect(err).NotTo(HaveOccurred())
		Expect(code).To(Equal(http.StatusUnauthorized))
	})

	It("rejects a hypervisor CN without the group, the group without the CN, and an invalid host name", func() {
		for _, cfg := range []*rest.Config{
			cell.Config("system:hypervisor:a", "ectobase:cell-admins"),
			cell.Config("a", "ectobase:hypervisors"),
			cell.Config("system:hypervisor:Not.A.Label", "ectobase:hypervisors"),
		} {
			code, err := testenv.HTTPStatus(cfg, http.MethodGet, "/apis")
			Expect(err).NotTo(HaveOccurred())
			Expect(code).To(Equal(http.StatusUnauthorized))
		}
	})
})
