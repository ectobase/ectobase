// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell_test

import (
	"net/http"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// This spec does not see the UID the replica parsed: central serves no
// whoami. It checks that kube-apiserver publishes the header and that a
// replica accepts a request carrying it; the isolation specs prove the UID
// reaches the authorizer (a principal with another UID is denied). The
// probe is no cell principal (a ServiceAccount of ectobase-cells would be
// one, of an unknown cell, and denied).
var _ = Describe("the user UID header", func() {
	It("is published for aggregated servers, and a replica accepts a request carrying it", func(ctx SpecContext) {
		cs := kubernetes.NewForConfigOrDie(centralCfg)
		cm, err := cs.CoreV1().ConfigMaps("kube-system").Get(ctx, "extension-apiserver-authentication", metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(cm.Data["requestheader-uid-headers"]).To(ContainSubstring("X-Remote-Uid"))

		sa, err := cs.CoreV1().ServiceAccounts("default").Create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "uid-probe"}}, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		replica := testenv.CentralReplica()
		status, err := testenv.HTTPStatus(replica.Config("system:serviceaccount:default:uid-probe", string(sa.UID), "system:authenticated"), http.MethodGet, "/apis")
		Expect(err).NotTo(HaveOccurred())
		Expect(status).To(Equal(http.StatusOK))
	})
})
