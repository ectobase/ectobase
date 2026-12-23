// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"os"
	"path/filepath"

	"github.com/onsi/gomega"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	ginkgo "github.com/ectobase/ectobase/internal/harness"
)

// WriteKubeconfig writes cfg (a server, its CA and a client certificate) as
// a kubeconfig file for a process a spec runs, and returns its path; the
// file is removed after the spec.
func WriteKubeconfig(cfg *rest.Config) string {
	dir, err := os.MkdirTemp("", "ectobase-kubeconfig-")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(os.RemoveAll, dir)
	kc := clientcmdapi.NewConfig()
	kc.Clusters["cell"] = &clientcmdapi.Cluster{Server: cfg.Host, CertificateAuthorityData: cfg.CAData}
	kc.AuthInfos["user"] = &clientcmdapi.AuthInfo{ClientCertificateData: cfg.CertData, ClientKeyData: cfg.KeyData}
	kc.Contexts["cell"] = &clientcmdapi.Context{Cluster: "cell", AuthInfo: "user"}
	kc.CurrentContext = "cell"
	path := filepath.Join(dir, "kubeconfig")
	gomega.Expect(clientcmd.WriteToFile(*kc, path)).To(gomega.Succeed())
	return path
}
