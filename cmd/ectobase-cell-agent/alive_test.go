// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/celljoin"
	"github.com/ectobase/ectobase/internal/testenv"
)

// staysAlive expects that the probes say so within 10 seconds, and 3 seconds on, as the
// kubelet asks them, and that what runs does not end.
func staysAlive(t *testing.T, probes string, ended <-chan error) {
	t.Helper()
	kubelet := &http.Client{Timeout: time.Second}
	alive := func() error {
		select {
		case err := <-ended:
			t.Fatalf("it ended: %v", err)
		default:
		}
		resp, err := kubelet.Get("http://" + probes + "/healthz")
		if err != nil {
			return err
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("/healthz: %s", resp.Status)
		}
		return nil
	}
	for end := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		if err := alive(); err == nil {
			break
		} else if time.Now().After(end) {
			t.Fatal(err)
		}
	}
	for range 12 {
		time.Sleep(250 * time.Millisecond)
		if err := alive(); err != nil {
			t.Fatal(err)
		}
	}
}

// silentSecrets are those of a Kubernetes that never answers.
type silentSecrets struct{ celljoin.Secrets }

func (silentSecrets) Get(ctx context.Context, _ string, _ metav1.GetOptions) (*corev1.Secret, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// A cell agent lives while the Kubernetes that it runs in does not answer whether its cell joined.
func TestAliveWithoutKubernetes(t *testing.T) {
	gomega.RegisterTestingT(t)
	probes, ended := testenv.ProbeAddress(), make(chan error, 1)
	go func() {
		_, err := awaitJoin(t.Context(), celljoin.Options{Secrets: silentSecrets{}, Cell: "cell-a"}, probes)
		ended <- err
	}()
	staysAlive(t, probes, ended)
}

// A cell agent lives while its cell's API server is away, and central too.
func TestAliveWithoutTheCell(t *testing.T) {
	for name, listens := range map[string]bool{"never answers": true, "refuses": false} {
		t.Run(name, func(t *testing.T) {
			gomega.RegisterTestingT(t)
			cell, err := net.Listen("tcp", "127.0.0.1:0") // nobody accepts: the kernel takes the connections
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = cell.Close() })
			if !listens {
				_ = cell.Close()
			}
			kc := clientcmdapi.NewConfig()
			kc.Clusters["cell"] = &clientcmdapi.Cluster{Server: "https://" + cell.Addr().String(), InsecureSkipTLSVerify: true}
			kc.Contexts["cell"], kc.CurrentContext = &clientcmdapi.Context{Cluster: "cell"}, "cell"
			kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
			if err := clientcmd.WriteToFile(*kc, kubeconfig); err != nil {
				t.Fatal(err)
			}
			user := computev1alpha1.CellUserName(&computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "u1"}})
			kube := fake.NewClientset(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: celljoin.SecretName}, Data: map[string][]byte{
				celljoin.KeyServer: []byte("https://127.0.0.1:1"), celljoin.KeyCA: testenv.NewCA("central").PEM,
				celljoin.KeyUser: []byte(user), celljoin.KeyToken: []byte("abcdef.0123456789abcdef")}})
			probes := testenv.ProbeAddress()
			c, err := parseFlags([]string{"--cell=cell-a", "--cell-kubeconfig=" + kubeconfig, "--metrics-bind-address=0", "--health-probe-bind-address=" + probes})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			ended := make(chan error, 1)
			go func() { ended <- run(ctx, c, kube, "ns") }()
			staysAlive(t, probes, ended)
			cancel()
			if err := <-ended; err != nil {
				t.Error(err)
			}
		})
	}
}
