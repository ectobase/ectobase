// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"k8s.io/client-go/transport"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// taken is how long a cell-apiserver may take to use a changed file. It watches
// its files, and looks at them every minute should it miss a change.
const taken = 90 * time.Second

// connection is one TLS connection to a cell-apiserver, for one request after
// the other: it never opens another.
type connection struct {
	conn *tls.Conn
	in   *bufio.Reader
	host string
}

// open connects to c with the certificate crt, trusting the CAs in roots.
func open(c *testenv.Cell, roots, crt, key []byte) (*connection, error) {
	pool := x509.NewCertPool()
	Expect(pool.AppendCertsFromPEM(roots)).To(BeTrue())
	pair, err := tls.X509KeyPair(crt, key)
	Expect(err).NotTo(HaveOccurred())
	addr := strings.TrimPrefix(c.Host, "https://")
	conn, err := tls.Dial("tcp", addr, &tls.Config{RootCAs: pool, Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12})
	if err != nil {
		return nil, err
	}
	DeferCleanup(func() { _ = conn.Close() })
	return &connection{conn: conn, in: bufio.NewReader(conn), host: c.Host}, nil
}

// get is the status of one GET of path.
func (c *connection) get(path string) (int, error) {
	req, err := http.NewRequest(http.MethodGet, c.host+path, nil)
	if err != nil {
		return 0, err
	}
	if err := c.conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return 0, err
	}
	if err := req.Write(c.conn); err != nil {
		return 0, err
	}
	resp, err := http.ReadResponse(c.in, req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	_, err = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, err
}

// serving is the certificate the server showed on c.
func (c *connection) serving() []byte { return c.conn.ConnectionState().PeerCertificates[0].Raw }

var _ = Describe("a cell-apiserver whose certificates are renewed while it runs", Ordered, func() {
	var (
		c        *testenv.Cell
		crt, key []byte // the admin's
		hosts    = "/apis/runtime.ectobase.dev/v1alpha1/hosts"
		mustOpen = func(roots []byte) *connection {
			GinkgoHelper()
			conn, err := open(c, roots, crt, key)
			Expect(err).NotTo(HaveOccurred())
			return conn
		}
		newServing = func(ca *testenv.CA) []byte {
			GinkgoHelper()
			crt, key := ca.ServingCert()
			c.WriteServingCert(crt, key)
			pair, err := tls.X509KeyPair(crt, key)
			Expect(err).NotTo(HaveOccurred())
			return pair.Certificate[0]
		}
	)

	BeforeAll(func() {
		c = testenv.StartCell()
		crt, key = c.CA.ClientCert("cell-admin", "ectobase:cell-admins")
	})

	It("shows a new serving certificate to new connections, and open ones go on", func(ctx SpecContext) {
		before := mustOpen(c.CA.PEM)
		Expect(before.get(hosts)).To(Equal(http.StatusOK))
		cl, err := client.NewWithWatch(c.AdminConfig(), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		w, err := cl.Watch(ctx, &runtimev1alpha1.MachineInstanceList{})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(w.Stop)

		// Twice: the server watches the files that the first change brought, too.
		for _, name := range []string{"renewed-once", "renewed-twice"} {
			start, next := time.Now(), newServing(c.CA)
			Expect(before.serving()).NotTo(Equal(next))
			Eventually(func() ([]byte, error) {
				after, err := open(c, c.CA.PEM, crt, key)
				if err != nil {
					return nil, err
				}
				return after.serving(), nil
			}).WithTimeout(taken).Should(Equal(next))
			GinkgoWriter.Printf("the new serving certificate was shown after %v\n", time.Since(start))

			Expect(before.get(hosts)).To(Equal(http.StatusOK), "the connection from before")
			Expect(cl.Create(ctx, &runtimev1alpha1.MachineInstance{
				ObjectMeta: metav1.ObjectMeta{Namespace: "ecto-renewal", Name: name + ".e1"},
				Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: name}, Epoch: 1,
					Role: runtimev1alpha1.RoleReservation, Reservation: &runtimev1alpha1.InstanceReservation{}, Class: runtimev1alpha1.InstanceClass{Name: "small"}},
			})).To(Succeed())
			var e watch.Event
			Eventually(w.ResultChan()).Should(Receive(&e), "the watch from before")
			Expect(e.Type).To(Equal(watch.Added))
			Expect(e.Object).To(HaveField("Name", name+".e1"))
		}
	})

	It("keeps the certificate it has while the new one and its key do not match", func() {
		before := mustOpen(c.CA.PEM).serving()
		crt, _ := c.CA.ServingCert()
		_, key := c.CA.ServingCert()
		c.WriteServingCert(crt, key)
		Consistently(func() []byte { return mustOpen(c.CA.PEM).serving() }).WithTimeout(3 * time.Second).Should(Equal(before))
		next := newServing(c.CA)
		Eventually(func() []byte { return mustOpen(c.CA.PEM).serving() }).WithTimeout(taken).Should(Equal(next))
	})

	It("gets the new certificate of a client that has it in files", func(ctx SpecContext) {
		// Read once by each transport, when it is made.
		every := transport.CertCallbackRefreshDuration
		transport.CertCallbackRefreshDuration = time.Second
		DeferCleanup(func() { transport.CertCallbackRefreshDuration = every })

		// Another user's certificate, so that it shows which one the server got.
		dir := GinkgoT().TempDir()
		crt, key := c.CA.ClientCert("nobody", "nowhere")
		testenv.WriteSecret(dir, map[string][]byte{"tls.crt": crt, "tls.key": key, "ca.crt": c.CA.PEM})
		cl, err := client.New(kubeconfig(c, dir), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		list := func(ctx context.Context) error { return cl.List(ctx, &runtimev1alpha1.HostList{}) }
		Expect(apierrors.IsForbidden(list(ctx))).To(BeTrue())

		crt, key = c.CA.ClientCert("cell-admin", "ectobase:cell-admins")
		testenv.WriteSecret(dir, map[string][]byte{"tls.crt": crt, "tls.key": key})
		// The same client, whose connection was open and in use.
		Eventually(list).WithContext(ctx).WithTimeout(30 * time.Second).Should(Succeed())
	})

	It("goes on when its CA is renewed with the key it had", func() {
		old, renewed := c.CA, c.CA.Renewed()
		Expect(renewed.PEM).NotTo(Equal(old.PEM))
		newCrt, newKey := renewed.ClientCert("cell-admin", "ectobase:cell-admins")
		stranger, strangerKey := testenv.NewCA("cell-ca").ClientCert("cell-admin", "ectobase:cell-admins")

		check := func(when string) {
			GinkgoHelper()
			for roots, pem := range map[string][]byte{"the old CA": old.PEM, "the renewed CA": renewed.PEM} {
				for of, pair := range map[string][2][]byte{"the old CA": {crt, key}, "the renewed CA": {newCrt, newKey}} {
					conn, err := open(c, pem, pair[0], pair[1])
					Expect(err).NotTo(HaveOccurred(), "%s: a client that trusts %s", when, roots)
					Expect(conn.get(hosts)).To(Equal(http.StatusOK), "%s: a client's certificate of %s", when, of)
				}
			}
			conn, err := open(c, old.PEM, stranger, strangerKey)
			Expect(err).NotTo(HaveOccurred())
			Expect(conn.get(hosts)).To(Equal(http.StatusUnauthorized), "%s: a CA of the same name with another key", when)
		}
		check("the server has the old CA")

		// Without the old one. Nothing shows whether the server has the renewed CA, as
		// it takes the same clients: the CA that comes with it does.
		mark := testenv.NewCA("mark")
		markCrt, markKey := mark.ClientCert("cell-admin", "ectobase:cell-admins")
		c.WriteClientCA(slices.Concat(renewed.PEM, mark.PEM))
		Eventually(func() (int, error) {
			conn, err := open(c, old.PEM, markCrt, markKey)
			if err != nil {
				return 0, err
			}
			return conn.get(hosts)
		}).WithTimeout(taken).Should(Equal(http.StatusOK))
		next := newServing(renewed)
		Eventually(func() []byte { return mustOpen(old.PEM).serving() }).WithTimeout(taken).Should(Equal(next))
		check("the server has the renewed CA")
		c.CA = renewed
	})

	It("goes over to a CA with another key while both are trusted", func() {
		old, next := c.CA, testenv.NewCA("cell-ca-next")
		both := slices.Concat(old.PEM, next.PEM)
		newCrt, newKey := next.ClientCert("cell-admin", "ectobase:cell-admins")
		before := mustOpen(old.PEM)
		Expect(before.get(hosts)).To(Equal(http.StatusOK))
		// On a new connection each time: one that is open keeps its certificate.
		status := func(roots, crt, key []byte) func() (int, error) {
			return func() (int, error) {
				conn, err := open(c, roots, crt, key)
				if err != nil {
					return 0, err
				}
				return conn.get(hosts)
			}
		}
		Expect(status(old.PEM, newCrt, newKey)()).To(Equal(http.StatusUnauthorized))

		c.WriteClientCA(both)
		Eventually(status(old.PEM, newCrt, newKey)).WithTimeout(taken).Should(Equal(http.StatusOK))
		Expect(before.get(hosts)).To(Equal(http.StatusOK), "the connection from before")

		serving := newServing(next)
		Eventually(func() []byte { return mustOpen(both).serving() }).WithTimeout(taken).Should(Equal(serving))
		Expect(status(both, crt, key)()).To(Equal(http.StatusOK), "a client's certificate of the old CA")

		c.WriteClientCA(next.PEM)
		Eventually(status(next.PEM, crt, key)).WithTimeout(taken).Should(Equal(http.StatusUnauthorized))
		Expect(before.get(hosts)).To(Equal(http.StatusUnauthorized), "every request is verified, on an open connection too")
		Expect(status(next.PEM, newCrt, newKey)()).To(Equal(http.StatusOK))
	})
})

// kubeconfig is the config of a client of c whose kubeconfig names the files of
// the mounted Secret dir, as our charts do.
func kubeconfig(c *testenv.Cell, dir string) *rest.Config {
	GinkgoHelper()
	file := filepath.Join(GinkgoT().TempDir(), "kubeconfig")
	Expect(clientcmd.WriteToFile(clientcmdapi.Config{
		Clusters:       map[string]*clientcmdapi.Cluster{"cell": {Server: c.Host, CertificateAuthority: filepath.Join(dir, "ca.crt")}},
		AuthInfos:      map[string]*clientcmdapi.AuthInfo{"client": {ClientCertificate: filepath.Join(dir, "tls.crt"), ClientKey: filepath.Join(dir, "tls.key")}},
		Contexts:       map[string]*clientcmdapi.Context{"cell": {Cluster: "cell", AuthInfo: "client"}},
		CurrentContext: "cell",
	}, file)).To(Succeed())
	cfg, err := clientcmd.BuildConfigFromFlags("", file)
	Expect(err).NotTo(HaveOccurred())
	return cfg
}
