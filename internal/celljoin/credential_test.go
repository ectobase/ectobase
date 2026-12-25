// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celljoin_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/celljoin"
	"github.com/ectobase/ectobase/internal/testenv"
)

var _ = Describe("The cell's certificate for central", func() {
	var (
		cell *computev1alpha1.ComputeCell
		// The namespace of the cell's broker: central's kube-apiserver is the
		// Kubernetes that the cell runs in, too.
		namespace string
	)
	BeforeEach(func(ctx context.Context) {
		name := "c" + strings.ToLower(rand.Text()[:8])
		cell = testenv.CreateCell(ctx, central.Client, name, nil)
		namespace = "runs-" + name
		Expect(central.Client.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}})).To(Succeed())
	})
	// apply joins the cell as an operator does: cell-join.sh | kubectl apply.
	apply := func(ctx context.Context) *corev1.Secret {
		GinkgoHelper()
		s := join(ctx, cell.Name, "--namespace", namespace)
		in, err := yaml.Marshal(s)
		Expect(err).NotTo(HaveOccurred())
		cmd := exec.CommandContext(ctx, filepath.Join(os.Getenv("KUBEBUILDER_ASSETS"), "kubectl"), "--kubeconfig", kubeconfig, "apply", "-f", "-")
		cmd.Stdin, cmd.Stdout, cmd.Stderr = bytes.NewReader(in), GinkgoWriter, GinkgoWriter
		Expect(cmd.Run()).To(Succeed())
		return s
	}
	load := func(ctx context.Context) (*celljoin.Credential, error) {
		return celljoin.Load(ctx, celljoin.Options{Secrets: admin.CoreV1().Secrets(namespace), Cell: cell.Name, Interval: time.Second})
	}
	// run runs c until stop, which returns what ended it.
	run := func(c *celljoin.Credential) (stop func() error) {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- c.Start(ctx) }()
		stopped := false
		stop = func() error {
			if stopped {
				return nil
			}
			stopped = true
			cancel()
			return <-done
		}
		DeferCleanup(func() { _ = stop() })
		return stop
	}
	clientOf := func(c *celljoin.Credential) client.Client {
		GinkgoHelper()
		cl, err := client.New(c.Config(), client.Options{Scheme: testenv.Scheme(), Mapper: central.Client.RESTMapper()})
		Expect(err).NotTo(HaveOccurred())
		return cl
	}
	get := func(ctx context.Context, c client.Client) error {
		return c.Get(ctx, client.ObjectKeyFromObject(cell), &computev1alpha1.ComputeCell{})
	}
	lease := func(ctx context.Context, c client.Client) error {
		return c.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName(cell.Name)}, &coordinationv1.Lease{})
	}
	change := func(ctx context.Context, mut func(*computev1alpha1.ComputeCell)) {
		GinkgoHelper()
		Eventually(func() error {
			if err := central.Client.Get(ctx, client.ObjectKeyFromObject(cell), cell); err != nil {
				return err
			}
			mut(cell)
			return central.Client.Update(ctx, cell)
		}).Should(Succeed())
	}
	// dropToken deletes the join token of s from central, as its expiry does.
	dropToken := func(ctx context.Context, s *corev1.Secret) {
		GinkgoHelper()
		id, _, _ := strings.Cut(string(s.Data[celljoin.KeyToken]), ".")
		Expect(admin.CoreV1().Secrets(metav1.NamespaceSystem).Delete(ctx, "bootstrap-token-"+id, metav1.DeleteOptions{})).To(Succeed())
	}

	It("comes with the join token, renews itself without it, and outlives the broker in its Secret", func(ctx context.Context) {
		_, err := load(ctx)
		Expect(err).To(MatchError(celljoin.ErrNotJoined))
		s := apply(ctx)
		c, err := load(ctx)
		Expect(err).NotTo(HaveOccurred())
		cl := clientOf(c)
		Expect(get(ctx, cl)).To(MatchError(celljoin.ErrNoCertificate))
		Expect(c.Status()).To(BeZero())
		stop := run(c)
		Eventually(get).WithArguments(ctx, cl).Should(Succeed())
		dropToken(ctx, s)

		By("three certificates, each request served with a valid one")
		seen := map[time.Time]bool{}
		Eventually(func(g Gomega) {
			st := c.Status()
			g.Expect(st.Failing).To(BeZero())
			seen[st.NotAfter] = true
			// A request may be under way when its connection is closed for the
			// new certificate: a client tries again.
			if get(ctx, cl) != nil {
				Expect(get(ctx, cl)).To(Succeed())
			}
			g.Expect(seen).To(HaveLen(3))
		}).WithTimeout(4 * certificateLife).Should(Succeed())
		Expect(stop()).To(Succeed())

		By("the next broker starts with it")
		next, err := load(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(next.Status().NotAfter).To(BeTemporally("==", c.Status().NotAfter))
		run(next)
		Expect(get(ctx, clientOf(next))).To(Succeed())
	})

	It("loses its rights at once when the number is raised, and the cell that joins again keeps its registration", func(ctx context.Context) {
		apply(ctx)
		c, err := load(ctx)
		Expect(err).NotTo(HaveOccurred())
		run(c)
		cl := clientOf(c)
		Eventually(get).WithArguments(ctx, cl).Should(Succeed())
		Eventually(lease).WithArguments(ctx, cl).Should(Succeed())
		mine := &computev1alpha1.ComputeCell{}
		Expect(cl.Get(ctx, client.ObjectKeyFromObject(cell), mine)).To(Succeed())
		mine.Status.Registration = &computev1alpha1.CellRegistration{CellIdentityUID: "identity-1", RegisteredAt: metav1.Now()}
		Expect(cl.Status().Update(ctx, mine)).To(Succeed())

		change(ctx, func(cc *computev1alpha1.ComputeCell) { cc.Spec.CredentialGeneration++ })
		Expect(get(ctx, cl)).To(Satisfy(apierrors.IsForbidden))
		Eventually(lease).WithArguments(ctx, cl).Should(Satisfy(apierrors.IsForbidden))
		By("and gets no other certificate with it")
		Eventually(func() time.Time { return c.Status().Failing }).Should(Not(BeZero()))
		Expect(get(ctx, cl)).NotTo(Succeed())

		By("the cell joins again: the same broker, the same registration")
		apply(ctx)
		Eventually(get).WithArguments(ctx, cl).Should(Succeed())
		Eventually(lease).WithArguments(ctx, cl).Should(Succeed())
		Expect(c.Status().Failing).To(BeZero())
		Expect(cl.Get(ctx, client.ObjectKeyFromObject(cell), mine)).To(Succeed())
		Expect(mine.Status.Registration).NotTo(BeNil())
		Expect(mine.Status.Registration.CellIdentityUID).To(BeEquivalentTo("identity-1"))

		By("revoked cuts it off at once")
		change(ctx, func(cc *computev1alpha1.ComputeCell) { cc.Spec.Revoked = true })
		Expect(get(ctx, cl)).To(Satisfy(apierrors.IsForbidden))
	})

	It("is refused once it has expired, until the cell joins again", func(ctx context.Context) {
		s := apply(ctx)
		c, err := load(ctx)
		Expect(err).NotTo(HaveOccurred())
		stop := run(c)
		Eventually(get).WithArguments(ctx, clientOf(c)).Should(Succeed())
		Expect(stop()).To(Succeed())
		dropToken(ctx, s)
		time.Sleep(time.Until(c.Status().NotAfter.Add(time.Second)))

		c, err = load(ctx)
		Expect(err).NotTo(HaveOccurred())
		run(c)
		cl := clientOf(c)
		Expect(get(ctx, cl)).To(MatchError(celljoin.ErrNoCertificate))
		Eventually(func() time.Time { return c.Status().Failing }).Should(Not(BeZero()))
		apply(ctx)
		Eventually(get).WithArguments(ctx, cl).WithTimeout(time.Minute).Should(Succeed())
	})

	It("ends the broker when its Secret names another central, and refuses the Secret of another cell", func(ctx context.Context) {
		s := apply(ctx)
		c, err := load(ctx)
		Expect(err).NotTo(HaveOccurred())
		done := make(chan error, 1)
		go func() { done <- c.Start(ctx) }()
		secrets := admin.CoreV1().Secrets(namespace)
		Eventually(func() error {
			now, err := secrets.Get(ctx, s.Name, metav1.GetOptions{})
			if err != nil {
				return err
			}
			now.Data[celljoin.KeyServer] = []byte("https://central.example:6443")
			_, err = secrets.Update(ctx, now, metav1.UpdateOptions{})
			return err
		}).Should(Succeed())
		Eventually(done).Should(Receive(MatchError(celljoin.ErrCentralChanged)))

		_, err = celljoin.Load(ctx, celljoin.Options{Secrets: secrets, Cell: "another"})
		Expect(err).To(MatchError(ContainSubstring("this is cell another")))
	})
})
