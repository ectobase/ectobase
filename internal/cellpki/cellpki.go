// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package cellpki issues a cell's certificates (cell-apiserver spec §5): its
// CA, the cell-apiserver's serving certificate, and the client certificates
// of its controllers (broker, cell scheduler, cell controller manager), its
// admins, each of its hosts and each provider that serves it; and of each host's
// volume plugin the certificate it signs release statements with (eri/statement).
package cellpki

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"strings"
	"time"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	"github.com/ectobase/ectobase/eri/statement"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// CA is a cell's certificate authority.
type CA struct {
	cert     *x509.Certificate
	key      *ecdsa.PrivateKey
	lifetime time.Duration
	// PEM is the CA's certificate, the cell-apiserver's --client-ca-file.
	PEM []byte
}

// NewCA returns a new CA named name whose certificates live for lifetime.
func NewCA(name string, lifetime time.Duration) (*CA, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	return newCA(name, key, lifetime)
}

// Renewed returns ca with a new certificate for the key it has, which lives for
// lifetime: what either of the two issued verifies against both.
func (ca *CA) Renewed(lifetime time.Duration) (*CA, error) {
	return newCA(ca.cert.Subject.CommonName, ca.key, lifetime)
}

func newCA(name string, key *ecdsa.PrivateKey, lifetime time.Duration) (*CA, error) {
	sn, err := serial()
	if err != nil {
		return nil, err
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: sn, Subject: pkix.Name{CommonName: name},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(lifetime),
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, BasicConstraintsValid: true, IsCA: true,
		// It signs leaves only, never another CA.
		MaxPathLen: 0, MaxPathLenZero: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	return &CA{cert: cert, key: key, lifetime: lifetime, PEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}, nil
}

// Client issues a client certificate for user cn in groups orgs. It checks
// nothing of the identity: Hypervisor, Broker, Scheduler, ControllerManager,
// Provider and Admin issue the cell's identities.
func (ca *CA) Client(cn string, orgs ...string) (certPEM, keyPEM []byte, err error) {
	return ca.issue(pkix.Name{CommonName: cn, Organization: orgs}, nil, nil, x509.ExtKeyUsageClientAuth)
}

// Serving issues the cell-apiserver's serving certificate for dns and ips.
func (ca *CA) Serving(dns []string, ips []net.IP) (certPEM, keyPEM []byte, err error) {
	return ca.issue(pkix.Name{CommonName: "ectobase-cell-apiserver"}, dns, ips, x509.ExtKeyUsageServerAuth)
}

// Hypervisor issues host's certificate, CN system:hypervisor:<host> in
// ectobase:hypervisors; host must pass runtime.ValidateHostName. Its IP SANs
// are storage, the host's storage addresses: the only addresses the cell
// lets it report on its Host (cell-apiserver spec §4.2), where they decide
// which clients a fence cuts off when the host is lost.
func (ca *CA) Hypervisor(host string, storage ...net.IP) (certPEM, keyPEM []byte, err error) {
	if errs := runtimeapi.ValidateHostName(host); len(errs) > 0 {
		return nil, nil, fmt.Errorf("host %q: %s", host, strings.Join(errs, "; "))
	}
	return ca.issue(pkix.Name{CommonName: policy.HypervisorPrefix + host, Organization: []string{policy.GroupHypervisors}}, nil, storage, x509.ExtKeyUsageClientAuth)
}

// Broker issues the broker's certificate: ectobase:cell-broker, CN = O
// (cell-controllers spec §5.2).
func (ca *CA) Broker() (certPEM, keyPEM []byte, err error) {
	return ca.Client(policy.GroupCellBroker, policy.GroupCellBroker)
}

// Scheduler issues the cell scheduler's certificate: ectobase:cell-scheduler,
// CN = O.
func (ca *CA) Scheduler() (certPEM, keyPEM []byte, err error) {
	return ca.Client(policy.GroupCellScheduler, policy.GroupCellScheduler)
}

// ControllerManager issues the cell controller manager's certificate:
// ectobase:cell-controller-manager, CN = O.
func (ca *CA) ControllerManager() (certPEM, keyPEM []byte, err error) {
	return ca.Client(policy.GroupCellControllerManager, policy.GroupCellControllerManager)
}

// Provider issues the certificate of a provider that serves the cell's own
// executions, CN system:provider:<enforcer> in ectobase:cell-providers.
// enforcer is the provider's name on a Fence: volumepool/<pool>, or the network
// plugin's name. The cell takes it from the providers' CA only, never from its
// own.
func (ca *CA) Provider(enforcer string) (certPEM, keyPEM []byte, err error) {
	p, err := policy.ParseProvider(enforcer)
	if err != nil {
		return nil, nil, err
	}
	return ca.Client(p.UserName(), policy.GroupCellProviders)
}

// VolumePlugin issues the certificate that host's volume plugin signs its
// release statements with, CN system:volumeplugin:<host> in
// ectobase:volume-plugins; host must pass runtime.ValidateHostName. It is no
// client certificate: with it nobody gets into the cell's API.
func (ca *CA) VolumePlugin(host string) (certPEM, keyPEM []byte, err error) {
	if errs := runtimeapi.ValidateHostName(host); len(errs) > 0 {
		return nil, nil, fmt.Errorf("host %q: %s", host, strings.Join(errs, "; "))
	}
	return ca.issue(pkix.Name{CommonName: statement.UserPrefix + host, Organization: []string{statement.Group}}, nil, nil, statement.KeyUsage)
}

// Migration issues host's certificate for live migration, CN system:migration:<host> in
// ectobase:migration, for both ends of a connection, at the addresses other hosts reach it at;
// host must pass runtime.ValidateHostName. The cell's API refuses it.
func (ca *CA) Migration(host string, addresses ...net.IP) (certPEM, keyPEM []byte, err error) {
	if errs := runtimeapi.ValidateHostName(host); len(errs) > 0 {
		return nil, nil, fmt.Errorf("host %q: %s", host, strings.Join(errs, "; "))
	}
	return ca.issue(pkix.Name{CommonName: policy.MigrationPrefix + host, Organization: []string{policy.GroupMigration}}, nil, addresses,
		x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth)
}

// Admin issues a cell admin's certificate for cn.
func (ca *CA) Admin(cn string) (certPEM, keyPEM []byte, err error) {
	return ca.Client(cn, policy.GroupCellAdmins)
}

func (ca *CA) issue(subject pkix.Name, dns []string, ips []net.IP, usages ...x509.ExtKeyUsage) ([]byte, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	sn, err := serial()
	if err != nil {
		return nil, nil, err
	}
	now := time.Now()
	// No certificate outlives its CA.
	notAfter := now.Add(ca.lifetime)
	if notAfter.After(ca.cert.NotAfter) {
		notAfter = ca.cert.NotAfter
	}
	tmpl := &x509.Certificate{
		SerialNumber: sn, Subject: subject,
		NotBefore: now.Add(-time.Hour), NotAfter: notAfter,
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: usages, DNSNames: dns, IPAddresses: ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		return nil, nil, err
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), nil
}

func serial() (*big.Int, error) { return rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62)) }
