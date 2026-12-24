// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Command cellpki issues a cell's certificates into a directory (cell-apiserver
// spec §5): ca.crt, serving.{crt,key}, broker.{crt,key}, scheduler.{crt,key},
// controller-manager.{crt,key} (the three controller identities, CN = O),
// admin.{crt,key}, hypervisor-<host>.{crt,key} and
// volumeplugin-<host>.{crt,key} per --host,
// provider-<enforcer>.{crt,key,kubeconfig} per --provider (its "/" a "-"), and
// admin.kubeconfig for --server. A provider's kubeconfig names its files as
// they are in its Secret (docs/deployment.md): ca.crt, tls.crt and tls.key,
// beside it.
// A --host names its storage addresses after "=", which its certificate
// carries as IP SANs: the only addresses the cell lets the host report
// (spec §4.2). It is the kind smoke test's installer; production installers
// issue their own, with the same rules (internal/cellpki).
//
//	go run ./hack/cellpki --out DIR --server https://IP:30443 --san IP --san NAME --host HOST[=IP,IP...] [--host ...] [--provider volumepool/POOL|PLUGIN ...]
package main

import (
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"github.com/ectobase/ectobase/internal/cellpki"
)

// host is a --host: a host name and its storage addresses.
type host struct {
	name    string
	storage []net.IP
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "cellpki:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("cellpki", flag.ContinueOnError)
	out := fs.String("out", "", "Directory to write the certificates into (required).")
	server := fs.String("server", "", "The cell-apiserver's URL, for admin.kubeconfig (required).")
	var dns []string
	var ips []net.IP
	fs.Func("san", "A subject alternative name of the serving certificate: an IP or a DNS name; repeat it.", func(s string) error {
		if ip := net.ParseIP(s); ip != nil {
			ips = append(ips, ip)
		} else {
			dns = append(dns, s)
		}
		return nil
	})
	var hosts []host
	fs.Func("host", "A host, HOST[=IP,IP...] with its storage addresses; repeat it.", func(s string) error {
		name, addrs, _ := strings.Cut(s, "=")
		h := host{name: name}
		if addrs != "" {
			for _, a := range strings.Split(addrs, ",") {
				ip := net.ParseIP(a)
				if ip == nil {
					return fmt.Errorf("%q is not an IP address", a)
				}
				h.storage = append(h.storage, ip)
			}
		}
		hosts = append(hosts, h)
		return nil
	})
	var providers []string
	fs.Func("provider", "A provider that serves the cell's own executions, by its name on a Fence: volumepool/POOL or a network plugin's name; repeat it.", func(s string) error {
		providers = append(providers, s)
		return nil
	})
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *out == "" || *server == "" {
		return errors.New("--out and --server are required")
	}

	ca, err := cellpki.NewCA("ectobase-cell", 7*24*time.Hour)
	if err != nil {
		return err
	}
	files := map[string][]byte{"ca.crt": ca.PEM}
	add := func(name string, crt, key []byte, err error) error {
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		files[name+".crt"], files[name+".key"] = crt, key
		return nil
	}
	crt, key, err := ca.Serving(dns, ips)
	if err := add("serving", crt, key, err); err != nil {
		return err
	}
	crt, key, err = ca.Broker()
	if err := add("broker", crt, key, err); err != nil {
		return err
	}
	crt, key, err = ca.Scheduler()
	if err := add("scheduler", crt, key, err); err != nil {
		return err
	}
	crt, key, err = ca.ControllerManager()
	if err := add("controller-manager", crt, key, err); err != nil {
		return err
	}
	adminCrt, adminKey, err := ca.Admin("cell-admin")
	if err := add("admin", adminCrt, adminKey, err); err != nil {
		return err
	}
	for _, h := range hosts {
		crt, key, err := ca.Hypervisor(h.name, h.storage...)
		if err := add("hypervisor-"+h.name, crt, key, err); err != nil {
			return err
		}
		crt, key, err = ca.VolumePlugin(h.name)
		if err := add("volumeplugin-"+h.name, crt, key, err); err != nil {
			return err
		}
	}
	kubeconfig := func(file, user string, cluster clientcmdapi.Cluster, auth clientcmdapi.AuthInfo) error {
		cluster.Server = *server
		b, err := clientcmd.Write(clientcmdapi.Config{
			Clusters:       map[string]*clientcmdapi.Cluster{"cell": &cluster},
			AuthInfos:      map[string]*clientcmdapi.AuthInfo{user: &auth},
			Contexts:       map[string]*clientcmdapi.Context{"cell": {Cluster: "cell", AuthInfo: user}},
			CurrentContext: "cell",
		})
		files[file+".kubeconfig"] = b
		return err
	}
	for _, p := range providers {
		crt, key, err := ca.Provider(p)
		name := "provider-" + strings.ReplaceAll(p, "/", "-")
		if err := add(name, crt, key, err); err != nil {
			return err
		}
		if err := kubeconfig(name, "provider", clientcmdapi.Cluster{CertificateAuthority: "ca.crt"},
			clientcmdapi.AuthInfo{ClientCertificate: "tls.crt", ClientKey: "tls.key"}); err != nil {
			return err
		}
	}
	if err := kubeconfig("admin", "cell-admin", clientcmdapi.Cluster{CertificateAuthorityData: ca.PEM},
		clientcmdapi.AuthInfo{ClientCertificateData: adminCrt, ClientKeyData: adminKey}); err != nil {
		return err
	}

	if err := os.MkdirAll(*out, 0o700); err != nil {
		return err
	}
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(*out, name), data, 0o600); err != nil {
			return err
		}
	}
	return nil
}
