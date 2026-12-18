// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package cellserver makes ectobase-apiserver a cell-apiserver (--mode=cell):
// the runtime group and coordination.k8s.io/v1 Leases served standalone, with
// the cell's own authentication and authorization (cell-apiserver spec §3).
package cellserver

import (
	"errors"
	"fmt"
	"os"

	"github.com/spf13/pflag"
	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/authentication/authenticator"
	"k8s.io/apiserver/pkg/authorization/authorizer"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/server/dynamiccertificates"

	"go.opendefense.cloud/kit/apiserver"

	"github.com/ectobase/ectobase/internal/cellserver/authn"
	"github.com/ectobase/ectobase/internal/cellserver/boundary"
	"github.com/ectobase/ectobase/internal/cellserver/lease"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// Options are the cell mode's flags.
type Options struct {
	// ClientCAFile is the cell's CA bundle: client certificates are verified
	// against it. Certificates are read at start; rotating means restarting.
	ClientCAFile string

	// boundary is the resource boundary for hypervisors (prototype).
	boundary *boundary.Boundary
}

// AddFlags adds o's flags.
func (o *Options) AddFlags(fs *pflag.FlagSet) {
	fs.StringVar(&o.ClientCAFile, "client-ca-file", "", "The cell CA's certificate bundle (PEM): every client certificate is verified against it (required in cell mode).")
}

// Configure makes b a cell-apiserver: it registers Leases in scheme, installs
// them next to the runtime group the caller adds, and runs b standalone with
// o's authentication and the cell's group policy.
func Configure(b *apiserver.Builder, scheme *runtime.Scheme, o *Options) (*apiserver.Builder, error) {
	if err := lease.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("registering Leases: %w", err)
	}
	o.boundary = boundary.New()

	return b.
		WithAPIGroupFn(lease.APIGroup).
		WithStorageDecorator(o.boundary.Decorate).
		WithGroupVersions(coordinationv1.SchemeGroupVersion).
		WithStandalone(o.standalone()).
		WithFlags(o.AddFlags), nil
}

func (o *Options) standalone() apiserver.Standalone {
	return apiserver.Standalone{
		Authentication: func(c *genericapiserver.RecommendedConfig) (authenticator.Request, error) {
			if o.ClientCAFile == "" {
				return nil, errors.New("--client-ca-file is required in cell mode")
			}
			bundle, err := os.ReadFile(o.ClientCAFile)
			if err != nil {
				return nil, fmt.Errorf("--client-ca-file: %w", err)
			}
			ca, err := dynamiccertificates.NewStaticCAContent("cell-client-ca", bundle)
			if err != nil {
				return nil, fmt.Errorf("--client-ca-file: %w", err)
			}
			// The TLS listener asks for and verifies client certificates.
			if err := c.Authentication.ApplyClientCert(ca, c.SecureServing); err != nil {
				return nil, err
			}
			return authn.New(ca), nil
		},
		Authorization: func(c *genericapiserver.RecommendedConfig) (authorizer.Authorizer, authorizer.RuleResolver, error) {
			// The boundary's graph feeds from loopback informers; /readyz waits for it.
			c.AddReadyzChecks(o.boundary.ReadyzCheck())
			if err := c.AddPostStartHook("cell-boundary-graph", o.boundary.StartGraph); err != nil {
				return nil, nil, err
			}

			return policy.Authorizer(), nil, nil
		},
		// No admission in plan A: the hypervisor admission is plan B step 5.
	}
}
