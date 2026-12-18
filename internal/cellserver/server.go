// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package cellserver makes ectobase-apiserver a cell-apiserver (--mode=cell):
// the runtime group and coordination.k8s.io/v1 Leases served standalone, with
// the cell's own authentication and authorization (cell-apiserver spec §3).
package cellserver

import (
	"errors"
	"fmt"

	"github.com/spf13/pflag"
	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/authentication/authenticator"
	"k8s.io/apiserver/pkg/authorization/authorizer"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/server/dynamiccertificates"

	"go.opendefense.cloud/kit/apiserver"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/authn"
	"github.com/ectobase/ectobase/internal/cellserver/lease"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// Options are the cell mode's flags.
type Options struct {
	// ClientCAFile is the cell's CA bundle: client certificates are verified
	// against it. The file is watched: a rotated bundle applies without a
	// restart.
	ClientCAFile string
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
	return b.
		WithAPIGroupFn(lease.APIGroup).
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
			// The secure server runs the provider's file watch (it is a
			// ControllerRunner); the authenticator reads its current bundle.
			ca, err := dynamiccertificates.NewDynamicCAContentFromFile("cell-client-ca", o.ClientCAFile)
			if err != nil {
				return nil, fmt.Errorf("--client-ca-file: %w", err)
			}
			// The TLS listener asks for and verifies client certificates.
			if err := c.Authentication.ApplyClientCert(ca, c.SecureServing); err != nil {
				return nil, err
			}
			return authn.New(ca), nil
		},
		Authorization: func(*genericapiserver.RecommendedConfig) (authorizer.Authorizer, authorizer.RuleResolver, error) {
			return policy.Authorizer(policy.Options{HostLeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace}), nil, nil
		},
		// No admission in plan A: the hypervisor admission is plan B step 5.
	}
}
