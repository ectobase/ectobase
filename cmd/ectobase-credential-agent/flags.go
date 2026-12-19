// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"
	"io"
	"strings"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
)

// minLifetime is TokenRequest's shortest expiration.
const minLifetime = 10 * time.Minute

// config is the parsed command line.
type config struct {
	bootstrapKubeconfig string
	namespace           string
	serviceAccount      string
	tokenFile           string
	lifetime            time.Duration
	audience            string
	metricsAddr         string
	zap                 zap.Options
}

func parseFlags(args []string) (*config, error) {
	fs, finish := newFlagSet()
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	return finish()
}

// usage is the binary's usage line and flags.
func usage() string {
	fs, _ := newFlagSet()
	var b strings.Builder
	b.WriteString("usage: ectobase-credential-agent --bootstrap-kubeconfig=PATH --service-account=CELL --token-file=PATH [flags]\n")
	fs.SetOutput(&b)
	fs.PrintDefaults()
	return b.String()
}

// newFlagSet returns the binary's flags, and a function that checks them
// once parsed and returns the config.
func newFlagSet() (*flag.FlagSet, func() (*config, error)) {
	fs := flag.NewFlagSet("ectobase-credential-agent", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	c := &config{}
	fs.StringVar(&c.bootstrapKubeconfig, "bootstrap-kubeconfig", "", "Kubeconfig of central's kube-apiserver with the bootstrap credential of ectobase-cell-agents/<cell>, which may only request the cell's tokens (required). Read anew for every request.")
	fs.StringVar(&c.namespace, "namespace", computev1alpha1.CellNamespace, "Namespace of the cell principal's ServiceAccount.")
	fs.StringVar(&c.serviceAccount, "service-account", "", "The cell principal's ServiceAccount: the cell's name (required).")
	fs.StringVar(&c.tokenFile, "token-file", "", "File the principal's token is written to, replaced atomically (required).")
	fs.DurationVar(&c.lifetime, "lifetime", minLifetime, "Lifetime of each requested token, at least 10m; a new one is requested after half of it.")
	fs.StringVar(&c.audience, "audience", "", "Audience of each requested token; empty: the central kube-apiserver's default audience, which it accepts itself (the broker uses the token there).")
	fs.StringVar(&c.metricsAddr, "metrics-bind-address", ":8082", "Address the metrics endpoint binds to; 0 disables it. The token's status is also written next to --token-file (<token-file>.status.json).")
	c.zap.BindFlags(fs)
	return fs, func() (*config, error) {
		switch {
		case c.bootstrapKubeconfig == "" || c.serviceAccount == "" || c.tokenFile == "":
			return nil, errors.New("--bootstrap-kubeconfig, --service-account and --token-file are required")
		case c.namespace == "":
			return nil, errors.New("--namespace must not be empty")
		case c.lifetime < minLifetime:
			return nil, errors.New("--lifetime must be at least 10m, TokenRequest's minimum")
		}
		return c, nil
	}
}
