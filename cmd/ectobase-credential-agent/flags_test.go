// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"
	"testing"
	"time"
)

var required = []string{"--bootstrap-kubeconfig=/etc/bootstrap/kubeconfig", "--service-account=cell-a", "--token-file=/var/run/ectobase/central/token"}

func TestParseFlags(t *testing.T) {
	c, err := parseFlags(required)
	if err != nil {
		t.Fatal(err)
	}
	if c.bootstrapKubeconfig != "/etc/bootstrap/kubeconfig" || c.serviceAccount != "cell-a" || c.tokenFile != "/var/run/ectobase/central/token" {
		t.Errorf("%+v", c)
	}
	// The audience is the central kube-apiserver's default, explicitly.
	if c.namespace != "ectobase-cells" || c.lifetime != 10*time.Minute || c.metricsAddr != ":8082" || c.audience != "" || audiences(c.audience) != nil {
		t.Errorf("defaults: namespace %q, lifetime %v, metrics %q, audience %q", c.namespace, c.lifetime, c.metricsAddr, c.audience)
	}
	c, err = parseFlags(append(required, "--namespace=cells", "--lifetime=1h", "--metrics-bind-address=0", "--audience=central"))
	if err != nil || c.namespace != "cells" || c.lifetime != time.Hour || c.metricsAddr != "0" || len(audiences(c.audience)) != 1 {
		t.Errorf("set: %+v, %v", c, err)
	}
}

func TestParseFlagsRejects(t *testing.T) {
	for name, args := range map[string][]string{
		"no bootstrap kubeconfig": {"--service-account=cell-a", "--token-file=/t"},
		"no service account":      {"--bootstrap-kubeconfig=/b", "--token-file=/t"},
		"no token file":           {"--bootstrap-kubeconfig=/b", "--service-account=cell-a"},
		"no namespace":            append(required, "--namespace="),
		// TokenRequest's minimum.
		"a lifetime under 10m": append(required, "--lifetime=9m59s"),
		"an unknown flag":      append(required, "--bogus"),
	} {
		if _, err := parseFlags(args); err == nil {
			t.Errorf("%s: parseFlags accepted %v", name, args)
		}
	}
}

func TestParseFlagsHelp(t *testing.T) {
	if _, err := parseFlags([]string{"--help"}); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("--help: %v", err)
	}
	if usage() == "" {
		t.Fatal("no usage")
	}
}
