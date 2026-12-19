// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Command ectobase-credential-agent keeps a cell principal's central token
// fresh: a sidecar of the cell's broker (cell-controllers plan A D-A16).
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/ectobase/ectobase/internal/credagent"
)

func main() {
	c, err := parseFlags(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprint(os.Stderr, usage())
		os.Exit(0)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&c.zap)))
	log := ctrl.Log.WithName("credential-agent")
	ctx := ctrl.LoggerInto(ctrl.SetupSignalHandler(), log)

	a := &credagent.Agent{
		// Read anew for every request: a rotated bootstrap Secret applies
		// without a restart.
		Bootstrap:      func() (*rest.Config, error) { return clientcmd.BuildConfigFromFlags("", c.bootstrapKubeconfig) },
		Namespace:      c.namespace,
		ServiceAccount: c.serviceAccount,
		Lifetime:       c.lifetime,
		Path:           c.tokenFile,
	}
	log.Info("keeping the cell principal's token fresh", "serviceAccount", c.namespace+"/"+c.serviceAccount, "tokenFile", c.tokenFile, "lifetime", c.lifetime)
	if err := a.Run(ctx); err != nil {
		log.Error(err, "running")
		os.Exit(1)
	}
}
