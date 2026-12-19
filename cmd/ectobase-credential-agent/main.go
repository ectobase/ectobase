// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Command ectobase-credential-agent keeps a cell principal's central token
// fresh: a sidecar of the cell's broker (cell-controllers plan A D-A16). It
// exports the token's expiry and its renewals, and writes their status
// next to the token file for the broker (spec §12).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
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

	reg := prometheus.NewRegistry()
	a := &credagent.Agent{
		// Read anew for every request: a rotated bootstrap Secret applies
		// without a restart.
		Bootstrap:      func() (*rest.Config, error) { return clientcmd.BuildConfigFromFlags("", c.bootstrapKubeconfig) },
		Namespace:      c.namespace,
		ServiceAccount: c.serviceAccount,
		Lifetime:       c.lifetime,
		Audiences:      audiences(c.audience),
		Path:           c.tokenFile,
		Metrics:        credagent.NewMetrics(reg),
	}
	if c.metricsAddr != "0" {
		srv := &http.Server{Addr: c.metricsAddr, Handler: promhttp.HandlerFor(reg, promhttp.HandlerOpts{}), ReadHeaderTimeout: 10 * time.Second}
		go func() {
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Error(err, "serving metrics")
				os.Exit(1)
			}
		}()
		go func() {
			<-ctx.Done()
			sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = srv.Shutdown(sctx)
		}()
	}
	log.Info("keeping the cell principal's token fresh", "serviceAccount", c.namespace+"/"+c.serviceAccount, "tokenFile", c.tokenFile, "lifetime", c.lifetime, "audience", c.audience)
	if err := a.Run(ctx); err != nil {
		log.Error(err, "running")
		os.Exit(1)
	}
}

// audiences is --audience as TokenRequest audiences: none for the default.
func audiences(a string) []string {
	if a == "" {
		return nil
	}
	return []string{a}
}
