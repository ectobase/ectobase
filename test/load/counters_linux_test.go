// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package load_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"k8s.io/client-go/rest"

	"github.com/ectobase/ectobase/pkg/sim"
)

// The parts whose load is told apart. All that the simulator's own process holds is one
// part: brokers, the cells' controllers and schedulers, computelets and providers.
// kube-controller-manager is in none.
const (
	kubeAPI     = "central kube-apiserver"
	centralAPI  = "central ectobase-apiserver"
	centralEtcd = "central etcd"
	controllers = "central controllers"
	cellAPI     = "cells' apiservers"
	cellEtcd    = "cells' etcds"
	others      = "simulator"
)

// process is one process of the environment.
type process struct {
	pid  int
	args []string
}

// flag is the value of the argument --name=.
func (p process) flag(name string) string {
	for _, a := range p.args {
		if v, ok := strings.CutPrefix(a, "--"+name+"="); ok {
			return v
		}
	}
	return ""
}

// processes are env's by part. A restart of central makes new ones, so each look is anew.
// away: central's API servers and controllers are stopped, and only its etcd is there.
func processes(env *sim.Env, away bool) (map[string][]process, error) {
	b, err := os.ReadFile(filepath.Join(env.Dir(), "bin", "parent"))
	if err != nil {
		return nil, err
	}
	root, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil {
		return nil, err
	}
	all, err := filepath.Glob("/proc/[0-9]*/stat")
	if err != nil {
		return nil, err
	}
	parts := map[string][]process{others: {{pid: root}}}
	var etcds []process
	for _, path := range all {
		st, err := statOf(path)
		if err != nil || st.parent != root {
			continue // one that ended meanwhile, or another's
		}
		b, err := os.ReadFile(filepath.Join(filepath.Dir(path), "cmdline"))
		if err != nil {
			continue
		}
		p := process{st.pid, strings.Split(strings.TrimRight(string(b), "\x00"), "\x00")}
		switch filepath.Base(p.args[0]) {
		case "kube-apiserver":
			parts[kubeAPI] = append(parts[kubeAPI], p)
		case "ectobase-controller-manager":
			parts[controllers] = append(parts[controllers], p)
		case "ectobase-apiserver":
			if p.flag("mode") == "central" {
				parts[centralAPI] = append(parts[centralAPI], p)
			} else {
				parts[cellAPI] = append(parts[cellAPI], p)
			}
		case "etcd":
			etcds = append(etcds, p)
		}
	}
	if n := len(parts[kubeAPI]) + len(parts[centralAPI]) + len(parts[controllers]); away && n != 0 {
		return parts, errors.New("central is not stopped")
	} else if !away && (n != 3 || len(parts[kubeAPI]) != 1 || len(parts[centralAPI]) != 1) {
		return parts, errors.New("central is not whole")
	}
	ofCells := map[string]bool{}
	for _, p := range parts[cellAPI] {
		ofCells[p.flag("etcd-servers")] = true
	}
	for _, p := range etcds {
		part := centralEtcd
		if ofCells[p.flag("listen-client-urls")] {
			part = cellEtcd
		}
		parts[part] = append(parts[part], p)
	}
	if len(parts[centralEtcd]) != 1 || len(parts[cellAPI]) != len(env.Cells()) || len(parts[cellEtcd]) != len(env.Cells()) {
		return parts, fmt.Errorf("%d etcds of central, %d apiservers and %d etcds of %d cells",
			len(parts[centralEtcd]), len(parts[cellAPI]), len(parts[cellEtcd]), len(env.Cells()))
	}
	return parts, nil
}

type stat struct {
	pid, parent int
	cpu         float64 // seconds
}

func statOf(path string) (stat, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return stat{}, err
	}
	// The name, in parentheses, may have spaces.
	head, tail, _ := strings.Cut(string(b), " (")
	f := strings.Fields(tail[strings.LastIndex(tail, ")")+1:])
	pid, err1 := strconv.Atoi(head)
	parent, err2 := strconv.Atoi(f[1])
	user, err3 := strconv.ParseFloat(f[11], 64)
	system, err4 := strconv.ParseFloat(f[12], 64)
	const ticks = 100 // USER_HZ, which is 100 on every Linux architecture of Go
	return stat{pid, parent, (user + system) / ticks}, errors.Join(err1, err2, err3, err4)
}

// resident is the memory of the process pid, in MiB.
func resident(pid int) (float64, error) {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0, err
	}
	for l := range strings.Lines(string(b)) {
		if v, ok := strings.CutPrefix(l, "VmRSS:"); ok {
			kb, err := strconv.ParseFloat(strings.Fields(v)[0], 64)
			return kb / 1024, err
		}
	}
	return 0, fmt.Errorf("process %d has no VmRSS", pid)
}

// series is one line of a /metrics.
type series struct {
	name   string
	labels map[string]string
	value  float64
}

var labelRE = regexp.MustCompile(`([a-zA-Z_]+)="((?:[^"\\]|\\.)*)"`)

func parse(text string) []series {
	var out []series
	for l := range strings.Lines(text) {
		l = strings.TrimSpace(l)
		if l == "" || l[0] == '#' {
			continue
		}
		at := strings.LastIndexByte(l, ' ')
		v, err := strconv.ParseFloat(l[at+1:], 64)
		if err != nil {
			continue
		}
		name, labels, _ := strings.Cut(l[:at], "{")
		s := series{name, map[string]string{}, v}
		for _, m := range labelRE.FindAllStringSubmatch(labels, -1) {
			s.labels[m[1]] = m[2]
		}
		out = append(out, s)
	}
	return out
}

func scrape(ctx context.Context, cfg *rest.Config, url string) ([]series, error) {
	c := http.DefaultClient
	if cfg != nil {
		var err error
		if c, err = rest.HTTPClientFor(cfg); err != nil {
			return nil, err
		}
		defer c.CloseIdleConnections()
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(url, "/")+"/metrics", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s: %s: %.200s", url, resp.Status, b)
	}
	return parse(string(b)), nil
}

// directAt is central's administrator at our own API server, past kube-apiserver.
func directAt(parts map[string][]process, cfg *rest.Config) *rest.Config {
	d := rest.CopyConfig(cfg)
	d.Host = "https://127.0.0.1:" + parts[centralAPI][0].flag("secure-port")
	// Its certificate is of a CA that only kube-apiserver is told.
	d.CAData, d.CAFile, d.Insecure = nil, "", true
	return d
}

// counters are numbers that only grow, by part and name, and memory apart from them.
type counters struct {
	at     time.Time
	total  map[string]map[string]float64
	memory map[string]float64 // MiB
	// pids are the processes of a part. One that started anew counts from zero.
	pids map[string][]int
	// dbSize is what central's database holds, in MiB.
	dbSize float64
}

func (c *counters) add(part, name string, v float64) {
	if c.total[part] == nil {
		c.total[part] = map[string]float64{}
	}
	c.total[part][name] += v
}

// count reads all counters of env. away: see processes.
func count(ctx context.Context, env *sim.Env, away bool) (*counters, error) {
	parts, err := processes(env, away)
	if err != nil {
		return nil, err
	}
	c := &counters{at: time.Now(), total: map[string]map[string]float64{}, memory: map[string]float64{}, pids: map[string][]int{}}
	for part, all := range parts {
		for _, p := range all {
			st, err := statOf(fmt.Sprintf("/proc/%d/stat", p.pid))
			if err != nil {
				return nil, err
			}
			mib, err := resident(p.pid)
			if err != nil {
				return nil, err
			}
			c.add(part, "cpu", st.cpu)
			c.memory[part] += mib
			c.pids[part] = append(c.pids[part], p.pid)
		}
		slices.Sort(c.pids[part])
	}

	if !away {
		if err := c.central(ctx, env, parts); err != nil {
			return nil, err
		}
	}
	for _, cell := range env.Cells() {
		all, err := scrape(ctx, cell.Config(), cell.Config().Host)
		if err != nil {
			return nil, err
		}
		c.requests(cellAPI, all)
		c.requests(cell.Name(), all)
	}
	for _, part := range []string{centralEtcd, cellEtcd} {
		for _, p := range parts[part] {
			all, err := scrape(ctx, nil, p.flag("listen-client-urls"))
			if err != nil {
				return nil, err
			}
			for _, s := range all {
				switch s.name {
				case "etcd_mvcc_put_total", "etcd_mvcc_delete_total":
					c.add(part, "writes", s.value)
				case "etcd_mvcc_range_total":
					c.add(part, "ranges", s.value)
				case "etcd_mvcc_db_total_size_in_use_in_bytes":
					if part == centralEtcd {
						c.dbSize = s.value / (1 << 20)
					}
				}
			}
		}
	}
	if err := c.limits(ctx, env); err != nil {
		return nil, err
	}
	if away {
		return c, nil
	}
	manager, err := scrape(ctx, nil, "http://"+parts[controllers][0].flag("metrics-bind-address"))
	if err != nil {
		return nil, err
	}
	for _, s := range manager {
		switch s.name {
		case "rest_client_requests_total":
			c.add(controllers, "requests", s.value)
			if writes(s.labels["method"]) {
				c.add(controllers, "writes", s.value)
			}
		case "load_requests_total": // with -load.callers
			c.add(controllers, fmt.Sprintf("asked %s: %s: %s", s.labels["controller"], s.labels["caller"], s.labels["request"]), s.value)
		case "load_request_seconds_total":
			c.add(controllers, fmt.Sprintf("waited %s: %s: %s", s.labels["controller"], s.labels["caller"], s.labels["request"]), s.value)
		case "controller_runtime_reconcile_time_seconds_sum":
			// With one worker, the seconds per second are how full the controller is.
			c.add(controllers, "busy "+s.labels["controller"], s.value)
		case "controller_runtime_reconcile_total":
			c.add(controllers, "passes "+s.labels["controller"], s.value)
		}
	}
	return c, nil
}

// limits adds which clients waited for their own rate limit (testdata/sim_limits.go), and
// how often the cells asked whether central answers (testdata/broker_contact.go).
func (c *counters) limits(ctx context.Context, env *sim.Env) error {
	at, err := os.ReadFile(filepath.Join(env.Dir(), "load-metrics"))
	if err != nil {
		return err
	}
	all, err := scrape(ctx, nil, string(at))
	if err != nil {
		return err
	}
	apis := map[string]string{strings.TrimPrefix(env.Central().Config().Host, "https://"): "central"}
	for _, cell := range env.Cells() {
		apis[strings.TrimPrefix(cell.Config().Host, "https://")] = cell.Name()
	}
	for _, s := range all {
		if s.name == "load_contact_requests_total" {
			c.add(others, "contact", s.value)
		}
		what, ok := strings.CutPrefix(s.name, "load_limit_")
		if !ok {
			continue
		}
		api := s.labels["api"]
		if name, known := apis[api]; known {
			api = name
		}
		c.add(others, strings.Join([]string{"limit", what, s.labels["client"], api, s.labels["resource"]}, "|"), s.value)
	}
	return nil
}

// central adds what central's two API servers answered.
func (c *counters) central(ctx context.Context, env *sim.Env, parts map[string][]process) error {
	admin := env.Central().Config()
	kube, err := scrape(ctx, admin, admin.Host)
	if err != nil {
		return err
	}
	c.requests(kubeAPI, kube)
	own := directAt(parts, admin)
	mine, err := scrape(ctx, own, own.Host)
	if err != nil {
		return err
	}
	c.requests(centralAPI, mine)
	return nil
}

// asked is how many requests central has answered since it started.
func asked(ctx context.Context, env *sim.Env) (float64, error) {
	parts, err := processes(env, false)
	if err != nil {
		return 0, err
	}
	c := &counters{total: map[string]map[string]float64{}}
	if err := c.central(ctx, env, parts); err != nil {
		return 0, err
	}
	return answered(c.total, kubeAPI, centralAPI), nil
}

// answered are the reads and writes that parts answered.
func answered(total map[string]map[string]float64, parts ...string) (n float64) {
	for _, part := range parts {
		n += total[part]["reads"] + total[part]["writes"]
	}
	return n
}

func writes(verb string) bool {
	return slices.Contains([]string{"POST", "PUT", "PATCH", "APPLY", "DELETE", "DELETECOLLECTION"}, verb)
}

// requests adds what an API server answered. kube-apiserver counts none that it only passes
// on to our own API, so the reads and writes of central's two servers may be added up. The
// reviews are what our own API asks kube-apiserver for each of them.
func (c *counters) requests(part string, all []series) {
	for _, s := range all {
		if s.name != "apiserver_request_total" || s.labels["resource"] == "" {
			continue // without a resource: health, discovery and these metrics
		}
		if code := s.labels["code"]; code >= "400" {
			c.add(part, "code "+code, s.value)
		}
		switch verb := s.labels["verb"]; {
		case strings.HasSuffix(s.labels["resource"], "reviews"):
			c.add(part, "reviews", s.value) // who may do what: created, but never stored
		case writes(verb):
			c.add(part, "writes", s.value)
			c.add(part, "write "+s.labels["resource"]+strings.TrimSuffix("/"+s.labels["subresource"], "/"), s.value)
		case verb == "WATCH":
			c.add(part, "watches ended", s.value)
		default:
			c.add(part, "reads", s.value)
			c.add(part, "read "+s.labels["resource"], s.value)
		}
	}
}

// since is what was counted from before to c, and how long that took.
func (c *counters) since(before *counters) (map[string]map[string]float64, time.Duration) {
	out := map[string]map[string]float64{}
	for part, all := range c.total {
		out[part] = map[string]float64{}
		anew := !slices.Equal(c.pids[part], before.pids[part])
		for name, v := range all {
			if !anew {
				v -= before.total[part][name]
			}
			if v != 0 {
				out[part][name] = v
			}
		}
	}
	return out, c.at.Sub(before.at)
}
