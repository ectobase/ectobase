// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package netclass

import (
	"errors"
	"fmt"
	"sync"

	"github.com/blang/semver/v4"
	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/checker"
	"github.com/google/cel-go/common/types"
	"k8s.io/apimachinery/pkg/util/version"
	celconfig "k8s.io/apiserver/pkg/apis/cel"
	apiservercel "k8s.io/apiserver/pkg/cel"
	"k8s.io/apiserver/pkg/cel/environment"
	"k8s.io/apiserver/pkg/cel/library"

	"github.com/ectobase/ectobase/eri/capability"
)

// CostLimit bounds a selector's cost, estimated when it is compiled and
// counted when it runs: Kubernetes' per-call limit for CEL.
const CostLimit uint64 = celconfig.PerCallLimit

// pluginVar is the one variable of a selector.
const pluginVar = "plugin"

// Selector is a compiled CEL selector.
type Selector struct {
	program cel.Program
}

var (
	envOnce sync.Once
	env     *cel.Env
	envErr  error
	// compiled caches selectors, and compile failures, by expression: the
	// schedulers evaluate a grant's pinned selectors on every pass. It is
	// not evicted: it is bounded in practice by the operator-authored classes.
	compiled sync.Map // string -> *entry
)

// celEnv is the selectors' environment: Kubernetes' base CEL environment
// (its libraries, semver among them, at 1.37) with plugin.name (string)
// and plugin.attributes (a map of typed attributes, each with one of
// string, int, bool or version set, as DRA's device attributes).
func celEnv() (*cel.Env, error) {
	envOnce.Do(func() {
		attribute := apiservercel.NewObjectType("ectobase.NetworkPluginAttribute", map[string]*apiservercel.DeclField{
			"string":  apiservercel.NewDeclField("string", apiservercel.StringType, false, nil, nil),
			"int":     apiservercel.NewDeclField("int", apiservercel.IntType, false, nil, nil),
			"bool":    apiservercel.NewDeclField("bool", apiservercel.BoolType, false, nil, nil),
			"version": apiservercel.NewDeclField("version", apiservercel.DynType, false, nil, nil),
		})
		plugin := apiservercel.NewObjectType("ectobase.NetworkPlugin", map[string]*apiservercel.DeclField{
			"name":       apiservercel.NewDeclField("name", apiservercel.StringType, true, nil, nil),
			"attributes": apiservercel.NewDeclField("attributes", apiservercel.NewMapType(apiservercel.StringType, attribute, capability.MaxAttributes), true, nil, nil),
		})
		set, err := environment.MustBaseEnvSet(version.MajorMinor(1, 37)).Extend(environment.VersionedOptions{
			IntroducedVersion: version.MajorMinor(1, 37),
			EnvOptions:        []cel.EnvOption{cel.Variable(pluginVar, plugin.CelType())},
			DeclTypes:         []*apiservercel.DeclType{plugin, attribute},
		})
		if err != nil {
			envErr = fmt.Errorf("the selectors' CEL environment: %w", err)
			return
		}
		// One environment both validates (on write) and evaluates (in the
		// schedulers): StoredExpressionsEnv. That is safe while the env set
		// is pinned to 1.37, where both environments are the same. If the
		// version is ever bumped, validate with NewExpressionsEnv so a new
		// selector cannot use what an older evaluator lacks.
		env = set.StoredExpressionsEnv()
	})
	return env, envErr
}

// sizes bounds what the cost estimate cannot know: the attribute map, its
// keys, and the other strings in a plugin.
type sizes struct{}

func (sizes) EstimateSize(n checker.AstNode) *checker.SizeEstimate {
	path := n.Path()
	switch {
	case len(path) == 2 && path[0] == pluginVar && path[1] == "attributes":
		return &checker.SizeEstimate{Min: 0, Max: capability.MaxAttributes}
	case len(path) == 3 && path[0] == pluginVar && path[1] == "attributes" && path[2] == "@keys":
		return &checker.SizeEstimate{Min: 0, Max: capability.MaxKeyLength}
	case len(path) > 0 && path[0] == pluginVar:
		return &checker.SizeEstimate{Min: 0, Max: capability.MaxValueLength}
	}
	return nil
}

func (sizes) EstimateCallCost(string, string, *checker.AstNode, []checker.AstNode) *checker.CallEstimate {
	return nil
}

// Compile compiles a selector: it must parse, type-check to bool, and stay
// within CostLimit by its estimated cost. Compiled selectors are cached by
// expression, and so are failures: a bad pinned selector is not compiled
// again on every pass.
func Compile(expression string) (*Selector, error) {
	if c, ok := compiled.Load(expression); ok {
		return c.(*entry).selector, c.(*entry).err
	}
	e, err := celEnv()
	if err != nil {
		// Not cached: it is not the expression's failure.
		return nil, err
	}
	s, err := compile(e, expression)
	c, _ := compiled.LoadOrStore(expression, &entry{selector: s, err: err})
	return c.(*entry).selector, c.(*entry).err
}

// entry is a cached compilation: a selector, or why it does not compile.
type entry struct {
	selector *Selector
	err      error
}

func compile(e *cel.Env, expression string) (*Selector, error) {
	ast, iss := e.Compile(expression)
	if iss.Err() != nil {
		return nil, iss.Err()
	}
	if ast.OutputType() != cel.BoolType {
		return nil, fmt.Errorf("must evaluate to bool, not %s", ast.OutputType())
	}
	est, err := e.EstimateCost(ast, &library.CostEstimator{SizeEstimator: sizes{}})
	if err != nil {
		return nil, fmt.Errorf("estimating its cost: %w", err)
	}
	if est.Max > CostLimit {
		return nil, fmt.Errorf("its estimated cost %d exceeds the cost limit %d", est.Max, CostLimit)
	}
	// CostTracking charges the Kubernetes library functions their real
	// cost at runtime, as the estimate did.
	prg, err := e.Program(ast, cel.CostLimit(CostLimit), cel.CostTracking(&library.CostEstimator{}))
	if err != nil {
		return nil, err
	}
	return &Selector{program: prg}, nil
}

// Matches evaluates the selector for p. An error (a missing key, a field
// of another type, a version that does not parse, the cost limit) is no
// match; its message says why.
func (s *Selector) Matches(p Plugin) (bool, error) {
	return s.matches(activation(p))
}

// activation is p as a selector sees it. A version that does not parse is
// an error value, so only the selectors that read it fail.
func activation(p Plugin) map[string]any {
	attrs := make(map[string]any, len(p.Attributes))
	for k, a := range p.Attributes {
		v := map[string]any{}
		switch {
		case a.String != nil:
			v["string"] = *a.String
		case a.Int != nil:
			v["int"] = *a.Int
		case a.Bool != nil:
			v["bool"] = *a.Bool
		case a.Version != nil:
			if sv, err := semver.Parse(*a.Version); err != nil {
				v["version"] = types.NewErr("attribute %s: %v", k, err)
			} else {
				v["version"] = apiservercel.Semver{Version: sv}
			}
		}
		attrs[k] = v
	}
	return map[string]any{pluginVar: map[string]any{"name": p.Name, "attributes": attrs}}
}

func (s *Selector) matches(act map[string]any) (bool, error) {
	out, _, err := s.program.Eval(act)
	if err != nil {
		return false, err
	}
	b, ok := out.Value().(bool)
	if !ok {
		return false, errors.New("the selector did not evaluate to a bool")
	}
	return b, nil
}
