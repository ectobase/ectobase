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
	// compiled caches selectors by expression: the schedulers evaluate a
	// grant's pinned selectors on every pass.
	compiled sync.Map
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
		env = set.StoredExpressionsEnv()
	})
	return env, envErr
}

// sizes bounds what the cost estimate cannot know: the attribute map and
// the strings in a plugin.
type sizes struct{}

func (sizes) EstimateSize(n checker.AstNode) *checker.SizeEstimate {
	path := n.Path()
	switch {
	case len(path) == 2 && path[0] == pluginVar && path[1] == "attributes":
		return &checker.SizeEstimate{Min: 0, Max: capability.MaxAttributes}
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
// expression.
func Compile(expression string) (*Selector, error) {
	if s, ok := compiled.Load(expression); ok {
		return s.(*Selector), nil
	}
	e, err := celEnv()
	if err != nil {
		return nil, err
	}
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
	prg, err := e.Program(ast, cel.CostLimit(CostLimit), cel.InterruptCheckFrequency(100))
	if err != nil {
		return nil, err
	}
	s, _ := compiled.LoadOrStore(expression, &Selector{program: prg})
	return s.(*Selector), nil
}

// Matches evaluates the selector for p. An error (a missing key, a field
// of another type, the cost limit) is no match; its message says why.
func (s *Selector) Matches(p Plugin) (bool, error) {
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
			sv, err := semver.Parse(*a.Version)
			if err != nil {
				return false, fmt.Errorf("attribute %s: %w", k, err)
			}
			v["version"] = apiservercel.Semver{Version: sv}
		}
		attrs[k] = v
	}
	out, _, err := s.program.Eval(map[string]any{pluginVar: map[string]any{"name": p.Name, "attributes": attrs}})
	if err != nil {
		return false, err
	}
	b, ok := out.Value().(bool)
	if !ok {
		return false, errors.New("the selector did not evaluate to a bool")
	}
	return b, nil
}
