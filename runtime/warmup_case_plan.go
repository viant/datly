package runtime

import (
	"context"
	"errors"
	"fmt"

	"github.com/viant/datly/bootstrap/cacheconfig"
	dexec "github.com/viant/datly/exec"
	"github.com/viant/datly/runtime/registry"
	"github.com/viant/datly/spec"
)

// WarmupCaseSelector filters eligible occurrences by policy name and declared string alternatives.
type WarmupCaseSelector struct {
	Warmup string
	Values map[string][]string
}

var ErrWarmupSelection = errors.New("invalid warmup case selection")

type warmupCase struct {
	target dexec.ReaderWarmupTarget
	item   cacheconfig.Case
}

type warmupCasePlan struct {
	fields map[string]registry.InputField
	cases  []warmupCase
}

// SelectCases returns a request-local operation for the union of eligible
// occurrences. Each selector must independently account for every alternative.
func (w *Warmup) SelectCases(ctx context.Context, selectors []WarmupCaseSelector) (*Warmup, error) {
	if len(selectors) == 0 {
		return nil, fmt.Errorf("%w: select is empty", ErrWarmupSelection)
	}
	matches := make([]caseSelectorMatch, len(selectors))
	for i, s := range selectors {
		if len(s.Values) == 0 && (s.Warmup == "" || s.Values != nil) {
			return nil, fmt.Errorf("%w: empty selector or values at select[%d]", ErrWarmupSelection, i)
		}
		m := caseSelectorMatch{selector: s, seen: make(map[string]map[string]bool)}
		for name, values := range s.Values {
			if name == "" || len(values) == 0 {
				return nil, fmt.Errorf("%w: empty parameter or alternatives at select[%d]", ErrWarmupSelection, i)
			}
			m.seen[name] = make(map[string]bool, len(values))
			for _, v := range values {
				m.seen[name][v] = false
			}
		}
		matches[i] = m
	}
	plan, err := w.casePlan(ctx, matches)
	if err != nil {
		return nil, err
	}
	for i, m := range matches {
		if !m.matched {
			return nil, fmt.Errorf("%w: select[%d] matches no eligible case", ErrWarmupSelection, i)
		}
		for name, alternatives := range m.selector.Values {
			for _, v := range alternatives {
				if !m.seen[name][v] {
					return nil, fmt.Errorf("%w: select[%d] has no eligible case for %s=%q", ErrWarmupSelection, i, name, v)
				}
			}
		}
	}
	selected := *w
	selected.plan = plan
	return &selected, nil
}

type caseSelectorMatch struct {
	selector WarmupCaseSelector
	matched  bool
	seen     map[string]map[string]bool
}

func (m *caseSelectorMatch) match(c warmupCase) bool {
	if name := m.selector.Warmup; name != "" && name != c.target.Settings.Name {
		return false
	}
	for name, alternatives := range m.seen {
		v, isString := c.item.Values[name].(string)
		if _, allowed := alternatives[v]; !isString || !allowed {
			return false
		}
	}
	m.matched = true
	for name := range m.seen {
		m.seen[name][c.item.Values[name].(string)] = true
	}
	return true
}

func (w *Warmup) casePlan(ctx context.Context, selectors []caseSelectorMatch) (*warmupCasePlan, error) {
	if w.plan != nil && selectors == nil {
		return w.plan, nil
	}
	plan := &warmupCasePlan{}
	fields, err := w.visitCases(ctx, func(c warmupCase) error {
		include := len(selectors) == 0
		for i := range selectors {
			if selectors[i].match(c) {
				include = true
			}
		}
		if include {
			plan.cases = append(plan.cases, c)
		}
		return nil
	})
	plan.fields = fields
	return plan, err
}

func (w *Warmup) visitCases(ctx context.Context, visit func(warmupCase) error) (map[string]registry.InputField, error) {
	if w.plan != nil {
		for _, c := range w.plan.cases {
			if err := visit(c); err != nil {
				return nil, err
			}
		}
		return w.plan.fields, nil
	}
	contract, ok := w.registered.Input.ForRoute(w.target.Route)
	if !ok {
		return nil, fmt.Errorf("registered warmup route not found: %s", w.target.Route.String())
	}
	fields := map[string]registry.InputField{}
	required := map[string]bool{}
	for _, field := range contract.Fields() {
		binding := field.Binding()
		name := field.Path()
		if p, ok := binding.Extension.(*spec.Parameter); ok && p != nil && p.Name != "" {
			name = p.Name
		}
		fields[name] = field
		required[name] = binding.Required != nil && *binding.Required
	}
	for _, target := range w.targets {
		s := target.Settings
		if s == nil {
			return nil, fmt.Errorf("warmup target %q has no settings", target.View)
		}
		for _, set := range s.Cases {
			if set == nil {
				continue
			}
			for _, p := range set.Set {
				if p != nil {
					if _, ok := fields[p.Name]; !ok {
						return nil, fmt.Errorf("unknown warmup parameter %q", p.Name)
					}
				}
			}
		}
		cost := 1
		if root := w.registered.Component.RootView; target.View == "" && s.IndexMeta && root != nil {
			for _, r := range root.Relations {
				if r != nil && r.Kind == spec.RelationKindDerived && len(r.On) == 0 {
					cost++
				}
			}
		}
		err := (cacheconfig.Cases{Settings: s, Required: required, EntryCost: cost}).ForEach(func(item cacheconfig.Case) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			return visit(warmupCase{target: target, item: item})
		})
		if err != nil {
			return nil, err
		}
	}
	return fields, nil
}
