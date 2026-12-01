package reader

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	"github.com/viant/datly/data"
	"github.com/viant/datly/spec"
	"github.com/viant/datly/sql/builder"
	"github.com/viant/datly/sql/reader/collector"
	xmcp "github.com/viant/xdatly/handler/mcp"
)

func (p *ViewPlan) compileRelationWindow() error {
	view := p.View.Spec
	source := view.Source
	if source == nil || !view.Selector.NoLimit || p.Partitioner != nil || p.Collector == nil ||
		p.Collector.Tree != nil || p.View.IsGroupable() {
		return fmt.Errorf("selector window after relation requires an unbounded, nonpartitioned row source on view %s", view.Name)
	}
	if controls := source.Controls; controls != nil &&
		(controls.Limit != nil && *controls.Limit > 0 || controls.Offset != nil && *controls.Offset > 0) {
		return fmt.Errorf("selector window after relation cannot use a source limit or offset on view %s", view.Name)
	}
	policy := view.Selector
	if !policy.AllowOrderBy {
		return nil
	}
	if p.responseMembership == nil || len(policy.Orderable)+len(policy.OrderAliases) == 0 {
		return fmt.Errorf("selector window after relation requires an explicit order whitelist and checked source projection on view %s", view.Name)
	}
	model := p.Collector.Schema.RowType()
	for model != nil && model.Kind() == reflect.Pointer {
		model = model.Elem()
	}
	if model == nil || model.Kind() != reflect.Struct {
		return fmt.Errorf("selector window after relation requires a typed order projection on view %s", view.Name)
	}
	p.windowOrderFields = map[string][]int{}
	for _, field := range p.View.SelectorFields {
		if field.Column == "" || len(field.Index) == 0 || field.Holder || field.OutputOnly {
			continue
		}
		typ := model.FieldByIndex(field.Index).Type
		if typ.Kind() == reflect.Pointer {
			typ = typ.Elem()
		}
		if typ.Kind() >= reflect.Int && typ.Kind() <= reflect.Uint64 {
			name := strings.ToLower(field.Column)
			if _, exists := p.windowOrderFields[name]; exists {
				p.windowOrderFields[name] = nil
			} else {
				p.windowOrderFields[name] = field.Index
			}
		}
	}
	return nil
}

func (p *ViewPlan) validateRelationWindowHolder(relation *data.Relation) error {
	if p.Collector != nil && p.Collector.Tree == nil && relation.Cardinality == spec.CardinalityMany && !relation.IsOutput() {
		for _, compiled := range p.Collector.Relations {
			if compiled.Relation == relation && compiled.HolderSlice != nil &&
				compiled.HolderField.Type.Elem().Kind() == reflect.Pointer &&
				compiled.HolderField.Type.Elem().Elem().Kind() == reflect.Struct {
				return nil
			}
		}
	}
	return fmt.Errorf("selector window after relation requires a to-many row holder of pointers for %s", relation.Name)
}

func (s *Session) prepareRelationWindows(ctx context.Context, selectors invocationSelectors) error {
	s.relationWindows = nil
	if _, ok := xmcp.LookupContext(ctx); !ok {
		return nil
	}
	for view, selector := range selectors {
		if policy := view.Spec.Selector; policy == nil || !policy.WindowAfterRelation {
			continue
		}
		ordered := strings.TrimSpace(selector.OrderBy) != ""
		if !ordered && selector.Limit == 0 && selector.Offset == 0 && selector.Page == 0 {
			continue
		}
		limit, offset, err := builder.RelationWindow(view, selector)
		if err != nil {
			return fmt.Errorf("relation selector %s: %w", view.Spec.Name, err)
		}
		window := collector.RelationWindow{Limit: limit, Offset: offset}
		if ordered {
			plan := s.Artifact.ViewPlanFor(view)
			err := builder.RelationOrder(view, selector.OrderBy, s.selectorPresentation[view], plan.responseMembership, func(column string, descending bool) error {
				index := plan.windowOrderFields[strings.ToLower(column)]
				if len(index) == 0 {
					return fmt.Errorf("relation order by field %q is not a supported integer output", column)
				}
				window.Order = append(window.Order, collector.RelationOrder{Index: index, Descending: descending})
				return nil
			})
			if err != nil {
				return fmt.Errorf("relation selector %s: %w", view.Spec.Name, err)
			}
		}
		if ordered || limit > 0 || offset > 0 {
			if s.relationWindows == nil {
				s.relationWindows = make(map[*data.View]collector.RelationWindow)
			}
			s.relationWindows[view] = window
		}
	}
	return nil
}
