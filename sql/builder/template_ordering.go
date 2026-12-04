package builder

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/viant/datly/spec"
	dsql "github.com/viant/datly/sql"
	sqltemplate "github.com/viant/datly/sql/template"
)

// templateOrdering is request local. The selector still owns final ordering
// validation. The template can only choose an authored projection branch.
type templateOrdering struct {
	options       *builderOptions
	projection    string
	mcpRequest    bool
	parsed        bool
	source        string
	items         []selectorOrderItem
	err           error
	tieBreaker    *spec.OrderTieBreaker
	tieDirection  string
	omitOrder     bool
	authoredOrder *sqltemplate.AuthoredOrder
}

func (t *templateOrdering) useAuthoredOrder(order sqltemplate.AuthoredOrder) (bool, error) {
	if !t.mcpRequest || t.options.selector == nil || strings.TrimSpace(t.options.selector.OrderBy) == "" {
		return false, nil
	}
	active, err := t.usesColumn(order.Column, "", true)
	if active && t.authoredOrder != nil && *t.authoredOrder != order {
		return false, fmt.Errorf("multiple authored MCP sorts matched the selector")
	}
	if active {
		t.authoredOrder = &order
	}
	return active, err
}

func (t *templateOrdering) usesColumn(column, tieBreaker string, mcpOnly bool) (bool, error) {
	if mcpOnly && !t.mcpRequest {
		return false, nil
	}
	options := t.options
	policy := options.orderPolicy()
	order := ""
	if options.controls != nil {
		order = options.controls.OrderBy
	}
	if order == "" && policy != nil {
		order = policy.DefaultOrder
	}
	presentation := options.selectorPresentation
	if options.selector != nil && strings.TrimSpace(options.selector.OrderBy) != "" {
		if policy != nil && !policy.AllowOrderBy {
			return false, nil
		}
		order = options.selector.OrderBy
	} else {
		presentation = nil
	}
	if order == "" {
		return false, nil
	}
	items, err := t.parse(order)
	if err != nil {
		// Let the final selector resolver report its normal typed error.
		return false, nil
	}
	resolver := selectorResolver{policy: policy}
	for _, item := range items {
		var matches bool
		if item.positional {
			matches, err = t.ordinalMatches(item, column)
		} else {
			name := item.name
			presented := presentedOrderField(presentation, name)
			if presented != nil {
				name = presented.GoName
			}
			var field string
			var aliased bool
			field, aliased, err = resolver.orderAlias(name)
			matches = (dsql.ProjectionNames{column}).Matches(field)
			if !matches && !aliased && presented != nil {
				matches = (dsql.ProjectionNames{presented.Column}).Matches(column)
			}
		}
		if err != nil {
			return false, nil
		}
		if matches {
			// Reuse the native resolver with the compile-time projection. An
			// invalid request must not enable the conditional SQL branch.
			validation := selectorResolver{policy: policy, selectorPresentation: presentation,
				sqlText: t.projection, sourceSQL: t.projection, view: options.view,
				projection: t.orderFields(), reportOrderFields: options.reportOrderFields, templateOrder: t}
			if _, err := validation.orderBy(order); err != nil {
				return false, nil
			}
			if options.derivedSource {
				t.omitOrder = true
				return false, nil
			}
			if t.tieBreaker == nil && tieBreaker != "" {
				terms, err := parseSelectorOrder(tieBreaker)
				if err != nil || len(terms) != 1 || terms[0].positional {
					return false, fmt.Errorf("sort-only tie-breaker requires one projected output field")
				}
				t.tieBreaker = &spec.OrderTieBreaker{WhenColumn: spec.FieldPath(column), Column: spec.FieldPath(terms[0].name)}
				t.tieDirection = terms[0].direction
			}
			return true, nil
		}
	}
	return false, nil
}

func (t *templateOrdering) ordinalMatches(item selectorOrderItem, column string) (bool, error) {
	columns, err := (dsql.SelectorProjection{SQL: t.projection, View: t.options.view}).Columns(t.orderFields())
	if err != nil {
		return false, err
	}
	i, _ := strconv.Atoi(item.name)
	return i >= 1 && i <= len(columns) && columns[i-1].Matches(column), nil
}

func (t *templateOrdering) orderFields() []string {
	options := t.options
	if options.excludePagination && len(options.projection) == 0 && options.selector != nil {
		return options.selector.Columns
	}
	return options.projection
}

func (t *templateOrdering) parse(source string) ([]selectorOrderItem, error) {
	if !t.parsed || source != t.source {
		t.parsed, t.source = true, source
		t.items, t.err = parseSelectorOrder(source)
	}
	return t.items, t.err
}

func (options *builderOptions) orderPolicy() *spec.Selector {
	if options.selectorPolicy != nil {
		return options.selectorPolicy
	}
	if options.component != nil && options.component.RootView != nil {
		return options.component.RootView.Selector
	}
	return nil
}
