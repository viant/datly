package reader

import (
	"fmt"
	"strings"

	"github.com/viant/datly/data"
	dexec "github.com/viant/datly/exec"
	"github.com/viant/datly/spec"
	dsql "github.com/viant/datly/sql"
	"github.com/viant/datly/sql/reader/collector"
	"github.com/viant/sqlparser"
	sqlxio "github.com/viant/sqlx/io"
	structjson "github.com/viant/structology/encoding/json"
)

// outputSelection traverses graph edges, not row values. Shared target views
// therefore get a mask at each holder path without collecting per-row evidence.
type outputSelection struct {
	fieldSelection fieldSelectionModes
	selectors      invocationSelectors
	responseFields map[*data.View]*dsql.ResponseFieldSelection
	contractFields map[*data.View]map[string][]int
	emptyViews     map[*data.View]bool
	scopes         []structjson.FieldSelection
}

func (s *Session) selectedOutput(selectors invocationSelectors) (dexec.OutputFieldFilter, error) {
	if len(selectors) == 0 {
		return nil, nil
	}
	if root := s.selectorOutputRoot; root != nil {
		if len(s.publicOutputIndexes) == 0 {
			return nil, nil
		}
		return structjson.NewFieldFilter(s.OutputType, []structjson.FieldSelection{{Path: append([]string(nil), root.Path...), Indexes: s.publicOutputIndexes}})
	}
	selection := outputSelection{fieldSelection: s.fieldSelection, selectors: selectors, responseFields: s.responseFields, contractFields: s.selectedContractFields}
	missingProof := false
	for _, proof := range s.responseFields {
		missingProof = missingProof || !proof.Evaluated()
	}
	if missingProof && s.rootRead != nil {
		selection.emptyViews = map[*data.View]bool{}
		var visit func(*collector.Collector)
		visit = func(current *collector.Collector) {
			if current == nil {
				return
			}
			view := current.View()
			if empty, exists := selection.emptyViews[view]; !exists || empty {
				selection.emptyViews[view] = current.Len() == 0
			}
			for _, child := range current.Children() {
				visit(child)
			}
		}
		visit(s.rootRead.collector)
	}
	var path []string
	if !s.Artifact.DirectOutput {
		path = []string{s.Artifact.OutputViewField}
	}
	if err := selection.view(s.Artifact.Root, path); err != nil {
		return nil, err
	}
	if len(selection.scopes) == 0 {
		return nil, nil
	}
	return structjson.NewFieldFilter(s.OutputType, selection.scopes)
}
func (s *outputSelection) view(plan *ViewPlan, path []string) error {
	if plan == nil || plan.View == nil {
		return fmt.Errorf("output selection requires a view plan")
	}
	requested := projectionSelection(s.selectors.forView(plan.View))
	if proof := s.responseFields[plan.View]; proof != nil && !proof.Evaluated() {
		if !s.emptyViews[plan.View] {
			return &dsql.UnresolvedProjectionError{Cause: fmt.Errorf("response membership for populated view %s requires an evaluated source", plan.View.Spec.Name)}
		}
		// Native collectors prove no records need this scope. Continue graph
		// traversal: independent output edges retain their own masks/proofs.
		requested = nil
	}
	include := map[string]bool{}
	if len(requested) > 0 {
		scope := structjson.FieldSelection{Path: append([]string(nil), path...)}
		var columns []string
		for _, name := range requested {
			if index := s.contractFields[plan.View][name]; index != nil {
				scope.Indexes = append(scope.Indexes, index)
				continue
			}
			relation := false
			for _, edge := range plan.Relations {
				if strings.EqualFold(name, edge.Relation.Holder) {
					include[edge.Relation.Holder] = true
					scope.Fields = append(scope.Fields, edge.Relation.Holder)
					relation = true
				}
			}
			if !relation {
				if plan.responseMembership != nil {
					if plan.responseMembership.SourceOnlySelection(name) {
						continue
					}
				} else if proof := s.responseFields[plan.View]; proof != nil {
					sourceOnly, err := proof.SourceOnlySelection(name)
					if err != nil {
						return err
					}
					if sourceOnly {
						continue
					}
				} else if source := plan.View.Spec.Source; source != nil && effectiveFieldSelection(plan.View, s.fieldSelection.forView(plan.View)) != spec.FieldSelectionOutputOnly {
					sourceOnly, err := (dsql.SelectorProjection{SQL: source.SQL, View: plan.View}).SourceOnlySelection(name)
					if err != nil {
						return err
					}
					if sourceOnly {
						// Keep the explicit scope even when no public fields remain.
						// Structology's native filter then emits one empty object per row.
						continue
					}
				}
				if field := outputOnlySelectorField(plan.View, name); field != nil {
					scope.Indexes = append(scope.Indexes, field.Index)
					continue
				}
				column, err := outputSelectionColumn(plan.View, name)
				if err != nil {
					return err
				}
				columns = append(columns, column)
			}
		}
		if len(columns) > 0 && plan.Collector != nil {
			matched, err := sqlxio.NewMatcher(nil).Match(plan.Collector.Schema.RowType(), sqlxio.NamesToColumns(columns))
			if err != nil && !sqlxio.IsMatchedError(err) {
				return err
			}
			matchedIndexes := 0
			for _, field := range matched {
				if index := field.FieldIndex(); len(index) > 0 {
					matchedIndexes++
					scope.Indexes = append(scope.Indexes, index)
				}
			}
			if matchedIndexes != len(columns) {
				return fmt.Errorf("output selection for view %s matched %d of %d requested fields", plan.View.Spec.Name, matchedIndexes, len(columns))
			}
		}
		s.scopes = append(s.scopes, scope)
	}
	for _, edge := range plan.Relations {
		if edge.Relation.IsOutput() {
			if err := s.view(edge.Target, strings.Split(edge.Relation.Holder, ".")); err != nil {
				return err
			}
			continue
		}
		if len(requested) > 0 && !include[edge.Relation.Holder] {
			continue
		}
		child := append(append([]string(nil), path...), strings.Split(edge.Relation.Holder, ".")...)
		if err := s.view(edge.Target, child); err != nil {
			return err
		}
	}
	return nil
}

// SQL selection has already validated the request. Translate its explicit
// canonical aliases back to SQLX field identities, not JSON names or inferred
// Go aliases. This also keeps codec destinations on their model field indexes.
func outputSelectionColumn(view *data.View, name string) (string, error) {
	var selected *data.SelectorField
	for i := range view.SelectorFields {
		field := &view.SelectorFields[i]
		if field.Holder || !(dsql.ProjectionNames{field.PublicName, field.GoName, field.Column}).Matches(name) {
			continue
		}
		if selected != nil && selected.GoName != field.GoName {
			return "", invalidSelectorField(name, "ambiguous public field")
		}
		selected = field
	}
	if selected != nil {
		return selected.Column, nil
	}
	source := ""
	for _, mapping := range view.Spec.Columns {
		if mapping == nil || mapping.NameInferred || mapping.Source == "" || !(dsql.ProjectionNames{mapping.Name}).Matches(name) {
			continue
		}
		if source != "" && !(dsql.ProjectionNames{source}).Matches(mapping.Source) {
			return "", fmt.Errorf("output selection for view %s has ambiguous alias %q", view.Spec.Name, name)
		}
		source = mapping.Source
	}
	if source != "" {
		name = source
	}
	return outputSelectionColumnName(name), nil
}

func outputSelectionColumnName(name string) string {
	parts, err := sqlparser.TableIdentifierParts(strings.TrimSpace(name))
	if err == nil && len(parts) == 1 {
		return parts[0]
	}
	return name
}

// Only encoder-approved, explicitly SQL-transient metadata can bypass SQL names.
func outputOnlySelectorField(view *data.View, name string) *data.SelectorField {
	if view == nil {
		return nil
	}
	for i := range view.SelectorFields {
		field := &view.SelectorFields[i]
		if field.OutputOnly && !field.Holder && (dsql.ProjectionNames{field.PublicName, field.GoName}).Matches(name) {
			return field
		}
	}
	return nil
}
