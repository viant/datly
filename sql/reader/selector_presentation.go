package reader

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	"github.com/viant/datly/data"
	"github.com/viant/datly/exec"
	"github.com/viant/datly/spec"
	dsql "github.com/viant/datly/sql"
)

// fieldSelectionModes belongs to one invocation. Resolve hook dependencies
// once when validating Fields, before SQL, relation and cache planning.
type fieldSelectionModes struct {
	invocation spec.FieldSelectionMode
	computed   map[*data.View]bool
}

func (m fieldSelectionModes) forView(view *data.View) spec.FieldSelectionMode {
	if m.invocation == spec.FieldSelectionQuery {
		if m.computed[view] {
			return spec.FieldSelectionOutputOnly
		}
		// Use the authored mode, including an explicit outputOnly policy.
		return ""
	}
	return m.invocation
}

// prepareSelectorPresentation resolves exposure names against this compiled
// reader's exact row graph. It never changes shared view metadata.
func (s *Session) prepareSelectorPresentation(ctx context.Context) error {
	s.fieldSelection = fieldSelectionModes{invocation: exec.PresentedSelectorFieldSelection(ctx, s.Component.Key)}
	s.selectorPresentation = make(map[*data.View][]data.SelectorField)
	s.selectorOutputRoot = exec.PresentedSelectorOutputRoot(ctx, s.Component.Key)
	s.publicOutputIndexes = nil
	s.contractSelectorNames = nil
	s.selectedContractFields = nil
	if root := s.selectorOutputRoot; root != nil {
		if s.OutputType != root.OutputType || s.fieldSelection.invocation != spec.FieldSelectionOutputOnly || s.Artifact.Root == nil || s.Artifact.Root.View.Spec.Name != root.View || s.Artifact.DirectOutput || s.Artifact.OutputViewField == root.Path[0] {
			return fmt.Errorf("public output selection does not match reader root")
		}
		return nil
	}

	visited := map[*data.View]bool{}
	var visit func(*ViewPlan, string) error
	visit = func(plan *ViewPlan, path string) error {
		if plan == nil || plan.View == nil || visited[plan.View] {
			return nil
		}
		visited[plan.View] = true
		if plan.Collector != nil {
			row := plan.Collector.Schema.RowType()
			for row != nil && (row.Kind() == reflect.Ptr || row.Kind() == reflect.Slice) {
				row = row.Elem()
			}
			names, err := exec.PresentedSelectorFields(ctx, s.Component.Key, row, path)
			if err != nil {
				return err
			}
			if len(names) > 0 && len(plan.View.ContractSelectorFields) != 0 {
				if s.contractSelectorNames == nil {
					s.contractSelectorNames = make(map[*data.View]map[string]string)
				}
				visible := make(map[string]string)
				for _, name := range names {
					for _, field := range plan.View.ContractSelectorFields {
						if name.GoName == field.GoName && reflect.DeepEqual(name.Index, field.Index) {
							visible[field.GoName] = name.PublicName
						}
					}
				}
				s.contractSelectorNames[plan.View] = visible
			}
			aliases := map[string]string{}
			for _, name := range names {
				for _, field := range plan.View.SelectorFields {
					if name.GoName != field.GoName || !reflect.DeepEqual(name.Index, field.Index) {
						continue
					}
					for alias, previous := range aliases {
						if (dsql.ProjectionNames{alias}).Matches(name.PublicName) && previous != field.GoName {
							return fmt.Errorf("ambiguous selector presentation field %q", name.PublicName)
						}
					}
					aliases[name.PublicName] = field.GoName
					field.PublicName = name.PublicName
					field.Index = append([]int(nil), field.Index...)
					s.selectorPresentation[plan.View] = append(s.selectorPresentation[plan.View], field)
				}
			}
		}
		for _, edge := range plan.Relations {
			if edge == nil || edge.Relation == nil {
				continue
			}
			childPath := edge.Relation.Holder
			if path != "" && !edge.Relation.IsOutput() {
				childPath = path + "." + childPath
			}
			if err := visit(edge.Target, strings.Trim(childPath, ".")); err != nil {
				return err
			}
		}
		return nil
	}
	return visit(s.Artifact.Root, s.Artifact.OutputViewField)
}

func (s *Session) presentedSelectorName(view *data.View, name string) string {
	for _, field := range s.selectorPresentation[view] {
		if (dsql.ProjectionNames{field.PublicName}).Matches(name) {
			return field.GoName
		}
	}
	return name
}

// contractSelectorField resolves only opt-in identities. A different public
// field may legitimately use one of these fields' storage names.
func (s *Session) contractSelectorField(view *data.View, name string) (selected *data.ContractSelectorField, restricted, ambiguous bool) {
	visible := s.contractSelectorNames[view]
	for i := range view.ContractSelectorFields {
		field := &view.ContractSelectorFields[i]
		if (dsql.ProjectionNames{visible[field.GoName]}).Matches(name) {
			if selected != nil {
				return nil, false, true
			}
			selected = field
		}
		restricted = restricted || dsql.ProjectionNames(field.StorageNames).Matches(name)
	}
	return selected, restricted, false
}

func (s *Session) selectContractField(view *data.View, name string, index []int) {
	if s.selectedContractFields == nil {
		s.selectedContractFields = make(map[*data.View]map[string][]int)
	}
	if s.selectedContractFields[view] == nil {
		s.selectedContractFields[view] = make(map[string][]int)
	}
	s.selectedContractFields[view][name] = index
}
