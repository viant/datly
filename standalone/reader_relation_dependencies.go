package standalone

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/viant/datly/exec"
	"github.com/viant/datly/spec"
	sqlreader "github.com/viant/datly/sql/reader"
)

func cloneReaderRelationDependencies(configured map[exec.ComponentTarget][]sqlreader.RelationDependency) map[exec.ComponentTarget][]sqlreader.RelationDependency {
	if len(configured) == 0 {
		return nil
	}
	result := make(map[exec.ComponentTarget][]sqlreader.RelationDependency, len(configured))
	for target, declarations := range configured {
		copied := slices.Clone(declarations)
		for i := range copied {
			copied[i].ParentPath = slices.Clone(copied[i].ParentPath)
		}
		result[target] = copied
	}
	return result
}

func (s *source) validateReaderRelationTargets(components map[string]*linkedComponent) error {
	if len(s.readerRelationDependencies) == 0 {
		return nil
	}
	targets := make([]exec.ComponentTarget, 0, len(s.readerRelationDependencies))
	for target := range s.readerRelationDependencies {
		targets = append(targets, target)
	}
	slices.SortFunc(targets, func(a, b exec.ComponentTarget) int {
		return cmp.Or(cmp.Compare(a.Component.String(), b.Component.String()), cmp.Compare(a.Route.Method, b.Route.Method), cmp.Compare(a.Route.Path, b.Route.Path))
	})
	selected := make(map[spec.Key]bool, len(targets))
	for _, target := range targets {
		current := components[target.Component.String()]
		if current == nil || current.component.Key != target.Component || !current.matchesRoute(target.Route) {
			return fmt.Errorf("reader relation dependency target is not selected: %s", target)
		}
		if selected[target.Component] {
			return fmt.Errorf("multiple reader relation dependency declarations for %s", target.Component.String())
		}
		if len(s.readerRelationDependencies[target]) == 0 {
			return fmt.Errorf("reader relation dependency target %s requires at least one edge", target)
		}
		selected[target.Component] = true
	}
	return nil
}

func (s *source) relationDependenciesFor(component spec.Key) []sqlreader.RelationDependency {
	for target, dependencies := range s.readerRelationDependencies {
		if target.Component == component {
			return dependencies
		}
	}
	return nil
}
