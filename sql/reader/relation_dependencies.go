package reader

import (
	"fmt"
	"strings"
)

// RelationDependency orders two ordinary sibling relations within one reader.
// ParentPath consists of exact Go holder names from the reader root. An empty
// path identifies the root. Relation and DependsOn name exact sibling holders.
// A prerequisite omitted by selection does not expand the selected graph.
type RelationDependency struct {
	ParentPath []string
	Relation   string
	DependsOn  string
}

type relationDependencies struct {
	children map[string]*relationDependencies
	after    map[string][]string
}

func compileRelationDependencies(root *ViewPlan, declarations []RelationDependency) (*relationDependencies, error) {
	if len(declarations) == 0 {
		return nil, nil
	}
	result := &relationDependencies{}
	for _, declaration := range declarations {
		location := strings.Join(declaration.ParentPath, ".")
		if location == "" {
			location = "<root>"
		}
		plan, node := root, result
		for _, holder := range declaration.ParentPath {
			plan = ordinaryRelationTarget(plan, holder)
			if plan == nil {
				return nil, fmt.Errorf("reader relation dependency at %s: unknown ordinary parent holder %q", location, holder)
			}
			if node.children == nil {
				node.children = make(map[string]*relationDependencies)
			}
			if node.children[holder] == nil {
				node.children[holder] = &relationDependencies{}
			}
			node = node.children[holder]
		}
		for _, holder := range []string{declaration.Relation, declaration.DependsOn} {
			if ordinaryRelationTarget(plan, holder) == nil {
				return nil, fmt.Errorf("reader relation dependency at %s: unknown ordinary sibling holder %q", location, holder)
			}
		}
		if node.after == nil {
			node.after = make(map[string][]string)
		}
		if err := node.add(declaration.Relation, declaration.DependsOn); err != nil {
			return nil, fmt.Errorf("reader relation dependency at %s: %w", location, err)
		}
	}
	return result, nil
}

func ordinaryRelationTarget(parent *ViewPlan, holder string) *ViewPlan {
	if parent == nil || holder == "" {
		return nil
	}
	var target *ViewPlan
	for _, relation := range parent.Relations {
		if relation.Relation.Holder == holder && !relation.Relation.IsOutput() {
			if target != nil {
				return nil
			}
			target = relation.Target
		}
	}
	return target
}

func (d *relationDependencies) add(relation, prerequisite string) error {
	for _, existing := range d.after[relation] {
		if existing == prerequisite {
			return fmt.Errorf("duplicate edge %s depends on %s", relation, prerequisite)
		}
	}
	visited := make(map[string]bool)
	var reachesRelation func(string) bool
	reachesRelation = func(holder string) bool {
		if holder == relation {
			return true
		}
		if visited[holder] {
			return false
		}
		visited[holder] = true
		for _, earlier := range d.after[holder] {
			if reachesRelation(earlier) {
				return true
			}
		}
		return false
	}
	if reachesRelation(prerequisite) {
		return fmt.Errorf("cycle in edge %s depends on %s", relation, prerequisite)
	}
	d.after[relation] = append(d.after[relation], prerequisite)
	return nil
}
